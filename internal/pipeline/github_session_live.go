package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/identities"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const (
	githubEmailInput      = "github.email"
	githubPassphraseInput = "github.password"
	githubProxyInput      = "github.proxy"
	githubMaterialInput   = "github.material"
)

func (runner *Runner) runGitHubSessionProductionLive(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
	config githubProductionConfig,
) (_ daemon.AcquisitionResult, runErr error) {
	if runner == nil || runner.otpProvider == nil || !runner.otpProvider.SupportsMode(githubModeLive) ||
		runner.secretResolver == nil {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "live GitHub OTP provider is unavailable",
			Cause:    ErrOTPProviderUnavailable,
		}
	}
	emailReference, err := secrets.ParseReference(config.EmailSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, invalidGitHubProductionConfig()
	}
	passwordReference, err := secrets.ParseReference(config.PasswordSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, invalidGitHubProductionConfig()
	}
	var proxyReference secrets.Reference
	if config.Browser.ProxySecretRef != "" {
		proxyReference, err = secrets.ParseReference(config.Browser.ProxySecretRef)
		if err != nil {
			return daemon.AcquisitionResult{}, invalidGitHubProductionConfig()
		}
	}
	reservationKey := identities.ReservationKey{
		IdentityRef: config.SourceIdentityRef, Protocol: "gh-session",
		OwnerJobID: job.ID, ProfileRevisionID: job.ProfileRevisionID,
	}
	if _, err := runner.identities.Reserve(ctx, identities.ReserveInput(reservationKey)); err != nil {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "GitHub identity reservation is unavailable",
			Cause:    err,
		}
	}

	leased := make([]resources.LeasedResource, 0, 3)
	defer func() {
		cleanupContext := context.WithoutCancel(ctx)
		reason := "github-production-complete"
		if runErr != nil {
			reason = "github-production-failed"
		}
		for index := len(leased) - 1; index >= 0; index-- {
			lease := leased[index].Lease
			if _, err := runner.jobs.ReleaseLease(cleanupContext, lease.ID, attempt.ID, reason); err != nil && runErr == nil {
				runErr = fmt.Errorf("release live GitHub resource lease: %w", err)
			}
		}
	}()
	leaseExact := func(resourceType, resourceID string) error {
		item, err := runner.resources.LeaseExact(ctx, resources.LeaseExactInput{
			ResourceType: resourceType, ResourceID: resourceID,
			OwnerJobID: job.ID, OwnerAttemptID: attempt.ID, TTL: runner.leaseTTL,
			Metadata: map[string]any{"purpose": "github-production"},
		})
		if err != nil {
			return err
		}
		leased = append(leased, item)
		return nil
	}
	if err := leaseExact("github-identity", config.SourceIdentityRef); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub identity: %w", err)
	}
	if err := leaseExact("mailbox", config.MailboxResourceID); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub mailbox: %w", err)
	}
	if config.Browser.ProxyResourceID != "" {
		if err := leaseExact("proxy", config.Browser.ProxyResourceID); err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub proxy: %w", err)
		}
	}
	contractLeases := make([]contracts.ResourceLease, 0, len(leased))
	var mailboxLease contracts.ResourceLease
	var browserProxyLease *contracts.ResourceLease
	for _, item := range leased {
		contractLease, err := workerLease(item.Lease)
		if err != nil {
			return daemon.AcquisitionResult{}, err
		}
		contractLeases = append(contractLeases, contractLease)
		if contractLease.ResourceType == "mailbox" {
			mailboxLease = contractLease
		}
		if contractLease.ResourceType == "proxy" {
			leaseCopy := contractLease
			browserProxyLease = &leaseCopy
		}
	}

	runDirectory, err := runner.liveGitHubStageDirectory(job.ID, attempt.ID)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	deadline := runner.now().UTC().Add(2 * time.Minute)
	sessionID := liveGitHubSessionID(job.ProfileRevisionID, config.SourceIdentityRef)
	browserConfig := map[string]any{
		"headless": config.Browser.Headless, "proxyPolicy": config.Browser.ProxyPolicy,
	}
	if config.Browser.Locale != "" {
		browserConfig["locale"] = config.Browser.Locale
	}
	if config.Browser.TimezoneID != "" {
		browserConfig["timezoneId"] = config.Browser.TimezoneID
	}
	secretReferences := map[string]secrets.Reference{
		githubEmailInput: emailReference, githubPassphraseInput: passwordReference,
	}
	if config.Browser.ProxyResourceID != "" {
		browserConfig["proxyResourceId"] = config.Browser.ProxyResourceID
		browserConfig["proxySecret"] = githubProxyInput
		secretReferences[githubProxyInput] = proxyReference
	}
	request := contracts.JobRequest{
		SchemaVersion: "v1", ProtocolVersion: workers.ProtocolV1,
		JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		TaskType: "github.session.produce", Deadline: deadline, RunDirectory: runDirectory,
		Config: map[string]any{
			"mode": githubModeLive, "sessionResourceId": sessionID,
			"mailboxResourceId": config.MailboxResourceID, "username": config.Username,
			"identity": map[string]any{
				"identityRef": config.SourceIdentityRef,
				"emailSecret": githubEmailInput, "passwordSecret": githubPassphraseInput,
			},
			"otp":     map[string]any{"providerTask": config.OTP.ProviderTask},
			"browser": browserConfig,
		},
		TransientSecrets: map[string]string{}, Leases: contractLeases,
	}
	var result contracts.JobResult
	browserProxy := BrowserProxyBinding{Policy: config.Browser.ProxyPolicy, Lease: browserProxyLease}
	if config.Browser.ProxyResourceID != "" {
		proxyReferenceCopy := proxyReference
		browserProxy.SecretReference = &proxyReferenceCopy
	}
	err = runWithGitHubOTPBroker(ctx, GitHubOTPBrokerInput{
		Mode: githubModeLive, ProviderTask: config.OTP.ProviderTask,
		Purpose: attemptbroker.PurposeGitHubSignup,
		JobID:   job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		ResolvedConfigJSON: job.ResolvedConfigJSON, RunDirectory: runDirectory,
		IdentityRef: config.SourceIdentityRef, MailboxLease: mailboxLease,
		AddressSecretReference: emailReference, Deadline: deadline,
		Provider: runner.otpProvider, Resolver: runner.secretResolver,
		Redactor:          secrets.NewRedactor(),
		ChallengeProvider: runner.challengeProvider, BrowserProxy: browserProxy,
		ApplyUpdates: func(applyContext context.Context, updates []contracts.ResourceUpdate) error {
			_, err := runner.resources.Apply(applyContext, resources.ApplyInput{
				JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
				RunDirectory: runDirectory, Updates: updates,
			})
			return err
		},
	}, func(dispatchContext context.Context, runtimeSecrets map[string][]byte) error {
		var dispatchErr error
		dispatchReferences := secretReferences
		if _, pinnedProxy := runtimeSecrets[githubProxyInput]; pinnedProxy {
			dispatchReferences = make(map[string]secrets.Reference, len(secretReferences)-1)
			for name, reference := range secretReferences {
				if name != githubProxyInput {
					dispatchReferences[name] = reference
				}
			}
		}
		result, dispatchErr = runner.dispatch(dispatchContext, workers.DispatchInput{
			Mode: githubModeLive, Process: runner.githubWorker, Request: request,
			SecretReferences: dispatchReferences, RuntimeSecrets: runtimeSecrets,
		})
		return dispatchErr
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("dispatch live GitHub production worker: %w", err)
	}
	if err := validateLiveGitHubResourceUpdates(result.Status, result.ResourceUpdates, sessionID, config); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	var applied []resources.Resource
	if len(result.ResourceUpdates) > 0 {
		applied, err = runner.resources.Apply(ctx, resources.ApplyInput{
			JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
			RunDirectory: runDirectory, Updates: result.ResourceUpdates,
		})
		if err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("persist live GitHub session resource: %w", err)
		}
	}
	if result.Status == "succeeded" {
		if len(applied) != 1 || applied[0].ID != sessionID ||
			applied[0].State != "active" || applied[0].MaterialRef == "" {
			return daemon.AcquisitionResult{}, &workflow.TypedError{
				Category: workflow.ErrorFatal, Message: "live GitHub production returned no active session",
			}
		}
		if _, err := runner.identities.Transition(ctx, identities.TransitionInput{
			ReservationKey: reservationKey, Expected: identities.StateReserved,
			Target: identities.StateConsumed, ReasonCode: identities.ReasonSessionCreated,
		}); err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("consume GitHub identity reservation: %w", err)
		}
		return daemon.AcquisitionResult{ResourceOnly: true}, nil
	}
	if liveGitHubDuplicateResult(result) {
		if _, err := runner.identities.Transition(ctx, identities.TransitionInput{
			ReservationKey: reservationKey, Expected: identities.StateReserved,
			Target: identities.StateRejected, ReasonCode: identities.ReasonDuplicateEmail,
		}); err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("reject duplicate GitHub identity reservation: %w", err)
		}
	}
	return daemon.AcquisitionResult{}, fmt.Errorf("live GitHub production worker: %w", requireSucceeded(result))
}

func (runner *Runner) runGitHubSessionVerification(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (_ daemon.AcquisitionResult, runErr error) {
	config, err := decodeGitHubProductionConfig(job)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	if config.Mode != githubModeLive {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "GitHub session verification is not composed for this mode",
		}
	}
	if runner == nil || runner.secretResolver == nil {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "live GitHub secret resolution is unavailable",
		}
	}

	proxyReference, err := liveGitHubProxyReference(config)
	if err != nil {
		return daemon.AcquisitionResult{}, invalidGitHubProductionConfig()
	}
	sessionID := liveGitHubSessionID(job.ProfileRevisionID, config.SourceIdentityRef)
	leased := make([]resources.LeasedResource, 0, 2)
	contractLeases := make([]contracts.ResourceLease, 0, 2)
	defer func() {
		if err := runner.releaseLiveGitHubLeases(
			ctx, attempt.ID, leased, "github-verification-complete", "github-verification-failed",
			runErr,
		); err != nil && runErr == nil {
			runErr = err
		}
	}()
	session, _, err := runner.leaseLiveGitHubResource(
		ctx, job, attempt, "github-session", sessionID, "github-verification",
		[]string{"active", "login_required"}, &leased, &contractLeases,
	)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub session for verification: %w", err)
	}
	if err := validateLiveGitHubSessionBinding(session.Resource, job, config); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	if config.Browser.ProxyResourceID != "" {
		if _, _, err := runner.leaseLiveGitHubResource(
			ctx, job, attempt, "proxy", config.Browser.ProxyResourceID, "github-verification",
			nil, &leased, &contractLeases,
		); err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub verification proxy: %w", err)
		}
	}
	materialReference, err := parseWorkerSecretReference(session.Resource.MaterialRef)
	if err != nil {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "live GitHub session material is unavailable",
			Cause:    err,
		}
	}
	runDirectory, err := runner.liveGitHubStageDirectory(job.ID, attempt.ID)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	secretReferences := map[string]secrets.Reference{githubMaterialInput: materialReference}
	if config.Browser.ProxyResourceID != "" {
		secretReferences[githubProxyInput] = proxyReference
	}
	request := contracts.JobRequest{
		SchemaVersion: "v1", ProtocolVersion: workers.ProtocolV1,
		JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		TaskType: "github.session.verify", Deadline: runner.now().UTC().Add(2 * time.Minute),
		RunDirectory: runDirectory,
		Config: map[string]any{
			"mode": githubModeLive, "sessionResourceId": sessionID,
			"sessionMaterialSecret": githubMaterialInput,
			"browser":               liveGitHubBrowserRequest(config.Browser),
		},
		TransientSecrets: map[string]string{}, Leases: contractLeases,
	}
	result, err := runner.dispatch(ctx, workers.DispatchInput{
		Mode: githubModeLive, Process: runner.githubWorker, Request: request,
		SecretReferences: secretReferences,
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("dispatch live GitHub verification worker: %w", err)
	}
	if err := validateLiveGitHubLifecycleUpdates(
		"verify", result.Status, result.ResourceUpdates, sessionID,
	); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	applied, err := runner.applyLiveGitHubLifecycleUpdates(
		context.WithoutCancel(ctx), job, attempt, runDirectory, result.ResourceUpdates,
	)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("persist live GitHub verification update: %w", err)
	}
	if err := requireSucceeded(result); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("live GitHub verification worker: %w", err)
	}
	if len(applied) != 1 || applied[0].ID != sessionID ||
		(applied[0].State != "active" && applied[0].State != "login_required") ||
		applied[0].MaterialRef == "" {
		return daemon.AcquisitionResult{}, invalidLiveGitHubLifecycleUpdate()
	}
	return daemon.AcquisitionResult{ResourceOnly: true}, nil
}

func (runner *Runner) runGitHubSessionRefresh(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (_ daemon.AcquisitionResult, runErr error) {
	config, err := decodeGitHubProductionConfig(job)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	if config.Mode != githubModeLive {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "GitHub session refresh is not composed for this mode",
		}
	}
	if runner == nil || runner.otpProvider == nil || !runner.otpProvider.SupportsMode(githubModeLive) ||
		runner.secretResolver == nil {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "live GitHub OTP provider is unavailable",
			Cause:    ErrOTPProviderUnavailable,
		}
	}
	emailReference, err := secrets.ParseReference(config.EmailSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, invalidGitHubProductionConfig()
	}
	passwordReference, err := secrets.ParseReference(config.PasswordSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, invalidGitHubProductionConfig()
	}
	proxyReference, err := liveGitHubProxyReference(config)
	if err != nil {
		return daemon.AcquisitionResult{}, invalidGitHubProductionConfig()
	}

	sessionID := liveGitHubSessionID(job.ProfileRevisionID, config.SourceIdentityRef)
	leased := make([]resources.LeasedResource, 0, 4)
	contractLeases := make([]contracts.ResourceLease, 0, 4)
	defer func() {
		if err := runner.releaseLiveGitHubLeases(
			ctx, attempt.ID, leased, "github-refresh-complete", "github-refresh-failed", runErr,
		); err != nil && runErr == nil {
			runErr = err
		}
	}()
	session, _, err := runner.leaseLiveGitHubResource(
		ctx, job, attempt, "github-session", sessionID, "github-refresh",
		[]string{"active", "login_required"}, &leased, &contractLeases,
	)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub session for refresh: %w", err)
	}
	if err := validateLiveGitHubSessionBinding(session.Resource, job, config); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	if _, _, err := runner.leaseLiveGitHubResource(
		ctx, job, attempt, "github-identity", config.SourceIdentityRef, "github-refresh",
		nil, &leased, &contractLeases,
	); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub refresh identity: %w", err)
	}
	_, mailboxLease, err := runner.leaseLiveGitHubResource(
		ctx, job, attempt, "mailbox", config.MailboxResourceID, "github-refresh",
		nil, &leased, &contractLeases,
	)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub refresh mailbox: %w", err)
	}
	if config.Browser.ProxyResourceID != "" {
		if _, _, err := runner.leaseLiveGitHubResource(
			ctx, job, attempt, "proxy", config.Browser.ProxyResourceID, "github-refresh",
			nil, &leased, &contractLeases,
		); err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("lease live GitHub refresh proxy: %w", err)
		}
	}
	materialReference, err := parseWorkerSecretReference(session.Resource.MaterialRef)
	if err != nil {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "live GitHub session material is unavailable",
			Cause:    err,
		}
	}
	runDirectory, err := runner.liveGitHubStageDirectory(job.ID, attempt.ID)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	deadline := runner.now().UTC().Add(2 * time.Minute)
	secretReferences := map[string]secrets.Reference{
		githubMaterialInput:   materialReference,
		githubEmailInput:      emailReference,
		githubPassphraseInput: passwordReference,
	}
	if config.Browser.ProxyResourceID != "" {
		secretReferences[githubProxyInput] = proxyReference
	}
	request := contracts.JobRequest{
		SchemaVersion: "v1", ProtocolVersion: workers.ProtocolV1,
		JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		TaskType: "github.session.refresh", Deadline: deadline, RunDirectory: runDirectory,
		Config: map[string]any{
			"mode": githubModeLive, "sessionResourceId": sessionID,
			"sessionMaterialSecret": githubMaterialInput,
			"mailboxResourceId":     config.MailboxResourceID,
			"username":              config.Username,
			"identity": map[string]any{
				"identityRef": config.SourceIdentityRef,
				"emailSecret": githubEmailInput, "passwordSecret": githubPassphraseInput,
			},
			"otp":     map[string]any{"providerTask": config.OTP.ProviderTask},
			"browser": liveGitHubBrowserRequest(config.Browser),
		},
		TransientSecrets: map[string]string{}, Leases: contractLeases,
	}
	var result contracts.JobResult
	err = runWithGitHubOTPBroker(ctx, GitHubOTPBrokerInput{
		Mode: githubModeLive, ProviderTask: config.OTP.ProviderTask,
		Purpose: attemptbroker.PurposeGitHubDeviceVerification,
		JobID:   job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		ResolvedConfigJSON: job.ResolvedConfigJSON, RunDirectory: runDirectory,
		IdentityRef: config.SourceIdentityRef, MailboxLease: mailboxLease,
		AddressSecretReference: emailReference, Deadline: deadline,
		Provider: runner.otpProvider, Resolver: runner.secretResolver,
		Redactor: secrets.NewRedactor(),
		ApplyUpdates: func(applyContext context.Context, updates []contracts.ResourceUpdate) error {
			_, err := runner.resources.Apply(applyContext, resources.ApplyInput{
				JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
				RunDirectory: runDirectory, Updates: updates,
			})
			return err
		},
	}, func(dispatchContext context.Context, runtimeSecrets map[string][]byte) error {
		var dispatchErr error
		result, dispatchErr = runner.dispatch(dispatchContext, workers.DispatchInput{
			Mode: githubModeLive, Process: runner.githubWorker, Request: request,
			SecretReferences: secretReferences, RuntimeSecrets: runtimeSecrets,
		})
		return dispatchErr
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("dispatch live GitHub refresh worker: %w", err)
	}
	if err := validateLiveGitHubLifecycleUpdates(
		"refresh", result.Status, result.ResourceUpdates, sessionID,
	); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	applied, err := runner.applyLiveGitHubLifecycleUpdates(
		context.WithoutCancel(ctx), job, attempt, runDirectory, result.ResourceUpdates,
	)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("persist live GitHub refresh update: %w", err)
	}
	if err := requireSucceeded(result); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("live GitHub refresh worker: %w", err)
	}
	if len(applied) != 1 || applied[0].ID != sessionID ||
		(applied[0].State != "active" && applied[0].State != "login_required") ||
		applied[0].MaterialRef == "" {
		return daemon.AcquisitionResult{}, invalidLiveGitHubLifecycleUpdate()
	}
	if applied[0].State == "active" && applied[0].MaterialRef == session.Resource.MaterialRef {
		return daemon.AcquisitionResult{}, invalidLiveGitHubLifecycleUpdate()
	}
	if applied[0].State == "login_required" && applied[0].MaterialRef != session.Resource.MaterialRef {
		return daemon.AcquisitionResult{}, invalidLiveGitHubLifecycleUpdate()
	}
	return daemon.AcquisitionResult{ResourceOnly: true}, nil
}

func (runner *Runner) leaseLiveGitHubResource(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
	resourceType string,
	resourceID string,
	purpose string,
	allowedStates []string,
	leased *[]resources.LeasedResource,
	contractLeases *[]contracts.ResourceLease,
) (resources.LeasedResource, contracts.ResourceLease, error) {
	item, err := runner.resources.LeaseExact(ctx, resources.LeaseExactInput{
		ResourceType: resourceType, ResourceID: resourceID,
		OwnerJobID: job.ID, OwnerAttemptID: attempt.ID, TTL: runner.leaseTTL,
		Metadata: map[string]any{"purpose": purpose}, AllowedStates: allowedStates,
	})
	if err != nil {
		return resources.LeasedResource{}, contracts.ResourceLease{}, err
	}
	*leased = append(*leased, item)
	contractLease, err := workerLease(item.Lease)
	if err != nil {
		return resources.LeasedResource{}, contracts.ResourceLease{}, err
	}
	*contractLeases = append(*contractLeases, contractLease)
	return item, contractLease, nil
}

func (runner *Runner) releaseLiveGitHubLeases(
	ctx context.Context,
	attemptID string,
	leased []resources.LeasedResource,
	successReason string,
	failureReason string,
	runErr error,
) error {
	cleanupContext := context.WithoutCancel(ctx)
	reason := successReason
	if runErr != nil {
		reason = failureReason
	}
	var firstErr error
	for index := len(leased) - 1; index >= 0; index-- {
		if _, err := runner.jobs.ReleaseLease(
			cleanupContext, leased[index].Lease.ID, attemptID, reason,
		); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("release live GitHub resource lease: %w", err)
			}
		}
	}
	return firstErr
}

func liveGitHubProxyReference(config githubProductionConfig) (secrets.Reference, error) {
	if config.Browser.ProxyResourceID == "" {
		return secrets.Reference{}, nil
	}
	return secrets.ParseReference(config.Browser.ProxySecretRef)
}

func liveGitHubBrowserRequest(config githubBrowserConfig) map[string]any {
	browser := map[string]any{"headless": config.Headless, "proxyPolicy": config.ProxyPolicy}
	if config.Locale != "" {
		browser["locale"] = config.Locale
	}
	if config.TimezoneID != "" {
		browser["timezoneId"] = config.TimezoneID
	}
	if config.ProxyResourceID != "" {
		browser["proxyResourceId"] = config.ProxyResourceID
		browser["proxySecret"] = githubProxyInput
	}
	return browser
}

func validateLiveGitHubSessionBinding(
	resource resources.Resource,
	job jobs.Job,
	config githubProductionConfig,
) error {
	identityRef, identityOK := resource.Data["identityRef"].(string)
	affinity := ""
	if value, exists := resource.Data["proxyAffinityRef"]; exists {
		var affinityOK bool
		affinity, affinityOK = value.(string)
		if !affinityOK || affinity == "" {
			return invalidLiveGitHubSessionBinding()
		}
	}
	if resource.Type != "github-session" || resource.ProfileRevisionID != job.ProfileRevisionID ||
		resource.MaterialRef == "" || !identityOK || identityRef != config.SourceIdentityRef ||
		affinity != config.Browser.ProxyResourceID {
		return invalidLiveGitHubSessionBinding()
	}
	return nil
}

func invalidLiveGitHubSessionBinding() error {
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  "live GitHub session binding is invalid",
	}
}

func (runner *Runner) applyLiveGitHubLifecycleUpdates(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
	runDirectory string,
	updates []contracts.ResourceUpdate,
) ([]resources.Resource, error) {
	if len(updates) == 0 {
		return nil, nil
	}
	return runner.resources.Apply(ctx, resources.ApplyInput{
		JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		RunDirectory: runDirectory, Updates: updates,
	})
}

func validateLiveGitHubLifecycleUpdates(
	operation string,
	status string,
	updates []contracts.ResourceUpdate,
	sessionID string,
) error {
	if len(updates) > 1 || (status == "succeeded" && len(updates) != 1) {
		return invalidLiveGitHubLifecycleUpdate()
	}
	if len(updates) == 0 {
		return nil
	}
	update := updates[0]
	if update.ResourceType != "github-session" || update.ResourceID != sessionID || update.Data == nil {
		return invalidLiveGitHubLifecycleUpdate()
	}
	switch operation {
	case "verify":
		if !exactLiveGitHubUpdateData(update.Data, []string{"verifiedAt", "reasonCode"}) ||
			!validLiveGitHubTimestamp(update.Data["verifiedAt"]) {
			return invalidLiveGitHubLifecycleUpdate()
		}
		reasonCode, _ := update.Data["reasonCode"].(string)
		switch {
		case status == "succeeded" && update.Action == "update" &&
			update.State == "active" && reasonCode == "session_live":
		case status == "succeeded" && update.Action == "update" &&
			update.State == "login_required" && reasonCode == "github_login_required":
		case status == "failed" && update.Action == "quarantine" &&
			update.State == "suspended" && reasonCode == "github_suspended":
		default:
			return invalidLiveGitHubLifecycleUpdate()
		}
	case "refresh":
		if !validLiveGitHubTimestamp(update.Data["refreshedAt"]) {
			return invalidLiveGitHubLifecycleUpdate()
		}
		reasonCode, reasonExists := update.Data["reasonCode"].(string)
		artifact, artifactExists := update.Data["storageStateArtifactRef"].(string)
		switch {
		case status == "succeeded" && update.Action == "update" && update.State == "active" &&
			artifactExists && artifact != "" && !reasonExists &&
			exactLiveGitHubUpdateData(update.Data, []string{"storageStateArtifactRef", "refreshedAt"}):
		case status == "succeeded" && update.Action == "update" && update.State == "login_required" &&
			!artifactExists && reasonExists && reasonCode == "github_login_required" &&
			exactLiveGitHubUpdateData(update.Data, []string{"refreshedAt", "reasonCode"}):
		case status == "failed" && update.Action == "quarantine" && update.State == "suspended" &&
			!artifactExists && reasonExists && reasonCode == "github_suspended" &&
			exactLiveGitHubUpdateData(update.Data, []string{"refreshedAt", "reasonCode"}):
		default:
			return invalidLiveGitHubLifecycleUpdate()
		}
	default:
		return invalidLiveGitHubLifecycleUpdate()
	}
	return nil
}

func exactLiveGitHubUpdateData(data map[string]any, fields []string) bool {
	if len(data) != len(fields) {
		return false
	}
	for _, field := range fields {
		if _, exists := data[field]; !exists {
			return false
		}
	}
	return true
}

func validLiveGitHubTimestamp(raw any) bool {
	value, ok := raw.(string)
	if !ok || value == "" {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, value)
	return err == nil
}

func invalidLiveGitHubLifecycleUpdate() error {
	return &workflow.TypedError{
		Category: workflow.ErrorFatal,
		Message:  "live GitHub lifecycle resource update is invalid",
	}
}

func validateLiveGitHubResourceUpdates(
	status string,
	updates []contracts.ResourceUpdate,
	sessionID string,
	config githubProductionConfig,
) error {
	if len(updates) > 1 {
		return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
	}
	allowedData := map[string]bool{
		"identityRef": true, "storageStateArtifactRef": true, "producedAt": true,
		"proxyAffinityRef": true, "reasonCode": true,
	}
	for _, update := range updates {
		identityRef, identityOK := update.Data["identityRef"].(string)
		if update.ResourceType != "github-session" || update.ResourceID != sessionID ||
			update.Action != "create" || update.Data == nil ||
			!identityOK || identityRef != config.SourceIdentityRef {
			return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
		}
		for field := range update.Data {
			if !allowedData[field] {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
		}
		if artifact, exists := update.Data["storageStateArtifactRef"]; exists {
			if value, ok := artifact.(string); !ok || value == "" {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
		}
		if producedAt, exists := update.Data["producedAt"]; exists {
			value, ok := producedAt.(string)
			if !ok || value == "" {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
			if _, err := time.Parse(time.RFC3339Nano, value); err != nil {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
		}
		if affinity, exists := update.Data["proxyAffinityRef"]; exists {
			value, ok := affinity.(string)
			if !ok || value == "" || value != config.Browser.ProxyResourceID {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
		}
		if reasonCode, exists := update.Data["reasonCode"]; exists {
			value, ok := reasonCode.(string)
			if !ok || !githubConfigIDPattern.MatchString(value) {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
		}
		if status == "succeeded" {
			artifact, artifactOK := update.Data["storageStateArtifactRef"].(string)
			producedAt, producedOK := update.Data["producedAt"].(string)
			if update.State != "active" || !artifactOK || artifact == "" ||
				!producedOK || producedAt == "" {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
			if config.Browser.ProxyResourceID == "" {
				if _, exists := update.Data["proxyAffinityRef"]; exists {
					return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
				}
			} else if update.Data["proxyAffinityRef"] != config.Browser.ProxyResourceID {
				return &workflow.TypedError{Category: workflow.ErrorFatal, Message: "live GitHub resource update is invalid"}
			}
		}
	}
	return nil
}

func liveGitHubDuplicateResult(result contracts.JobResult) bool {
	if result.Status != "failed" || result.Error == nil ||
		result.Error.Category != string(workflow.ErrorInvalidConfig) || len(result.ResourceUpdates) != 0 {
		return false
	}
	reasonCode, _ := result.Error.Details["reasonCode"].(string)
	return reasonCode == "duplicate_email"
}

func liveGitHubSessionID(profileRevisionID, identityRef string) string {
	digest := sha256.Sum256([]byte(
		"keypool.github-session/v1\x00" + profileRevisionID + "\x00" + identityRef,
	))
	return "github-session-" + hex.EncodeToString(digest[:16])
}

func (runner *Runner) liveGitHubStageDirectory(jobID, attemptID string) (string, error) {
	if runner == nil || !filepath.IsAbs(runner.runRoot) ||
		!githubConfigIDPattern.MatchString(jobID) || !githubConfigIDPattern.MatchString(attemptID) {
		return "", fmt.Errorf("live GitHub stage provenance is invalid")
	}
	digest := sha256.Sum256([]byte("keypool.github-live-stage/v1\x00" + jobID + "\x00" + attemptID))
	directory := filepath.Join(runner.runRoot, "github-live-"+hex.EncodeToString(digest[:16]))
	relative, err := filepath.Rel(runner.runRoot, directory)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("live GitHub stage directory escapes run root")
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return "", fmt.Errorf("create live GitHub stage directory: %w", err)
	}
	if err := os.Chmod(directory, 0o700); err != nil {
		return "", fmt.Errorf("restrict live GitHub stage directory: %w", err)
	}
	return directory, nil
}
