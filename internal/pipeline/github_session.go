package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/credentials"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type githubSessionConfig struct {
	SessionID           string            `json:"sessionId"`
	SourceIdentityRef   string            `json:"sourceIdentityRef"`
	EmailSecretRef      string            `json:"emailSecretRef"`
	PasswordSecretRef   string            `json:"passwordSecretRef"`
	OTPSecretRef        string            `json:"otpSecretRef"`
	LifecycleFixtureRef string            `json:"lifecycleFixtureRef"`
	OAuthFixtureRef     string            `json:"oauthFixtureRef"`
	SelectedGroupIDs    []string          `json:"selectedGroupIds"`
	KeySecretRefs       map[string]string `json:"keySecretRefs"`
	ConnectorVersions   map[string]string `json:"connectorVersions"`
	SinkID              string            `json:"sinkId"`
	SinkMapping         map[string]any    `json:"sinkMapping"`
}

func (runner *Runner) runGitHubSessionProduction(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (daemon.AcquisitionResult, error) {
	config, err := decodeGitHubSessionConfig(job)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	if err := validateGitHubProductionConfig(config); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	emailReference, err := secrets.ParseReference(config.EmailSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("parse GitHub email reference: %w", err)
	}
	passwordReference, err := secrets.ParseReference(config.PasswordSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("parse GitHub password reference: %w", err)
	}
	otpReference, err := secrets.ParseReference(config.OTPSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("parse GitHub OTP reference: %w", err)
	}
	fixture, err := runner.loadFixture(config.LifecycleFixtureRef)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	registration, err := nestedObject(fixture, "registration", "active")
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	runDirectory, err := runner.stageDirectory(job.ID, attempt.ID, "github-produce")
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	identityEmailInput := "github.email"
	identityPassphraseInput := "github.password"
	verificationCodeInput := "github.otp"
	result, err := runner.dispatch(ctx, workers.DispatchInput{
		Mode:    "fixture",
		Process: runner.githubWorker,
		Request: contracts.JobRequest{
			SchemaVersion:     "v1",
			ProtocolVersion:   workers.ProtocolV1,
			JobID:             job.ID,
			AttemptID:         attempt.ID,
			ProfileRevisionID: job.ProfileRevisionID,
			TaskType:          "github.session.produce",
			Deadline:          runner.now().UTC().Add(2 * time.Minute),
			RunDirectory:      runDirectory,
			Config: map[string]any{
				"mode":      "fixture",
				"sessionId": config.SessionID,
				"identity": map[string]any{
					"identityRef":    config.SourceIdentityRef,
					"emailSecret":    identityEmailInput,
					"passwordSecret": identityPassphraseInput,
				},
				"otp": map[string]any{
					"providerTask": "mail.otp.poll",
					"codeSecret":   verificationCodeInput,
				},
				"fixture": registration,
			},
			TransientSecrets: map[string]string{},
			Leases:           []contracts.ResourceLease{},
		},
		SecretReferences: map[string]secrets.Reference{
			identityEmailInput:      emailReference,
			identityPassphraseInput: passwordReference,
			verificationCodeInput:   otpReference,
		},
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("dispatch GitHub production worker: %w", err)
	}
	if err := requireSucceeded(result); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("GitHub production worker: %w", err)
	}
	if len(result.ResourceUpdates) == 0 {
		return daemon.AcquisitionResult{}, fmt.Errorf("GitHub production returned no session resource")
	}
	if _, err := runner.resources.Apply(ctx, resources.ApplyInput{
		JobID:             job.ID,
		AttemptID:         attempt.ID,
		ProfileRevisionID: job.ProfileRevisionID,
		RunDirectory:      runDirectory,
		Updates:           result.ResourceUpdates,
	}); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("persist GitHub session resource: %w", err)
	}
	return daemon.AcquisitionResult{ResourceOnly: true}, nil
}

func (runner *Runner) runGitHubOAuthConsumption(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (_ daemon.AcquisitionResult, runErr error) {
	config, err := decodeGitHubSessionConfig(job)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	if err := validateGitHubOAuthConfig(config); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	fixture, err := runner.loadFixture(config.OAuthFixtureRef)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	selectedGroups, err := selectedOAuthGroups(fixture["selectedGroups"], config.SelectedGroupIDs)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	site, ok := fixture["site"].(map[string]any)
	if !ok {
		return daemon.AcquisitionResult{}, fmt.Errorf("OAuth fixture site must be an object")
	}
	oauthFixture, ok := fixture["oauth"].(map[string]any)
	if !ok {
		return daemon.AcquisitionResult{}, fmt.Errorf("OAuth fixture behavior must be an object")
	}
	leased, err := runner.resources.LeaseUsable(ctx, resources.LeaseUsableInput{
		ResourceType:   "github-session",
		OwnerJobID:     job.ID,
		OwnerAttemptID: attempt.ID,
		TTL:            runner.leaseTTL,
		Metadata:       map[string]any{"purpose": "oauth-consume"},
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease GitHub session resource: %w", err)
	}
	defer func() {
		reason := "oauth-complete"
		if runErr != nil {
			reason = "oauth-failed"
		}
		if _, err := runner.jobs.ReleaseLease(ctx, leased.Lease.ID, attempt.ID, reason); err != nil && runErr == nil {
			runErr = fmt.Errorf("release GitHub session lease: %w", err)
		}
	}()
	materialReference, err := parseWorkerSecretReference(leased.Resource.MaterialRef)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("parse GitHub session material reference: %w", err)
	}
	contractLease, err := workerLease(leased.Lease)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	sessionMaterialInput := "github.material"
	secretReferences := map[string]secrets.Reference{
		sessionMaterialInput: materialReference,
	}
	for inputName, rawReference := range config.KeySecretRefs {
		reference, err := secrets.ParseReference(rawReference)
		if err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("parse OAuth key reference %q: %w", inputName, err)
		}
		secretReferences[inputName] = reference
	}
	runDirectory, err := runner.stageDirectory(job.ID, attempt.ID, "oauth-consume")
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	result, err := runner.dispatch(ctx, workers.DispatchInput{
		Mode:    "fixture",
		Process: runner.githubWorker,
		Request: contracts.JobRequest{
			SchemaVersion:     "v1",
			ProtocolVersion:   workers.ProtocolV1,
			JobID:             job.ID,
			AttemptID:         attempt.ID,
			ProfileRevisionID: job.ProfileRevisionID,
			TaskType:          "site.oauth.consume",
			Deadline:          runner.now().UTC().Add(2 * time.Minute),
			RunDirectory:      runDirectory,
			Config: map[string]any{
				"mode":                  "fixture",
				"sessionResourceId":     leased.Resource.ID,
				"sessionMaterialSecret": sessionMaterialInput,
				"site":                  site,
				"selectedGroups":        selectedGroups,
				"fixture":               oauthFixture,
			},
			TransientSecrets: map[string]string{},
			Leases:           []contracts.ResourceLease{contractLease},
		},
		SecretReferences: secretReferences,
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("dispatch OAuth consumption worker: %w", err)
	}
	if len(result.ResourceUpdates) > 0 {
		if _, err := runner.resources.Apply(ctx, resources.ApplyInput{
			JobID:             job.ID,
			AttemptID:         attempt.ID,
			ProfileRevisionID: job.ProfileRevisionID,
			RunDirectory:      runDirectory,
			Updates:           result.ResourceUpdates,
		}); err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("persist OAuth session update: %w", err)
		}
	}
	if err := requireSucceeded(result); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("OAuth consumption worker: %w", err)
	}
	document, err := resultDocument(result)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	identityRef, _ := leased.Resource.Data["identityRef"].(string)
	siteVersion, _ := site["version"].(string)
	normalized, err := credentials.NormalizeWorkerResult(document, credentials.NormalizeOptions{
		Protocol:          credentials.ProtocolGHSession,
		JobID:             job.ID,
		AttemptID:         attempt.ID,
		ProfileRevisionID: job.ProfileRevisionID,
		SourceIdentityRef: identityRef,
		SiteVersion:       siteVersion,
		ConnectorVersions: config.ConnectorVersions,
		Platform:          "openai",
		ProtocolHints:     []string{"openai-compatible"},
		AcquiredAt:        runner.now().UTC(),
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("normalize OAuth pipeline result: %w", err)
	}
	if len(normalized) != 1 {
		return daemon.AcquisitionResult{}, fmt.Errorf("OAuth pipeline requires exactly one normalized credential")
	}
	record, err := sinks.CredentialRecordFromNormalized(normalized[0])
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	deliveryKey, err := workflow.DeliveryIdempotencyKey(workflow.DeliveryIdentity{
		CredentialID: record.ID,
		SinkID:       config.SinkID,
		Mapping:      config.SinkMapping,
	})
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	return daemon.AcquisitionResult{
		Credential: record,
		Deliveries: []sinks.DeliveryInput{{
			ID:             "delivery-" + deliveryKey[:32],
			SinkID:         config.SinkID,
			Mapping:        config.SinkMapping,
			IdempotencyKey: deliveryKey,
		}},
	}, nil
}

func decodeGitHubSessionConfig(job jobs.Job) (githubSessionConfig, error) {
	var config githubSessionConfig
	if err := decodeJobConfig(job, "githubSession", &config); err != nil {
		return githubSessionConfig{}, err
	}
	return config, nil
}

func validateGitHubProductionConfig(config githubSessionConfig) error {
	if config.SessionID == "" ||
		config.SourceIdentityRef == "" ||
		config.EmailSecretRef == "" ||
		config.PasswordSecretRef == "" ||
		config.OTPSecretRef == "" ||
		config.LifecycleFixtureRef == "" {
		return fmt.Errorf("GitHub production pipeline configuration is incomplete")
	}
	return nil
}

func validateGitHubOAuthConfig(config githubSessionConfig) error {
	if config.OAuthFixtureRef == "" ||
		len(config.SelectedGroupIDs) == 0 ||
		len(config.KeySecretRefs) == 0 ||
		len(config.ConnectorVersions) == 0 ||
		config.SinkID == "" ||
		config.SinkMapping == nil {
		return fmt.Errorf("GitHub OAuth pipeline configuration is incomplete")
	}
	return nil
}

func nestedObject(root map[string]any, path ...string) (map[string]any, error) {
	var current any = root
	for _, field := range path {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("pipeline fixture path is not an object")
		}
		current = object[field]
	}
	object, ok := current.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("pipeline fixture object is missing")
	}
	return object, nil
}

func selectedOAuthGroups(raw any, identifiers []string) ([]any, error) {
	wanted := make(map[string]struct{}, len(identifiers))
	for _, identifier := range identifiers {
		wanted[identifier] = struct{}{}
	}
	rawGroups, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("OAuth fixture selected groups must be an array")
	}
	selected := make([]any, 0, len(wanted))
	for _, rawGroup := range rawGroups {
		group, ok := rawGroup.(map[string]any)
		if !ok {
			continue
		}
		identifier, _ := group["id"].(string)
		if _, exists := wanted[identifier]; exists {
			selected = append(selected, group)
			delete(wanted, identifier)
		}
	}
	if len(wanted) != 0 || len(selected) == 0 {
		return nil, fmt.Errorf("OAuth selected group is absent from fixture")
	}
	return selected, nil
}
