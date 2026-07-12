package pipeline

import (
	"context"
	"fmt"
	"reflect"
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

func (runner *Runner) runGitHubOAuthConsumptionLive(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
	config githubOAuthConfig,
) (_ daemon.AcquisitionResult, runErr error) {
	if config.Mode != githubModeLive || config.Live.Mode != githubModeLive {
		return daemon.AcquisitionResult{}, invalidLiveOAuthConfig()
	}
	projection, err := runner.loadLiveOAuthSiteProjection(ctx, job)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	sessionID := liveGitHubSessionID(job.ProfileRevisionID, config.Live.SourceIdentityRef)
	leased := make([]resources.LeasedResource, 0, 2)
	contractLeases := make([]contracts.ResourceLease, 0, 2)
	defer func() {
		if err := runner.releaseLiveGitHubLeases(
			ctx, attempt.ID, leased, "oauth-complete", "oauth-failed", runErr,
		); err != nil && runErr == nil {
			runErr = err
		}
	}()
	session, _, err := runner.leaseLiveGitHubResource(
		ctx, job, attempt, "github-session", sessionID, "oauth-consume",
		[]string{"active"}, &leased, &contractLeases,
	)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("lease live OAuth GitHub session: %w", err)
	}
	affinity, err := liveGitHubSessionProxyAffinity(session.Resource, job, config.Live)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	resolvedProxy, err := runner.acquireLiveGitHubProxy(
		ctx, job, attempt, config.Live.Browser, &affinity, "oauth-consume",
		&leased, &contractLeases,
	)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("acquire live OAuth proxy: %w", err)
	}
	proxySucceeded := false
	defer func() {
		if err := resolvedProxy.release(ctx, runner.proxyManager, proxySucceeded); err != nil && runErr == nil {
			runErr = fmt.Errorf("release live OAuth proxy: %w", err)
		}
	}()
	materialReference, err := parseWorkerSecretReference(session.Resource.MaterialRef)
	if err != nil {
		return daemon.AcquisitionResult{}, invalidLiveOAuthConfig()
	}
	runDirectory, err := runner.liveGitHubStageDirectory(job.ID, attempt.ID)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	selectedGroups := make([]any, 0, len(projection.SelectedGroups))
	for _, group := range projection.SelectedGroups {
		selectedGroups = append(selectedGroups, map[string]any{
			"id": group.ID, "keyName": group.KeyName,
			"keyOptions": cloneLiveOAuthObject(group.KeyOptions),
		})
	}
	deadline := runner.now().UTC().Add(2 * time.Minute)
	request := contracts.JobRequest{
		SchemaVersion: "v1", ProtocolVersion: workers.ProtocolV1,
		JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		TaskType: "site.oauth.consume", Deadline: deadline, RunDirectory: runDirectory,
		Config: map[string]any{
			"mode": githubModeLive, "sessionResourceId": sessionID,
			"sessionMaterialSecret":    githubMaterialInput,
			"site":                     projection.Manifest,
			"selectedGroups":           selectedGroups,
			"selectedGroupsCheckpoint": projection.Checkpoint,
			"browser":                  resolvedProxy.browserRequest(config.Live.Browser),
		},
		TransientSecrets: map[string]string{}, Leases: contractLeases,
	}
	result, err := runner.dispatch(ctx, workers.DispatchInput{
		Mode: githubModeLive, Process: runner.githubWorker, Request: request,
		SecretReferences: map[string]secrets.Reference{githubMaterialInput: materialReference},
		RuntimeSecrets:   resolvedProxy.runtimeSecrets(),
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("dispatch live OAuth worker: %w", err)
	}
	if err := validateLiveOAuthLifecycleResult(result, sessionID, projection); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	if len(result.ResourceUpdates) > 0 {
		applied, err := runner.applyLiveGitHubLifecycleUpdates(
			context.WithoutCancel(ctx), job, attempt, runDirectory, result.ResourceUpdates,
		)
		if err != nil {
			return daemon.AcquisitionResult{}, fmt.Errorf("persist live OAuth session update: %w", err)
		}
		if len(applied) != 1 || applied[0].ID != sessionID ||
			applied[0].MaterialRef != session.Resource.MaterialRef {
			return daemon.AcquisitionResult{}, invalidLiveOAuthLifecycleUpdate()
		}
	}
	if err := requireSucceeded(result); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("live OAuth worker: %w", err)
	}
	proxySucceeded = true
	document, err := resultDocument(result)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	identityRef, ok := session.Resource.Data["identityRef"].(string)
	if !ok || identityRef != config.Live.SourceIdentityRef {
		return daemon.AcquisitionResult{}, invalidLiveOAuthConfig()
	}
	normalized, err := credentials.NormalizeWorkerResult(document, credentials.NormalizeOptions{
		Protocol: credentials.ProtocolGHSession,
		JobID:    job.ID, AttemptID: attempt.ID, ProfileRevisionID: job.ProfileRevisionID,
		SourceIdentityRef: identityRef, SiteVersion: projection.Version,
		ConnectorVersions: projection.ConnectorVersions,
		APIBaseURL:        projection.APIBaseURL, Platform: "openai",
		ProtocolHints: []string{"openai-compatible"}, AcquiredAt: runner.now().UTC(),
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("normalize live OAuth result: %w", err)
	}
	if err := validateLiveOAuthNormalizedGroups(normalized, projection); err != nil {
		return daemon.AcquisitionResult{}, err
	}
	batch := make([]sinks.EnqueueBatchInput, 0, len(normalized))
	for _, normalizedCredential := range normalized {
		record, err := sinks.CredentialRecordFromNormalized(normalizedCredential)
		if err != nil {
			return daemon.AcquisitionResult{}, err
		}
		groupID := normalizedCredential.Credential.UpstreamGroup.ID
		deliveries, err := runner.compileProfileDeliveries(
			ctx, job, record, projection.SiteID, groupID,
		)
		if err != nil {
			return daemon.AcquisitionResult{}, err
		}
		batch = append(batch, sinks.EnqueueBatchInput{Credential: record, Deliveries: deliveries})
	}
	return daemon.AcquisitionResult{Acquisitions: batch}, nil
}

func validateLiveOAuthLifecycleResult(
	result contracts.JobResult,
	sessionID string,
	projection liveOAuthSiteProjection,
) error {
	if len(result.ResourceUpdates) > 1 {
		return invalidLiveOAuthLifecycleUpdate()
	}
	if result.Status == "succeeded" {
		if len(result.ResourceUpdates) != 1 || result.Error != nil {
			return invalidLiveOAuthLifecycleUpdate()
		}
		update := result.ResourceUpdates[0]
		if update.ResourceType != "github-session" || update.ResourceID != sessionID ||
			update.Action != "update" || update.State != "active" ||
			!exactLiveGitHubUpdateData(
				update.Data, []string{"consumedSiteId", "consumedGroups", "consumedAt"},
			) || update.Data["consumedSiteId"] != projection.SiteID ||
			!validLiveGitHubTimestamp(update.Data["consumedAt"]) ||
			!reflect.DeepEqual(
				liveOAuthStringList(update.Data["consumedGroups"]), liveOAuthProjectionGroupIDs(projection),
			) {
			return invalidLiveOAuthLifecycleUpdate()
		}
		return nil
	}
	if len(result.ResourceUpdates) == 0 {
		return nil
	}
	if result.Status != "failed" || result.Error == nil {
		return invalidLiveOAuthLifecycleUpdate()
	}
	update := result.ResourceUpdates[0]
	if update.ResourceType != "github-session" || update.ResourceID != sessionID ||
		!exactLiveGitHubUpdateData(update.Data, []string{"classifiedAt", "reasonCode"}) ||
		!validLiveGitHubTimestamp(update.Data["classifiedAt"]) {
		return invalidLiveOAuthLifecycleUpdate()
	}
	reasonCode, _ := update.Data["reasonCode"].(string)
	switch {
	case result.Error.Category == string(workflow.ErrorManualRequired) &&
		update.Action == "update" && update.State == "login_required" &&
		reasonCode == "login_required":
		return nil
	case result.Error.Category == string(workflow.ErrorFatal) &&
		update.Action == "quarantine" && update.State == "suspended" &&
		reasonCode == "suspended":
		return nil
	default:
		return invalidLiveOAuthLifecycleUpdate()
	}
}

func validateLiveOAuthNormalizedGroups(
	normalized []credentials.NormalizedCredential,
	projection liveOAuthSiteProjection,
) error {
	if len(normalized) != len(projection.SelectedGroups) {
		return invalidLiveOAuthWorkerOutput()
	}
	wanted := make(map[string]struct{}, len(projection.SelectedGroups))
	for _, group := range projection.SelectedGroups {
		wanted[group.ID] = struct{}{}
	}
	for _, candidate := range normalized {
		credential := candidate.Credential
		if credential.SiteID != projection.SiteID || credential.APIBaseURL != projection.APIBaseURL ||
			credential.Platform != "openai" || credential.UpstreamGroup == nil {
			return invalidLiveOAuthWorkerOutput()
		}
		if _, exists := wanted[credential.UpstreamGroup.ID]; !exists {
			return invalidLiveOAuthWorkerOutput()
		}
		delete(wanted, credential.UpstreamGroup.ID)
	}
	if len(wanted) != 0 {
		return invalidLiveOAuthWorkerOutput()
	}
	return nil
}

func liveOAuthProjectionGroupIDs(projection liveOAuthSiteProjection) []string {
	result := make([]string, 0, len(projection.SelectedGroups))
	for _, group := range projection.SelectedGroups {
		result = append(result, group.ID)
	}
	return result
}

func liveOAuthStringList(raw any) []string {
	var result []string
	switch values := raw.(type) {
	case []any:
		for _, rawValue := range values {
			value, ok := rawValue.(string)
			if !ok {
				return nil
			}
			result = append(result, value)
		}
	case []string:
		result = append(result, values...)
	default:
		return nil
	}
	return result
}

func invalidLiveOAuthLifecycleUpdate() error {
	return &workflow.TypedError{
		Category: workflow.ErrorFatal,
		Message:  "live OAuth session update is invalid",
	}
}

func invalidLiveOAuthWorkerOutput() error {
	return &workflow.TypedError{
		Category: workflow.ErrorFatal,
		Message:  "live OAuth worker output is invalid",
	}
}
