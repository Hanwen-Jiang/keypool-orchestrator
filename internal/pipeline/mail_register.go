package pipeline

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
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

type mailRegisterConfig struct {
	MailboxResourceID string            `json:"mailboxResourceId"`
	SourceIdentityRef string            `json:"sourceIdentityRef"`
	AddressSecretRef  string            `json:"addressSecretRef"`
	AccountSecretRef  string            `json:"accountSecretRef"`
	MailFixtureRef    string            `json:"mailFixtureRef"`
	SiteFixtureRef    string            `json:"siteFixtureRef"`
	SelectedGroupID   string            `json:"selectedGroupId"`
	KeyOptions        map[string]any    `json:"keyOptions"`
	APIBaseURL        string            `json:"apiBaseURL"`
	Platform          string            `json:"platform"`
	SiteVersion       string            `json:"siteVersion"`
	ConnectorVersions map[string]string `json:"connectorVersions"`
	SinkID            string            `json:"sinkId"`
	SinkMapping       map[string]any    `json:"sinkMapping"`
}

func (runner *Runner) runMailRegister(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (_ daemon.AcquisitionResult, runErr error) {
	var config mailRegisterConfig
	if err := decodeJobConfig(job, "mailRegister", &config); err != nil {
		if errors.Is(err, errExecutionConfigMissing) {
			return daemon.AcquisitionResult{}, &workflow.TypedError{
				Category: workflow.ErrorUnsupportedCapability,
				Message:  "mail registration execution capability is not installed",
			}
		}
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "mail registration execution configuration is invalid",
		}
	}
	if err := validateMailRegisterConfig(config); err != nil {
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "mail registration execution configuration is invalid",
		}
	}
	addressReference, err := secrets.ParseReference(config.AddressSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("parse mail address reference: %w", err)
	}
	accountReference, err := secrets.ParseReference(config.AccountSecretRef)
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("parse mail account reference: %w", err)
	}
	mailFixture, err := runner.loadFixture(config.MailFixtureRef)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	siteFixture, err := runner.loadFixture(config.SiteFixtureRef)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	lease, err := runner.jobs.AcquireLease(ctx, jobs.AcquireLeaseInput{
		ID:             mailboxLeaseID(config.MailboxResourceID, attempt.ID),
		ResourceType:   "mailbox",
		ResourceID:     config.MailboxResourceID,
		OwnerJobID:     job.ID,
		OwnerAttemptID: attempt.ID,
		TTL:            runner.leaseTTL,
		Metadata:       map[string]any{"purpose": "mail-register"},
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("acquire mail pipeline mailbox lease: %w", err)
	}
	defer func() {
		reason := "pipeline-complete"
		if runErr != nil {
			reason = "pipeline-failed"
		}
		if _, err := runner.jobs.ReleaseLease(ctx, lease.ID, attempt.ID, reason); err != nil && runErr == nil {
			runErr = fmt.Errorf("release mail pipeline mailbox lease: %w", err)
		}
	}()
	contractLease, err := workerLease(lease)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}

	otpReference, err := runner.resumableMailOTPReference(ctx, job.ID)
	if errors.Is(err, sql.ErrNoRows) {
		otpReference, err = runner.runMailOTP(
			ctx,
			job,
			attempt,
			config,
			mailFixture,
			contractLease,
			addressReference,
		)
	}
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}

	siteDirectory, err := runner.stageDirectory(job.ID, attempt.ID, "site-register")
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	siteAddressInput := "site.address"
	siteAccountInput := "site.account"
	siteOTPInput := "site.otp"
	siteResult, err := runner.dispatch(ctx, workers.DispatchInput{
		Mode:    "fixture",
		Process: runner.compatibilityWorker,
		Request: contracts.JobRequest{
			SchemaVersion:     "v1",
			ProtocolVersion:   workers.ProtocolV1,
			JobID:             job.ID,
			AttemptID:         attempt.ID,
			ProfileRevisionID: job.ProfileRevisionID,
			TaskType:          "site.family.execute",
			Deadline:          runner.now().UTC().Add(2 * time.Minute),
			RunDirectory:      siteDirectory,
			Config: map[string]any{
				"mode":        "fixture",
				"siteFixture": siteFixture,
				"identity": map[string]any{
					"resourceId":    config.MailboxResourceID,
					"addressSecret": siteAddressInput,
					"accountSecret": siteAccountInput,
					"otpSecret":     siteOTPInput,
				},
				"selectedGroupId": config.SelectedGroupID,
				"keyOptions":      config.KeyOptions,
			},
			TransientSecrets: map[string]string{},
			Leases:           []contracts.ResourceLease{contractLease},
		},
		SecretReferences: map[string]secrets.Reference{
			siteAddressInput: addressReference,
			siteAccountInput: accountReference,
			siteOTPInput:     otpReference,
		},
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("dispatch site registration worker: %w", err)
	}
	if err := requireSucceeded(siteResult); err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("site registration worker: %w", err)
	}
	document, err := resultDocument(siteResult)
	if err != nil {
		return daemon.AcquisitionResult{}, err
	}
	normalized, err := credentials.NormalizeWorkerResult(document, credentials.NormalizeOptions{
		Protocol:          credentials.ProtocolMailRegister,
		JobID:             job.ID,
		AttemptID:         attempt.ID,
		ProfileRevisionID: job.ProfileRevisionID,
		SourceIdentityRef: config.SourceIdentityRef,
		SiteVersion:       config.SiteVersion,
		ConnectorVersions: config.ConnectorVersions,
		APIBaseURL:        config.APIBaseURL,
		Platform:          config.Platform,
		ProtocolHints:     []string{"openai-compatible"},
		BalanceCurrency:   "USD",
		AcquiredAt:        runner.now().UTC(),
	})
	if err != nil {
		return daemon.AcquisitionResult{}, fmt.Errorf("normalize mail pipeline result: %w", err)
	}
	if len(normalized) != 1 {
		return daemon.AcquisitionResult{}, fmt.Errorf("mail pipeline requires exactly one normalized credential")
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

func (runner *Runner) resumableMailOTPReference(
	ctx context.Context,
	jobID string,
) (secrets.Reference, error) {
	resource, err := runner.resources.FindResumableForJob(ctx, jobID, "mail-message", "claimed")
	if err != nil {
		return secrets.Reference{}, err
	}
	reference, err := parseWorkerSecretReference(resource.MaterialRef)
	if err != nil {
		return secrets.Reference{}, fmt.Errorf("parse resumable mail OTP reference: %w", err)
	}
	return reference, nil
}

func (runner *Runner) runMailOTP(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
	config mailRegisterConfig,
	mailFixture map[string]any,
	contractLease contracts.ResourceLease,
	addressReference secrets.Reference,
) (secrets.Reference, error) {
	otpDirectory, err := runner.stageDirectory(job.ID, attempt.ID, "mail-otp")
	if err != nil {
		return secrets.Reference{}, err
	}
	mailAddressInput := "mail.address"
	otpResult, err := runner.dispatch(ctx, workers.DispatchInput{
		Mode:    "fixture",
		Process: runner.compatibilityWorker,
		Request: contracts.JobRequest{
			SchemaVersion:     "v1",
			ProtocolVersion:   workers.ProtocolV1,
			JobID:             job.ID,
			AttemptID:         attempt.ID,
			ProfileRevisionID: job.ProfileRevisionID,
			TaskType:          "mail.otp.poll",
			Deadline:          runner.now().UTC().Add(2 * time.Minute),
			RunDirectory:      otpDirectory,
			Config: map[string]any{
				"mode":               "fixture",
				"phase":              "poll",
				"identityRef":        config.SourceIdentityRef,
				"purpose":            "site-registration",
				"snapshotResourceId": mailSnapshotResourceID(job.ID, attempt.ID),
				"messageSource":      "mail-api",
				"address": map[string]any{
					"resourceId":    config.MailboxResourceID,
					"addressSecret": mailAddressInput,
				},
				"site": mailFixture["site"],
				"snapshot": map[string]any{
					"resourceId":        mailSnapshotResourceID(job.ID, attempt.ID),
					"mailboxResourceId": config.MailboxResourceID,
					"identityRef":       config.SourceIdentityRef,
					"purpose":           "site-registration",
					"messageIds":        snapshotMessageIDs(mailFixture["before"]),
					"capturedAt":        mailFixtureSiteRequestedAfter(mailFixture),
				},
				"fixture": map[string]any{
					"apiMapping": mailFixture["apiMapping"],
					"messages":   mailFixture["after"],
				},
			},
			TransientSecrets: map[string]string{},
			Leases:           []contracts.ResourceLease{contractLease},
		},
		SecretReferences: map[string]secrets.Reference{mailAddressInput: addressReference},
	})
	if err != nil {
		return secrets.Reference{}, fmt.Errorf("dispatch mail OTP worker: %w", err)
	}
	if err := requireSucceeded(otpResult); err != nil {
		return secrets.Reference{}, fmt.Errorf("mail OTP worker: %w", err)
	}
	otpReference, err := outputSecretReference(otpResult, "mail-otp", "valueRef")
	if err != nil {
		return secrets.Reference{}, err
	}
	artifactRef, err := outputString(otpResult, "mail-otp", "secretArtifactRef")
	if err != nil {
		return secrets.Reference{}, err
	}
	for index := range otpResult.ResourceUpdates {
		update := &otpResult.ResourceUpdates[index]
		if update.ResourceType != "mail-message" || update.Action != "create" {
			continue
		}
		if update.Data == nil {
			update.Data = map[string]any{}
		}
		update.Data["materialArtifactRef"] = artifactRef
	}
	if len(otpResult.ResourceUpdates) == 0 {
		return secrets.Reference{}, fmt.Errorf("mail OTP worker returned no claim resource")
	}
	if _, err := runner.resources.Apply(ctx, resources.ApplyInput{
		JobID:             job.ID,
		AttemptID:         attempt.ID,
		ProfileRevisionID: job.ProfileRevisionID,
		RunDirectory:      otpDirectory,
		Updates:           otpResult.ResourceUpdates,
	}); err != nil {
		return secrets.Reference{}, fmt.Errorf(
			"persist mail OTP resources: %w",
			resourceApplyFailure(err),
		)
	}
	return otpReference, nil
}

func validateMailRegisterConfig(config mailRegisterConfig) error {
	if config.MailboxResourceID == "" ||
		config.SourceIdentityRef == "" ||
		config.AddressSecretRef == "" ||
		config.AccountSecretRef == "" ||
		config.MailFixtureRef == "" ||
		config.SiteFixtureRef == "" ||
		config.SelectedGroupID == "" ||
		config.APIBaseURL == "" ||
		config.Platform == "" ||
		config.SiteVersion == "" ||
		len(config.ConnectorVersions) == 0 ||
		config.SinkID == "" ||
		config.KeyOptions == nil ||
		config.SinkMapping == nil {
		return fmt.Errorf("mail pipeline configuration is incomplete")
	}
	return nil
}

func mailboxLeaseID(resourceID, attemptID string) string {
	digest := sha256.Sum256([]byte(resourceID + "\x00" + attemptID))
	return fmt.Sprintf("lease-mailbox-%x", digest[:])
}

func mailSnapshotResourceID(jobID, attemptID string) string {
	digest := sha256.Sum256([]byte(jobID + "\x00" + attemptID + "\x00mail-snapshot"))
	return fmt.Sprintf("mail-snapshot-%x", digest[:16])
}

func mailFixtureSiteRequestedAfter(fixture map[string]any) string {
	site, _ := fixture["site"].(map[string]any)
	requestedAfter, _ := site["requestedAfter"].(string)
	return requestedAfter
}

func workerLease(lease jobs.Lease) (contracts.ResourceLease, error) {
	expiresAt, err := time.Parse(time.RFC3339Nano, lease.ExpiresAt)
	if err != nil {
		return contracts.ResourceLease{}, fmt.Errorf("parse pipeline lease expiry: %w", err)
	}
	var metadata map[string]any
	if err := json.Unmarshal([]byte(lease.MetadataJSON), &metadata); err != nil {
		return contracts.ResourceLease{}, fmt.Errorf("decode pipeline lease metadata: %w", err)
	}
	return contracts.ResourceLease{
		LeaseID:      lease.ID,
		ResourceType: lease.ResourceType,
		ResourceID:   lease.ResourceID,
		ExpiresAt:    expiresAt,
		Metadata:     metadata,
	}, nil
}

func snapshotMessageIDs(raw any) []any {
	messages, _ := raw.([]any)
	identifiers := make([]any, 0, len(messages))
	for _, rawMessage := range messages {
		message, _ := rawMessage.(map[string]any)
		identifier, _ := message["id"].(string)
		if identifier != "" {
			identifiers = append(identifiers, identifier)
		}
	}
	return identifiers
}

func outputSecretReference(
	result contracts.JobResult,
	kind string,
	field string,
) (secrets.Reference, error) {
	for _, output := range result.Outputs {
		if output["kind"] != kind {
			continue
		}
		raw, _ := output[field].(string)
		reference, err := parseWorkerSecretReference(raw)
		if err != nil {
			return secrets.Reference{}, fmt.Errorf("parse %s output secret reference: %w", kind, err)
		}
		return reference, nil
	}
	return secrets.Reference{}, fmt.Errorf("worker result is missing %s output", kind)
}

func outputString(result contracts.JobResult, kind string, field string) (string, error) {
	for _, output := range result.Outputs {
		if output["kind"] != kind {
			continue
		}
		value, _ := output[field].(string)
		if value == "" {
			return "", fmt.Errorf("%s output is missing %s", kind, field)
		}
		return value, nil
	}
	return "", fmt.Errorf("worker result is missing %s output", kind)
}

func parseWorkerSecretReference(raw string) (secrets.Reference, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "file" || parsed.Host != "" || parsed.User != nil ||
		parsed.Path == "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return secrets.Reference{}, fmt.Errorf("worker secret must use a local file reference")
	}
	return secrets.ParseReference("file://" + parsed.Path)
}

func requireSucceeded(result contracts.JobResult) error {
	switch result.Status {
	case "succeeded":
		if result.Error != nil || result.Retry != (contracts.RetryAdvice{}) {
			return invalidWorkerFailure()
		}
		return nil
	case "cancelled":
		if result.Error != nil || result.Retry != (contracts.RetryAdvice{}) {
			return invalidWorkerFailure()
		}
		return context.Canceled
	case "failed", "paused":
	default:
		return invalidWorkerFailure()
	}
	if result.Error == nil {
		return invalidWorkerFailure()
	}
	category := workflow.ErrorCategory(result.Error.Category)
	if result.Retry.DelayMS < 0 || (!result.Retry.Recommended && result.Retry.DelayMS != 0) ||
		result.Error.Retryable != result.Retry.Recommended ||
		(result.Retry.Category != "" && result.Retry.Category != result.Error.Category) ||
		(result.Retry.Recommended && category != workflow.ErrorTransientNetwork) {
		return invalidWorkerFailure()
	}
	failure := &workflow.TypedError{
		Category:   category,
		Message:    result.Error.Message,
		Field:      workerFailureDetail(result.Error.Details, "field"),
		Checkpoint: result.Retry.ResumeCheckpoint,
	}
	failure.ReasonCode = workerFailureDetail(result.Error.Details, "reasonCode")
	if failure.ReasonCode == "" {
		failure.ReasonCode = workerFailureDetail(result.Error.Details, "code")
	}
	if result.Status == "paused" &&
		category != workflow.ErrorManualRequired && category != workflow.ErrorStaleRemoteConfig {
		return invalidWorkerFailure()
	}
	if result.Retry.ResumeCheckpoint != "" &&
		category != workflow.ErrorManualRequired && category != workflow.ErrorStaleRemoteConfig {
		return invalidWorkerFailure()
	}
	if err := failure.Validate(); err != nil {
		return invalidWorkerFailure()
	}
	return failure
}

func workerFailureDetail(details map[string]any, field string) string {
	value, _ := details[field].(string)
	return value
}

func invalidWorkerFailure() error {
	return &workflow.TypedError{
		Category: workflow.ErrorFatal,
		Message:  "worker returned invalid failure metadata",
	}
}

func resultDocument(result contracts.JobResult) (map[string]any, error) {
	encoded, err := json.Marshal(result)
	if err != nil {
		return nil, fmt.Errorf("encode worker result: %w", err)
	}
	var document map[string]any
	if err := json.Unmarshal(encoded, &document); err != nil {
		return nil, fmt.Errorf("decode worker result: %w", err)
	}
	return document, nil
}
