package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type TriggerServiceOptions struct {
	Now func() time.Time
}

type TriggerService struct {
	database *sql.DB
	jobs     *jobs.Service
	profiles *profiles.Repository
}

func NewTriggerService(databaseHandle *sql.DB, options TriggerServiceOptions) *TriggerService {
	return &TriggerService{
		database: databaseHandle,
		jobs:     jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: options.Now}),
		profiles: profiles.NewRepository(databaseHandle),
	}
}

func (service *TriggerService) Trigger(
	ctx context.Context,
	request TriggerRequest,
) (TriggerResult, error) {
	if err := validateTriggerRequest(request); err != nil {
		return TriggerResult{}, err
	}
	if request.Source == "dynamic-api" {
		if err := service.authorizeDynamicTrigger(ctx, request); err != nil {
			return TriggerResult{}, err
		}
	}
	revision, err := service.profiles.GetRevision(ctx, request.ProfileRevisionID)
	if err != nil {
		return TriggerResult{}, err
	}
	var profileConfig map[string]any
	if err := json.Unmarshal([]byte(revision.ConfigJSON), &profileConfig); err != nil {
		return TriggerResult{}, fmt.Errorf("decode trigger profile config: %w", err)
	}
	if profileProtocol, exists := profileConfig["protocol"].(string); exists && profileProtocol != request.Protocol {
		return TriggerResult{}, fmt.Errorf(
			"trigger protocol %q does not match profile protocol %q",
			request.Protocol,
			profileProtocol,
		)
	}
	merged, err := mergeConfig(profileConfig, request.Overrides)
	if err != nil {
		return TriggerResult{}, err
	}
	overrides := request.Overrides
	if overrides == nil {
		overrides = map[string]any{}
	}
	idempotencyKey, err := workflow.JobIdempotencyKey(workflow.JobIdentity{
		ProfileRevisionID: request.ProfileRevisionID,
		TargetID:          request.TargetID,
		Protocol:          request.Protocol,
		TriggerKey:        request.TriggerKey,
		Request: map[string]any{
			"jobType":   request.JobType,
			"source":    request.Source,
			"overrides": overrides,
		},
	})
	if err != nil {
		return TriggerResult{}, err
	}
	job, created, err := service.jobs.CreateJobWithStatus(ctx, jobs.CreateJobInput{
		IdempotencyKey:    idempotencyKey,
		Protocol:          request.Protocol,
		JobType:           request.JobType,
		ProfileRevisionID: request.ProfileRevisionID,
		ResolvedConfig: map[string]any{
			"targetId": request.TargetID,
			"config":   merged,
			"trigger": map[string]any{
				"source": request.Source,
			},
		},
	})
	if err != nil {
		return TriggerResult{}, err
	}
	return TriggerResult{JobID: job.ID, Existing: !created}, nil
}

func (service *TriggerService) authorizeDynamicTrigger(
	ctx context.Context,
	request TriggerRequest,
) error {
	var rowEnabled int
	var configJSON string
	err := service.database.QueryRowContext(ctx, `
		SELECT enabled, config_json
		FROM schedules
		WHERE profile_revision_id = ?
		  AND target_id = ?
		  AND protocol = ?
		  AND job_type = ?
		  AND policy = 'dynamic'`,
		request.ProfileRevisionID,
		request.TargetID,
		request.Protocol,
		request.JobType,
	).Scan(&rowEnabled, &configJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("dynamic trigger has no matching enabled schedule")
	}
	if err != nil {
		return fmt.Errorf("load dynamic trigger schedule: %w", err)
	}
	var config struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.Unmarshal([]byte(configJSON), &config); err != nil {
		return fmt.Errorf("decode dynamic trigger schedule: %w", err)
	}
	if rowEnabled != 1 || !config.Enabled {
		return fmt.Errorf("dynamic trigger schedule is disabled")
	}
	return nil
}

func validateTriggerRequest(request TriggerRequest) error {
	if blank(request.ProfileRevisionID) ||
		blank(request.TargetID) ||
		blank(request.JobType) ||
		blank(request.TriggerKey) {
		return fmt.Errorf("trigger profile, target, job type, and idempotency key are required")
	}
	if request.Protocol != "gh-session" && request.Protocol != "mail-register" {
		return fmt.Errorf("unsupported trigger protocol %q", request.Protocol)
	}
	switch request.Source {
	case "manual-cli", "dynamic-api", "random-window", "pool-demand":
	default:
		return fmt.Errorf("unsupported trigger source %q", request.Source)
	}
	return nil
}

func mergeConfig(base, overrides map[string]any) (map[string]any, error) {
	encoded, err := json.Marshal(base)
	if err != nil {
		return nil, fmt.Errorf("clone trigger profile config: %w", err)
	}
	var merged map[string]any
	if err := json.Unmarshal(encoded, &merged); err != nil {
		return nil, fmt.Errorf("decode cloned trigger profile config: %w", err)
	}
	if merged == nil {
		merged = map[string]any{}
	}
	mergeObjects(merged, overrides)
	return merged, nil
}

func mergeObjects(target, source map[string]any) {
	for key, value := range source {
		sourceObject, sourceIsObject := value.(map[string]any)
		targetObject, targetIsObject := target[key].(map[string]any)
		if sourceIsObject && targetIsObject {
			mergeObjects(targetObject, sourceObject)
			continue
		}
		target[key] = value
	}
}
