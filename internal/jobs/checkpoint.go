package jobs

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func (service *Service) ApplyCheckpointRepair(
	ctx context.Context,
	input ApplyCheckpointRepairInput,
) (Job, Event, error) {
	if input.JobID == "" || input.AttemptID == "" || input.ProfileRevisionID == "" ||
		strings.TrimSpace(input.Stage) == "" || input.Message == "" {
		return Job{}, Event{}, fmt.Errorf("checkpoint repair requires job, attempt, profile, stage, and message")
	}
	if input.Mode != "run-only" && input.Mode != "new-revision" {
		return Job{}, Event{}, fmt.Errorf("checkpoint repair mode is unsupported")
	}
	if !validSHA256(input.OptionRevisionSHA256) {
		return Job{}, Event{}, fmt.Errorf("checkpoint repair option revision must be SHA-256")
	}
	if input.ExpectedRunConfig == nil || input.RunConfig == nil {
		return Job{}, Event{}, fmt.Errorf("checkpoint repair expected and replacement run configs are required")
	}
	if err := profiles.ValidatePersistentConfig(input.ExpectedRunConfig); err != nil {
		return Job{}, Event{}, fmt.Errorf("validate expected checkpoint run config: %w", err)
	}
	if err := profiles.ValidatePersistentConfig(input.RunConfig); err != nil {
		return Job{}, Event{}, fmt.Errorf("validate repaired run config: %w", err)
	}
	var expectedCheckpoint map[string]any
	if err := json.Unmarshal([]byte(input.ExpectedCheckpointJSON), &expectedCheckpoint); err != nil || len(expectedCheckpoint) == 0 {
		return Job{}, Event{}, fmt.Errorf("checkpoint repair expected checkpoint is invalid")
	}
	if _, err := service.machine.Transition(workflow.StatePaused, workflow.StatePreflight); err != nil {
		return Job{}, Event{}, err
	}
	expectedRunConfigJSON, err := canonicalObject(input.ExpectedRunConfig)
	if err != nil {
		return Job{}, Event{}, err
	}

	now := service.now().UTC().Format(time.RFC3339Nano)
	event := Event{
		JobID: input.JobID, AttemptID: input.AttemptID,
		Stage: input.Stage, Timestamp: now, Severity: EventSeverityInfo,
		Message: input.Message,
	}
	err = database.WithTx(ctx, service.repository.database, func(transaction database.Tx) error {
		var currentState, currentRevision, currentResolved, currentCheckpoint string
		if err := transaction.QueryRowContext(ctx, `
			SELECT state, profile_revision_id, resolved_config_json, checkpoint_json
			FROM jobs
			WHERE id = ?`, input.JobID,
		).Scan(&currentState, &currentRevision, &currentResolved, &currentCheckpoint); err != nil {
			return fmt.Errorf("load checkpoint repair job: %w", err)
		}
		if workflow.State(currentState) != workflow.StatePaused || currentCheckpoint != input.ExpectedCheckpointJSON {
			return fmt.Errorf("%w for job %q", ErrCheckpointConflict, input.JobID)
		}
		if input.Mode == "run-only" && input.ProfileRevisionID != currentRevision {
			return fmt.Errorf("run-only checkpoint repair cannot change profile revision")
		}
		var revisionCount int
		if err := transaction.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM profile_revisions WHERE id = ?`, input.ProfileRevisionID,
		).Scan(&revisionCount); err != nil {
			return fmt.Errorf("verify repaired profile revision: %w", err)
		}
		if revisionCount != 1 {
			return fmt.Errorf("repaired profile revision is unavailable")
		}
		var resolvedConfig map[string]any
		if err := json.Unmarshal([]byte(currentResolved), &resolvedConfig); err != nil || resolvedConfig == nil {
			return fmt.Errorf("decode checkpoint repair run snapshot")
		}
		currentRunConfig, ok := resolvedConfig["config"].(map[string]any)
		if !ok {
			return fmt.Errorf("%w: current run config is unavailable", ErrCheckpointConflict)
		}
		currentRunConfigJSON, err := canonicalObject(currentRunConfig)
		if err != nil {
			return err
		}
		if currentRunConfigJSON != expectedRunConfigJSON {
			return fmt.Errorf("%w: current run config changed", ErrCheckpointConflict)
		}
		clonedConfigJSON, err := canonicalObject(input.RunConfig)
		if err != nil {
			return err
		}
		var clonedConfig map[string]any
		if err := json.Unmarshal([]byte(clonedConfigJSON), &clonedConfig); err != nil {
			return fmt.Errorf("clone checkpoint repair run config: %w", err)
		}
		resolvedConfig["config"] = clonedConfig
		if err := profiles.ValidatePersistentConfig(resolvedConfig); err != nil {
			return fmt.Errorf("validate repaired job snapshot: %w", err)
		}
		resolvedJSON, err := canonicalObject(resolvedConfig)
		if err != nil {
			return err
		}
		if err := transaction.QueryRowContext(ctx, `
			SELECT COALESCE(MAX(sequence), 0) + 1
			FROM events
			WHERE attempt_id = ?`, input.AttemptID,
		).Scan(&event.Sequence); err != nil {
			return fmt.Errorf("derive checkpoint repair event sequence: %w", err)
		}
		payloadJSON, err := canonicalObject(map[string]any{
			"mode": input.Mode, "optionRevisionSha256": input.OptionRevisionSHA256,
		})
		if err != nil {
			return err
		}
		event.PayloadJSON = payloadJSON
		result, err := transaction.ExecContext(ctx, `
			UPDATE jobs
			SET state = ?, profile_revision_id = ?, resolved_config_json = ?,
			    checkpoint_json = NULL, updated_at = ?
			WHERE id = ? AND state = ? AND checkpoint_json = ?`,
			workflow.StatePreflight,
			input.ProfileRevisionID,
			resolvedJSON,
			now,
			input.JobID,
			workflow.StatePaused,
			input.ExpectedCheckpointJSON,
		)
		if err != nil {
			return fmt.Errorf("apply checkpoint repair: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count checkpoint repair update: %w", err)
		}
		if affected != 1 {
			return fmt.Errorf("%w for job %q", ErrCheckpointConflict, input.JobID)
		}
		inserted, err := transaction.ExecContext(ctx, `
			INSERT INTO events
				(job_id, attempt_id, sequence, stage, timestamp, severity, message, payload_json)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			event.JobID,
			event.AttemptID,
			event.Sequence,
			event.Stage,
			event.Timestamp,
			event.Severity,
			event.Message,
			event.PayloadJSON,
		)
		if err != nil {
			return fmt.Errorf("insert checkpoint repair event: %w", err)
		}
		event.ID, err = inserted.LastInsertId()
		if err != nil {
			return fmt.Errorf("read checkpoint repair event ID: %w", err)
		}
		return nil
	})
	if err != nil {
		return Job{}, Event{}, err
	}
	job, err := service.GetJob(ctx, input.JobID)
	if err != nil {
		return Job{}, Event{}, err
	}
	return job, event, nil
}
