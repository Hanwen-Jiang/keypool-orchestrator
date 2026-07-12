package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type ServiceOptions struct {
	Now func() time.Time
}

type Service struct {
	repository *Repository
	machine    workflow.Machine
	now        func() time.Time
}

func NewService(databaseHandle *sql.DB, options ServiceOptions) *Service {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		repository: NewRepository(databaseHandle),
		machine:    workflow.NewMachine(),
		now:        now,
	}
}

func (service *Service) CreateJob(ctx context.Context, input CreateJobInput) (Job, error) {
	job, _, err := service.CreateJobWithStatus(ctx, input)
	return job, err
}

func (service *Service) CreateJobWithStatus(
	ctx context.Context,
	input CreateJobInput,
) (Job, bool, error) {
	if !validSHA256(input.IdempotencyKey) {
		return Job{}, false, fmt.Errorf("job idempotency key must be a lowercase SHA-256 value")
	}
	if input.Protocol != "gh-session" && input.Protocol != "mail-register" {
		return Job{}, false, fmt.Errorf("unsupported acquisition protocol %q", input.Protocol)
	}
	if strings.TrimSpace(input.JobType) == "" || strings.TrimSpace(input.ProfileRevisionID) == "" {
		return Job{}, false, fmt.Errorf("job type and profile revision are required")
	}
	resolvedConfig := input.ResolvedConfig
	if resolvedConfig == nil {
		resolvedConfig = map[string]any{}
	}
	if err := profiles.ValidatePersistentConfig(resolvedConfig); err != nil {
		return Job{}, false, fmt.Errorf("validate persisted job snapshot: %w", err)
	}
	configJSON, err := canonicalObject(resolvedConfig)
	if err != nil {
		return Job{}, false, err
	}
	now := service.now().UTC().Format(time.RFC3339Nano)
	desired := Job{
		ID:                 "job-" + input.IdempotencyKey,
		IdempotencyKey:     input.IdempotencyKey,
		Protocol:           input.Protocol,
		JobType:            input.JobType,
		ProfileRevisionID:  input.ProfileRevisionID,
		State:              workflow.StateQueued,
		ResolvedConfigJSON: configJSON,
		CreatedAt:          now,
		UpdatedAt:          now,
	}

	var stored Job
	var created bool
	err = database.WithTx(ctx, service.repository.database, func(transaction database.Tx) error {
		result, err := transaction.ExecContext(ctx, `
			INSERT INTO jobs
				(id, idempotency_key, protocol, job_type, profile_revision_id, state,
				 resolved_config_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(idempotency_key) DO NOTHING`,
			desired.ID,
			desired.IdempotencyKey,
			desired.Protocol,
			desired.JobType,
			desired.ProfileRevisionID,
			desired.State,
			desired.ResolvedConfigJSON,
			desired.CreatedAt,
			desired.UpdatedAt,
		)
		if err != nil {
			return fmt.Errorf("insert job: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count inserted jobs: %w", err)
		}
		created = affected == 1
		if err := scanJob(transaction.QueryRowContext(ctx, `
			SELECT id, idempotency_key, protocol, job_type, profile_revision_id, state,
			       resolved_config_json, checkpoint_json, created_at, updated_at
			FROM jobs
			WHERE idempotency_key = ?`, desired.IdempotencyKey), &stored); err != nil {
			return fmt.Errorf("load idempotent job: %w", err)
		}
		if stored.ID != desired.ID ||
			stored.Protocol != desired.Protocol ||
			stored.JobType != desired.JobType ||
			stored.ProfileRevisionID != desired.ProfileRevisionID ||
			stored.ResolvedConfigJSON != desired.ResolvedConfigJSON {
			return fmt.Errorf("%w for key %s", ErrIdempotencyConflict, desired.IdempotencyKey)
		}
		return nil
	})
	if err != nil {
		return Job{}, false, err
	}
	return stored, created, nil
}

func (service *Service) GetJob(ctx context.Context, jobID string) (Job, error) {
	var job Job
	if err := scanJob(service.repository.database.QueryRowContext(ctx, `
		SELECT id, idempotency_key, protocol, job_type, profile_revision_id, state,
		       resolved_config_json, checkpoint_json, created_at, updated_at
		FROM jobs
		WHERE id = ?`, jobID), &job); err != nil {
		return Job{}, fmt.Errorf("get job %q: %w", jobID, err)
	}
	return job, nil
}

func (service *Service) ListNonterminalJobs(ctx context.Context) ([]Job, error) {
	rows, err := service.repository.database.QueryContext(ctx, `
		SELECT id, idempotency_key, protocol, job_type, profile_revision_id, state,
		       resolved_config_json, checkpoint_json, created_at, updated_at
		FROM jobs
		WHERE state NOT IN ('succeeded', 'failed', 'cancelled')
		ORDER BY created_at, id`)
	if err != nil {
		return nil, fmt.Errorf("list nonterminal jobs: %w", err)
	}
	defer rows.Close()
	var jobs []Job
	for rows.Next() {
		var job Job
		if err := scanJob(rows, &job); err != nil {
			return nil, fmt.Errorf("scan nonterminal job: %w", err)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate nonterminal jobs: %w", err)
	}
	return jobs, nil
}

func (service *Service) LatestAttempt(ctx context.Context, jobID string) (Attempt, error) {
	var attempt Attempt
	if err := scanAttempt(service.repository.database.QueryRowContext(ctx, `
		SELECT id, job_id, attempt_number, state, error_category, error_json,
		       created_at, started_at, finished_at
		FROM attempts
		WHERE job_id = ?
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID), &attempt); err != nil {
		return Attempt{}, fmt.Errorf("get latest attempt for job %q: %w", jobID, err)
	}
	return attempt, nil
}

func (service *Service) StartAttempt(ctx context.Context, jobID string) (Attempt, error) {
	if strings.TrimSpace(jobID) == "" {
		return Attempt{}, fmt.Errorf("job ID is required")
	}
	now := service.now().UTC().Format(time.RFC3339Nano)
	var attempt Attempt
	err := database.WithTx(ctx, service.repository.database, func(transaction database.Tx) error {
		var state string
		if err := transaction.QueryRowContext(ctx, "SELECT state FROM jobs WHERE id = ?", jobID).Scan(&state); err != nil {
			return fmt.Errorf("load attempt job: %w", err)
		}
		if workflow.State(state).Terminal() {
			return fmt.Errorf("cannot start attempt for terminal job %q", jobID)
		}
		var activeCount int
		if err := transaction.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM attempts
			WHERE job_id = ? AND state IN ('pending', 'running', 'paused')`,
			jobID,
		).Scan(&activeCount); err != nil {
			return fmt.Errorf("query active attempts: %w", err)
		}
		if activeCount != 0 {
			return fmt.Errorf("%w for job %q", ErrActiveAttempt, jobID)
		}
		var number int
		if err := transaction.QueryRowContext(ctx,
			"SELECT COALESCE(MAX(attempt_number), 0) + 1 FROM attempts WHERE job_id = ?",
			jobID,
		).Scan(&number); err != nil {
			return fmt.Errorf("derive attempt number: %w", err)
		}
		attempt = Attempt{
			ID:        fmt.Sprintf("%s:attempt:%d", jobID, number),
			JobID:     jobID,
			Number:    number,
			State:     AttemptStateRunning,
			CreatedAt: now,
			StartedAt: now,
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO attempts(id, job_id, attempt_number, state, created_at, started_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			attempt.ID,
			attempt.JobID,
			attempt.Number,
			attempt.State,
			attempt.CreatedAt,
			attempt.StartedAt,
		); err != nil {
			return fmt.Errorf("insert attempt: %w", err)
		}
		return nil
	})
	if err != nil {
		return Attempt{}, err
	}
	return attempt, nil
}

func (service *Service) FinishAttempt(
	ctx context.Context,
	attemptID string,
	expected AttemptState,
	target AttemptState,
	failure *workflow.TypedError,
) (Attempt, error) {
	if !expected.Valid() || !target.Valid() || !target.terminal() {
		return Attempt{}, fmt.Errorf("attempt finish requires valid states and a terminal target")
	}
	if expected.terminal() || expected == target {
		return Attempt{}, fmt.Errorf("%w: terminal attempt states are immutable", ErrAttemptStateConflict)
	}
	var category any
	var errorJSON any
	if failure != nil {
		if !failure.Category.Valid() || failure.Message == "" {
			return Attempt{}, fmt.Errorf("attempt failure must use a typed category and sanitized message")
		}
		encoded, err := json.Marshal(map[string]any{
			"message":    failure.Message,
			"field":      failure.Field,
			"checkpoint": failure.Checkpoint,
		})
		if err != nil {
			return Attempt{}, fmt.Errorf("encode attempt failure: %w", err)
		}
		category = failure.Category
		errorJSON = string(encoded)
	}
	now := service.now().UTC().Format(time.RFC3339Nano)
	result, err := service.repository.database.ExecContext(ctx, `
		UPDATE attempts
		SET state = ?, error_category = ?, error_json = ?, finished_at = ?
		WHERE id = ? AND state = ?`,
		target,
		category,
		errorJSON,
		now,
		attemptID,
		expected,
	)
	if err != nil {
		return Attempt{}, fmt.Errorf("finish attempt: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return Attempt{}, fmt.Errorf("count finished attempts: %w", err)
	}
	if affected != 1 {
		return Attempt{}, fmt.Errorf("%w for %q", ErrAttemptStateConflict, attemptID)
	}
	var attempt Attempt
	if err := scanAttempt(service.repository.database.QueryRowContext(ctx, `
		SELECT id, job_id, attempt_number, state, error_category, error_json,
		       created_at, started_at, finished_at
		FROM attempts
		WHERE id = ?`, attemptID), &attempt); err != nil {
		return Attempt{}, fmt.Errorf("load finished attempt: %w", err)
	}
	return attempt, nil
}

func (service *Service) Transition(ctx context.Context, input TransitionInput) (Job, Event, error) {
	return service.transition(ctx, input, nil)
}

func (service *Service) PauseWithCheckpoint(
	ctx context.Context,
	input TransitionInput,
	checkpoint map[string]any,
) (Job, Event, error) {
	if input.Target != workflow.StatePaused ||
		(input.Category != workflow.ErrorStaleRemoteConfig && input.Category != workflow.ErrorManualRequired) {
		return Job{}, Event{}, fmt.Errorf("checkpoint pause requires a resumable category and paused target")
	}
	if len(checkpoint) == 0 {
		return Job{}, Event{}, fmt.Errorf("checkpoint pause requires checkpoint data")
	}
	for _, field := range []string{"profileValues", "runValues"} {
		configured, exists := checkpoint[field]
		if !exists {
			continue
		}
		values, ok := configured.(map[string]any)
		if !ok {
			return Job{}, Event{}, fmt.Errorf("job checkpoint %s must be a configuration object", field)
		}
		if err := profiles.ValidatePersistentConfig(values); err != nil {
			return Job{}, Event{}, fmt.Errorf("validate job checkpoint %s: %w", field, err)
		}
	}
	checkpointJSON, err := canonicalObject(checkpoint)
	if err != nil {
		return Job{}, Event{}, err
	}
	return service.transition(ctx, input, &checkpointJSON)
}

func (service *Service) transition(
	ctx context.Context,
	input TransitionInput,
	checkpointJSON *string,
) (Job, Event, error) {
	if _, err := service.machine.Transition(input.Expected, input.Target); err != nil {
		return Job{}, Event{}, err
	}
	if input.JobID == "" || input.AttemptID == "" || strings.TrimSpace(input.Stage) == "" ||
		!input.Severity.valid() || input.Message == "" {
		return Job{}, Event{}, fmt.Errorf("transition event requires job, attempt, stage, severity, and message")
	}
	if input.Category != "" && !input.Category.Valid() {
		return Job{}, Event{}, fmt.Errorf("transition event has unsupported error category")
	}
	payloadJSON, err := canonicalObject(input.Payload)
	if err != nil {
		return Job{}, Event{}, err
	}
	now := service.now().UTC().Format(time.RFC3339Nano)
	var updated Job
	event := Event{
		JobID:       input.JobID,
		AttemptID:   input.AttemptID,
		Stage:       input.Stage,
		Timestamp:   now,
		Severity:    input.Severity,
		Category:    input.Category,
		Message:     input.Message,
		PayloadJSON: payloadJSON,
	}
	err = database.WithTx(ctx, service.repository.database, func(transaction database.Tx) error {
		var current string
		if err := transaction.QueryRowContext(ctx, "SELECT state FROM jobs WHERE id = ?", input.JobID).Scan(&current); err != nil {
			return fmt.Errorf("load transition job: %w", err)
		}
		if workflow.State(current) != input.Expected {
			return fmt.Errorf("%w: expected %s, found %s", ErrStateConflict, input.Expected, current)
		}
		var attemptCount int
		if err := transaction.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM attempts WHERE id = ? AND job_id = ?",
			input.AttemptID,
			input.JobID,
		).Scan(&attemptCount); err != nil {
			return fmt.Errorf("verify transition attempt: %w", err)
		}
		if attemptCount != 1 {
			return fmt.Errorf("attempt %q does not belong to job %q", input.AttemptID, input.JobID)
		}
		if err := transaction.QueryRowContext(ctx,
			"SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE attempt_id = ?",
			input.AttemptID,
		).Scan(&event.Sequence); err != nil {
			return fmt.Errorf("derive transition event sequence: %w", err)
		}
		var terminalAt any
		if input.Target.Terminal() {
			terminalAt = now
		}
		var result sql.Result
		var err error
		if checkpointJSON == nil {
			result, err = transaction.ExecContext(ctx, `
				UPDATE jobs
				SET state = ?, updated_at = ?, terminal_at = ?
				WHERE id = ? AND state = ?`,
				input.Target, now, terminalAt, input.JobID, input.Expected,
			)
		} else {
			result, err = transaction.ExecContext(ctx, `
				UPDATE jobs
				SET state = ?, checkpoint_json = ?, updated_at = ?, terminal_at = ?
				WHERE id = ? AND state = ?`,
				input.Target, *checkpointJSON, now, terminalAt, input.JobID, input.Expected,
			)
		}
		if err != nil {
			return fmt.Errorf("compare-and-swap job transition: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count transitioned jobs: %w", err)
		}
		if affected != 1 {
			return fmt.Errorf("%w for job %q", ErrStateConflict, input.JobID)
		}
		var category any
		if input.Category != "" {
			category = input.Category
		}
		inserted, err := transaction.ExecContext(ctx, `
			INSERT INTO events
				(job_id, attempt_id, sequence, stage, timestamp, severity, category, message, payload_json)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			event.JobID,
			event.AttemptID,
			event.Sequence,
			event.Stage,
			event.Timestamp,
			event.Severity,
			category,
			event.Message,
			event.PayloadJSON,
		)
		if err != nil {
			return fmt.Errorf("insert transition event: %w", err)
		}
		event.ID, err = inserted.LastInsertId()
		if err != nil {
			return fmt.Errorf("read transition event ID: %w", err)
		}
		if err := scanJob(transaction.QueryRowContext(ctx, `
			SELECT id, idempotency_key, protocol, job_type, profile_revision_id, state,
			       resolved_config_json, checkpoint_json, created_at, updated_at
			FROM jobs
			WHERE id = ?`, input.JobID), &updated); err != nil {
			return fmt.Errorf("load transitioned job: %w", err)
		}
		return nil
	})
	if err != nil {
		return Job{}, Event{}, err
	}
	return updated, event, nil
}

func (service *Service) RecordEvent(ctx context.Context, input RecordEventInput) (Event, error) {
	if input.JobID == "" || input.AttemptID == "" || strings.TrimSpace(input.Stage) == "" ||
		input.Timestamp.IsZero() || !input.Severity.valid() || input.Message == "" {
		return Event{}, fmt.Errorf("recorded event requires job, attempt, stage, timestamp, severity, and message")
	}
	if input.Category != "" && !input.Category.Valid() {
		return Event{}, fmt.Errorf("recorded event has unsupported error category")
	}
	payloadJSON, err := canonicalObject(input.Payload)
	if err != nil {
		return Event{}, err
	}
	event := Event{
		JobID:       input.JobID,
		AttemptID:   input.AttemptID,
		Stage:       input.Stage,
		Timestamp:   input.Timestamp.UTC().Format(time.RFC3339Nano),
		Severity:    input.Severity,
		Category:    input.Category,
		Message:     input.Message,
		PayloadJSON: payloadJSON,
	}
	err = database.WithTx(ctx, service.repository.database, func(transaction database.Tx) error {
		var attemptCount int
		if err := transaction.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM attempts
			WHERE id = ? AND job_id = ?`,
			input.AttemptID,
			input.JobID,
		).Scan(&attemptCount); err != nil {
			return fmt.Errorf("verify recorded event attempt: %w", err)
		}
		if attemptCount != 1 {
			return fmt.Errorf("attempt %q does not belong to job %q", input.AttemptID, input.JobID)
		}
		if err := transaction.QueryRowContext(ctx, `
			SELECT COALESCE(MAX(sequence), 0) + 1
			FROM events
			WHERE attempt_id = ?`, input.AttemptID).Scan(&event.Sequence); err != nil {
			return fmt.Errorf("derive recorded event sequence: %w", err)
		}
		var category any
		if input.Category != "" {
			category = input.Category
		}
		inserted, err := transaction.ExecContext(ctx, `
			INSERT INTO events
				(job_id, attempt_id, sequence, stage, timestamp, severity, category, message, payload_json)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			event.JobID,
			event.AttemptID,
			event.Sequence,
			event.Stage,
			event.Timestamp,
			event.Severity,
			category,
			event.Message,
			event.PayloadJSON,
		)
		if err != nil {
			return fmt.Errorf("insert recorded event: %w", err)
		}
		event.ID, err = inserted.LastInsertId()
		if err != nil {
			return fmt.Errorf("read recorded event ID: %w", err)
		}
		return nil
	})
	if err != nil {
		return Event{}, err
	}
	return event, nil
}
