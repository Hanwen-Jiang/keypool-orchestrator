package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

type RandomSource interface {
	Int63n(int64) int64
}

type RunnerOptions struct {
	Now          func() time.Time
	Random       RandomSource
	Triggerer    Triggerer
	Inventory    InventoryProvider
	PollInterval time.Duration
}

type InventoryProvider interface {
	UsableInventory(context.Context, Schedule) (int, error)
}

type Runner struct {
	database     *sql.DB
	now          func() time.Time
	random       RandomSource
	randomMutex  sync.Mutex
	triggerer    Triggerer
	inventory    InventoryProvider
	pollInterval time.Duration
}

type defaultRandom struct{}

func (defaultRandom) Int63n(limit int64) int64 {
	return rand.Int63n(limit)
}

func NewRunner(databaseHandle *sql.DB, options RunnerOptions) *Runner {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	random := options.Random
	if random == nil {
		random = defaultRandom{}
	}
	pollInterval := options.PollInterval
	if pollInterval <= 0 {
		pollInterval = 30 * time.Second
	}
	return &Runner{
		database:     databaseHandle,
		now:          now,
		random:       random,
		triggerer:    options.Triggerer,
		inventory:    options.Inventory,
		pollInterval: pollInterval,
	}
}

func (runner *Runner) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		if _, err := runner.RunCycle(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		timer := time.NewTimer(runner.pollInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil
		case <-timer.C:
		}
	}
}

func (runner *Runner) RunCycle(ctx context.Context) ([]Decision, error) {
	schedules, err := runner.listRunnable(ctx)
	if err != nil {
		return nil, err
	}
	decisions := make([]Decision, 0, len(schedules))
	for _, schedule := range schedules {
		if err := ctx.Err(); err != nil {
			return decisions, err
		}
		activeRuns, err := runner.activeRuns(ctx, schedule)
		if err != nil {
			return decisions, err
		}
		observation := Observation{ActiveRuns: activeRuns}
		requiresInventory, err := scheduleRequiresInventory(schedule)
		if err != nil {
			return decisions, fmt.Errorf("inspect schedule %q inventory policy: %w", schedule.ID, err)
		}
		if requiresInventory {
			if runner.inventory == nil {
				return decisions, fmt.Errorf("inventory provider is required for schedule %q", schedule.ID)
			}
			usable, err := runner.inventory.UsableInventory(ctx, schedule)
			if err != nil {
				return decisions, fmt.Errorf("read inventory for schedule %q: %w", schedule.ID, err)
			}
			observation.UsableInventory = &usable
		}
		decision, err := runner.Evaluate(ctx, schedule.ID, observation)
		if err != nil {
			return decisions, fmt.Errorf("evaluate schedule %q: %w", schedule.ID, err)
		}
		decisions = append(decisions, decision)
	}
	return decisions, nil
}

func scheduleRequiresInventory(schedule Schedule) (bool, error) {
	if schedule.Policy == PolicyPoolDemand {
		return true, nil
	}
	if schedule.Policy != PolicyRandomWindow {
		return false, nil
	}
	var config RandomWindowConfig
	if err := json.Unmarshal([]byte(schedule.ConfigJSON), &config); err != nil {
		return false, fmt.Errorf("decode random-window config: %w", err)
	}
	if err := validateRandomWindowConfig(config); err != nil {
		return false, err
	}
	return config.StockTarget != nil, nil
}

func (runner *Runner) listRunnable(ctx context.Context) ([]Schedule, error) {
	rows, err := runner.database.QueryContext(ctx, `
		SELECT id
		FROM schedules
		WHERE enabled = 1 AND policy IN ('random-window', 'pool-demand')
		ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list runnable schedules: %w", err)
	}
	defer rows.Close()
	var scheduleIDs []string
	for rows.Next() {
		var scheduleID string
		if err := rows.Scan(&scheduleID); err != nil {
			return nil, fmt.Errorf("scan runnable schedule ID: %w", err)
		}
		scheduleIDs = append(scheduleIDs, scheduleID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runnable schedules: %w", err)
	}
	schedules := make([]Schedule, 0, len(scheduleIDs))
	for _, scheduleID := range scheduleIDs {
		schedule, err := runner.Get(ctx, scheduleID)
		if err != nil {
			return nil, err
		}
		schedules = append(schedules, schedule)
	}
	return schedules, nil
}

func (runner *Runner) activeRuns(ctx context.Context, schedule Schedule) (int, error) {
	var count int
	if err := runner.database.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM jobs
		WHERE profile_revision_id = ?
		  AND protocol = ?
		  AND job_type = ?
		  AND json_extract(resolved_config_json, '$.targetId') = ?
		  AND state NOT IN ('succeeded', 'failed', 'cancelled')`,
		schedule.ProfileRevisionID,
		schedule.Protocol,
		schedule.JobType,
		schedule.TargetID,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active schedule runs: %w", err)
	}
	return count, nil
}

func (runner *Runner) Install(ctx context.Context, definition ScheduleDefinition) (Schedule, error) {
	installed, err := runner.InstallAll(ctx, []ScheduleDefinition{definition})
	if err != nil {
		return Schedule{}, err
	}
	return installed[0], nil
}

type preparedScheduleDefinition struct {
	definition ScheduleDefinition
	configJSON string
}

func (runner *Runner) InstallAll(
	ctx context.Context,
	definitions []ScheduleDefinition,
) ([]Schedule, error) {
	prepared, err := prepareScheduleDefinitions(definitions)
	if err != nil {
		return nil, err
	}
	if len(prepared) == 0 {
		return []Schedule{}, nil
	}
	var installed []Schedule
	err = database.WithTx(ctx, runner.database, func(transaction database.Tx) error {
		var err error
		installed, err = runner.installPrepared(ctx, transaction, prepared)
		return err
	})
	if err != nil {
		return nil, err
	}
	return installed, nil
}

func (runner *Runner) InstallAllTx(
	ctx context.Context,
	transaction database.Tx,
	definitions []ScheduleDefinition,
) ([]Schedule, error) {
	prepared, err := prepareScheduleDefinitions(definitions)
	if err != nil {
		return nil, err
	}
	if len(prepared) == 0 {
		return []Schedule{}, nil
	}
	return runner.installPrepared(ctx, transaction, prepared)
}

func prepareScheduleDefinitions(
	definitions []ScheduleDefinition,
) ([]preparedScheduleDefinition, error) {
	prepared := make([]preparedScheduleDefinition, 0, len(definitions))
	for _, definition := range definitions {
		configJSON, err := prepareScheduleDefinition(definition)
		if err != nil {
			return nil, err
		}
		prepared = append(prepared, preparedScheduleDefinition{
			definition: definition,
			configJSON: configJSON,
		})
	}
	return prepared, nil
}

func (runner *Runner) installPrepared(
	ctx context.Context,
	transaction database.Tx,
	prepared []preparedScheduleDefinition,
) ([]Schedule, error) {
	now := runner.now().UTC().Format(time.RFC3339Nano)
	installed := make([]Schedule, 0, len(prepared))
	for _, item := range prepared {
		definition := item.definition
		if _, err := transaction.ExecContext(ctx, `
				INSERT INTO schedules
					(id, profile_revision_id, target_id, protocol, job_type, policy,
					 config_json, state_json, enabled, decision_sequence, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, '{}', 1, 0, ?, ?)
				ON CONFLICT(id) DO NOTHING`,
			definition.ID,
			definition.ProfileRevisionID,
			definition.TargetID,
			definition.Protocol,
			definition.JobType,
			definition.Policy,
			item.configJSON,
			now,
			now,
		); err != nil {
			return nil, fmt.Errorf("install schedule: %w", err)
		}
		stored, err := getSchedule(ctx, transaction, definition.ID)
		if err != nil {
			return nil, err
		}
		if stored.ProfileRevisionID != definition.ProfileRevisionID ||
			stored.TargetID != definition.TargetID ||
			stored.Protocol != definition.Protocol ||
			stored.JobType != definition.JobType ||
			stored.Policy != definition.Policy ||
			stored.ConfigJSON != item.configJSON {
			return nil, fmt.Errorf(
				"schedule %q installation conflicts with persisted content",
				definition.ID,
			)
		}
		installed = append(installed, stored)
	}
	return installed, nil
}

func prepareScheduleDefinition(definition ScheduleDefinition) (string, error) {
	if err := validateDefinition(definition); err != nil {
		return "", err
	}
	switch definition.Policy {
	case PolicyRandomWindow:
		config, ok := definition.Config.(RandomWindowConfig)
		if !ok {
			return "", fmt.Errorf("random-window schedule requires RandomWindowConfig")
		}
		if err := validateRandomWindowConfig(config); err != nil {
			return "", err
		}
	case PolicyPoolDemand:
		config, ok := definition.Config.(PoolDemandConfig)
		if !ok {
			return "", fmt.Errorf("pool-demand schedule requires PoolDemandConfig")
		}
		githubStock := definition.Protocol == "gh-session" &&
			definition.JobType == "github.session.produce"
		if !githubStock && blank(config.InventoryTargetID) {
			return "", fmt.Errorf("pool-demand inventory target is required")
		}
		if err := validatePoolDemandConfig(config); err != nil {
			return "", err
		}
	}
	configJSON, err := encodeObject(definition.Config)
	if err != nil {
		return "", err
	}
	return configJSON, nil
}

func (runner *Runner) Get(ctx context.Context, scheduleID string) (Schedule, error) {
	return getSchedule(ctx, runner.database, scheduleID)
}

type scheduleQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func getSchedule(ctx context.Context, queryer scheduleQueryer, scheduleID string) (Schedule, error) {
	var schedule Schedule
	var policy string
	var enabled int
	var nextRunAt, lastRunAt sql.NullString
	if err := queryer.QueryRowContext(ctx, `
		SELECT id, profile_revision_id, target_id, protocol, job_type, policy,
		       config_json, state_json, enabled, next_run_at, last_run_at,
		       decision_sequence, created_at, updated_at
		FROM schedules
		WHERE id = ?`, scheduleID).Scan(
		&schedule.ID,
		&schedule.ProfileRevisionID,
		&schedule.TargetID,
		&schedule.Protocol,
		&schedule.JobType,
		&policy,
		&schedule.ConfigJSON,
		&schedule.StateJSON,
		&enabled,
		&nextRunAt,
		&lastRunAt,
		&schedule.DecisionSequence,
		&schedule.CreatedAt,
		&schedule.UpdatedAt,
	); err != nil {
		return Schedule{}, fmt.Errorf("get schedule %q: %w", scheduleID, err)
	}
	schedule.Policy = Policy(policy)
	schedule.Enabled = enabled == 1
	schedule.NextRunAt = nextRunAt.String
	schedule.LastRunAt = lastRunAt.String
	return schedule, nil
}

func (runner *Runner) Evaluate(
	ctx context.Context,
	scheduleID string,
	observation Observation,
) (Decision, error) {
	schedule, err := runner.Get(ctx, scheduleID)
	if err != nil {
		return Decision{}, err
	}
	if !schedule.Enabled {
		decision := Decision{Kind: DecisionDisabled, ScheduleID: schedule.ID}
		return decision, runner.persistDecision(ctx, schedule, decision, schedule.NextRunAt, schedule.LastRunAt)
	}
	switch schedule.Policy {
	case PolicyRandomWindow:
		return runner.evaluateRandomWindow(ctx, schedule, observation)
	case PolicyPoolDemand:
		return runner.evaluatePoolDemand(ctx, schedule, observation)
	default:
		return Decision{}, fmt.Errorf("schedule policy %q is not implemented", schedule.Policy)
	}
}

func (runner *Runner) evaluateRandomWindow(
	ctx context.Context,
	schedule Schedule,
	observation Observation,
) (Decision, error) {
	var config RandomWindowConfig
	if err := json.Unmarshal([]byte(schedule.ConfigJSON), &config); err != nil {
		return Decision{}, fmt.Errorf("decode random-window config: %w", err)
	}
	if err := validateRandomWindowConfig(config); err != nil {
		return Decision{}, err
	}
	now := runner.now().UTC()
	if schedule.NextRunAt == "" {
		next := runner.nextRandomRun(now, config)
		decision := Decision{Kind: DecisionScheduled, ScheduleID: schedule.ID, NextRunAt: next}
		return decision, runner.persistDecision(ctx, schedule, decision, next.Format(time.RFC3339Nano), schedule.LastRunAt)
	}
	scheduledFor, err := time.Parse(time.RFC3339Nano, schedule.NextRunAt)
	if err != nil {
		return Decision{}, fmt.Errorf("parse schedule next run: %w", err)
	}
	if now.Before(scheduledFor) {
		decision := Decision{Kind: DecisionWaiting, ScheduleID: schedule.ID, NextRunAt: scheduledFor}
		return decision, runner.persistDecision(ctx, schedule, decision, schedule.NextRunAt, schedule.LastRunAt)
	}
	if quiet, next := inQuietHours(now, config.QuietHours); quiet {
		decision := Decision{
			Kind:         DecisionDeferredQuietHours,
			ScheduleID:   schedule.ID,
			ScheduledFor: scheduledFor,
			NextRunAt:    next,
		}
		return decision, runner.persistDecision(
			ctx,
			schedule,
			decision,
			next.Format(time.RFC3339Nano),
			schedule.LastRunAt,
		)
	}
	effectiveTarget, need := 0, 0
	if config.StockTarget != nil {
		if observation.UsableInventory == nil || *observation.UsableInventory < 0 {
			return Decision{}, fmt.Errorf(
				"random-window stock evaluation requires non-negative usable inventory",
			)
		}
		effectiveTarget = *config.StockTarget
		need = max(0, effectiveTarget-*observation.UsableInventory)
		if need == 0 {
			next := runner.nextRandomRun(scheduledFor, config)
			decision := Decision{
				Kind:            DecisionIdleInventory,
				ScheduleID:      schedule.ID,
				ScheduledFor:    scheduledFor,
				NextRunAt:       next,
				EffectiveTarget: effectiveTarget,
				Need:            need,
			}
			return decision, runner.persistDecision(
				ctx,
				schedule,
				decision,
				next.Format(time.RFC3339Nano),
				schedule.LastRunAt,
			)
		}
	}
	if observation.ActiveRuns < 0 {
		return Decision{}, fmt.Errorf("active run count cannot be negative")
	}
	if observation.ActiveRuns >= config.Concurrency {
		decision := Decision{
			Kind:            DecisionDeferredConcurrency,
			ScheduleID:      schedule.ID,
			ScheduledFor:    scheduledFor,
			NextRunAt:       scheduledFor,
			EffectiveTarget: effectiveTarget,
			Need:            need,
		}
		return decision, runner.persistDecision(
			ctx,
			schedule,
			decision,
			schedule.NextRunAt,
			schedule.LastRunAt,
		)
	}
	if runner.triggerer == nil {
		return Decision{}, fmt.Errorf("schedule triggerer is required for a due run")
	}
	triggerKey := "schedule:" + schedule.ID + ":" + scheduledFor.UTC().Format(time.RFC3339)
	triggered, err := runner.triggerer.Trigger(ctx, TriggerRequest{
		ProfileRevisionID: schedule.ProfileRevisionID,
		TargetID:          schedule.TargetID,
		Protocol:          schedule.Protocol,
		JobType:           schedule.JobType,
		TriggerKey:        triggerKey,
		Source:            "random-window",
	})
	if err != nil {
		return Decision{}, err
	}
	next := runner.nextRandomRun(scheduledFor, config)
	for !next.After(now) {
		next = runner.nextRandomRun(next, config)
	}
	decision := Decision{
		Kind:            DecisionTriggered,
		ScheduleID:      schedule.ID,
		ScheduledFor:    scheduledFor,
		NextRunAt:       next,
		TriggerCount:    1,
		TriggerKey:      triggerKey,
		TriggeredJobs:   []string{triggered.JobID},
		EffectiveTarget: effectiveTarget,
		Need:            need,
	}
	err = runner.persistDecision(
		ctx,
		schedule,
		decision,
		next.Format(time.RFC3339Nano),
		now.Format(time.RFC3339Nano),
	)
	return decision, err
}

func (runner *Runner) persistDecision(
	ctx context.Context,
	schedule Schedule,
	decision Decision,
	nextRunAt string,
	lastRunAt string,
) error {
	return runner.persistDecisionState(
		ctx,
		schedule,
		decision,
		nextRunAt,
		lastRunAt,
		schedule.StateJSON,
	)
}

func (runner *Runner) persistDecisionState(
	ctx context.Context,
	schedule Schedule,
	decision Decision,
	nextRunAt string,
	lastRunAt string,
	stateJSON string,
) error {
	payload := map[string]any{
		"kind":             decision.Kind,
		"triggerCount":     decision.TriggerCount,
		"depletionPerHour": decision.DepletionPerHour,
		"effectiveTarget":  decision.EffectiveTarget,
		"need":             decision.Need,
	}
	if !decision.ScheduledFor.IsZero() {
		payload["scheduledFor"] = decision.ScheduledFor.UTC().Format(time.RFC3339Nano)
	}
	if !decision.NextRunAt.IsZero() {
		payload["nextRunAt"] = decision.NextRunAt.UTC().Format(time.RFC3339Nano)
	}
	if decision.TriggerKey != "" {
		payload["triggerKey"] = decision.TriggerKey
	}
	if len(decision.TriggeredJobs) > 0 {
		payload["jobIds"] = append([]string(nil), decision.TriggeredJobs...)
	}
	payloadJSON, err := encodeObject(payload)
	if err != nil {
		return err
	}
	now := runner.now().UTC().Format(time.RFC3339Nano)
	nextSequence := schedule.DecisionSequence + 1
	return database.WithTx(ctx, runner.database, func(transaction database.Tx) error {
		result, err := transaction.ExecContext(ctx, `
			UPDATE schedules
			SET state_json = ?, next_run_at = ?, last_run_at = ?,
			    decision_sequence = ?, updated_at = ?
			WHERE id = ? AND decision_sequence = ?`,
			stateJSON,
			nullableText(nextRunAt),
			nullableText(lastRunAt),
			nextSequence,
			now,
			schedule.ID,
			schedule.DecisionSequence,
		)
		if err != nil {
			return fmt.Errorf("persist schedule decision: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count persisted schedule decision: %w", err)
		}
		if affected != 1 {
			return ErrScheduleConflict
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO schedule_events(schedule_id, sequence, decision, timestamp, payload_json)
			VALUES (?, ?, ?, ?, ?)`,
			schedule.ID,
			nextSequence,
			decision.Kind,
			now,
			payloadJSON,
		); err != nil {
			return fmt.Errorf("record schedule decision event: %w", err)
		}
		return nil
	})
}

func encodeObject(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode scheduler object: %w", err)
	}
	var object map[string]any
	if err := json.Unmarshal(encoded, &object); err != nil || object == nil {
		return "", fmt.Errorf("scheduler config must encode as an object")
	}
	canonical, err := json.Marshal(object)
	if err != nil {
		return "", fmt.Errorf("encode canonical scheduler object: %w", err)
	}
	return string(canonical), nil
}

func nullableText(value string) any {
	if value == "" {
		return nil
	}
	return value
}
