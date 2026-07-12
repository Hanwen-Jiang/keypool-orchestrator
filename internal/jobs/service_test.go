package jobs

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var jobsTestTime = time.Date(2026, 7, 11, 15, 0, 0, 0, time.UTC)

func TestCreateJobIsIdempotentAndTransitionsPersistOneAtomicEvent(t *testing.T) {
	service, databaseHandle, _ := openJobsTestService(t)
	ctx := context.Background()
	input := CreateJobInput{
		IdempotencyKey:    strings.Repeat("a", 64),
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig:    map[string]any{"protocol": "mail-register"},
	}

	job, err := service.CreateJob(ctx, input)
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	duplicate, err := service.CreateJob(ctx, input)
	if err != nil {
		t.Fatalf("repeat create job: %v", err)
	}
	if duplicate != job || job.State != workflow.StateQueued {
		t.Fatalf("idempotent jobs first=%#v duplicate=%#v", job, duplicate)
	}
	conflict := input
	conflict.Protocol = "gh-session"
	if _, err := service.CreateJob(ctx, conflict); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("idempotency collision error=%v", err)
	}

	attempt, err := service.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start attempt: %v", err)
	}
	if attempt.Number != 1 || attempt.State != AttemptStateRunning {
		t.Fatalf("attempt=%#v", attempt)
	}
	if _, _, err := service.Transition(ctx, TransitionInput{
		JobID:     job.ID,
		AttemptID: attempt.ID,
		Expected:  workflow.StateQueued,
		Target:    workflow.StateSucceeded,
		Stage:     "invalid.success",
		Severity:  EventSeverityInfo,
		Message:   "invalid shortcut",
		Payload:   map[string]any{},
	}); !errors.Is(err, workflow.ErrInvalidTransition) {
		t.Fatalf("invalid transition error=%v", err)
	}

	if _, _, err := service.Transition(ctx, TransitionInput{
		JobID:     job.ID,
		AttemptID: "missing-attempt",
		Expected:  workflow.StateQueued,
		Target:    workflow.StatePreflight,
		Stage:     "preflight",
		Severity:  EventSeverityInfo,
		Message:   "must roll back",
		Payload:   map[string]any{},
	}); err == nil {
		t.Fatal("transition with missing attempt was accepted")
	}
	assertJobStateAndEventCount(t, databaseHandle, job.ID, workflow.StateQueued, 0)

	updated, event, err := service.Transition(ctx, TransitionInput{
		JobID:     job.ID,
		AttemptID: attempt.ID,
		Expected:  workflow.StateQueued,
		Target:    workflow.StatePreflight,
		Stage:     "preflight",
		Severity:  EventSeverityInfo,
		Message:   "preflight started",
		Payload:   map[string]any{"fixture": true},
	})
	if err != nil {
		t.Fatalf("transition to preflight: %v", err)
	}
	if updated.State != workflow.StatePreflight || event.Sequence != 1 || event.AttemptID != attempt.ID {
		t.Fatalf("transition result job=%#v event=%#v", updated, event)
	}
	if _, _, err := service.Transition(ctx, TransitionInput{
		JobID:     job.ID,
		AttemptID: attempt.ID,
		Expected:  workflow.StateQueued,
		Target:    workflow.StatePreflight,
		Stage:     "stale",
		Severity:  EventSeverityInfo,
		Message:   "stale compare and swap",
		Payload:   map[string]any{},
	}); !errors.Is(err, ErrStateConflict) {
		t.Fatalf("stale transition error=%v", err)
	}
	assertJobStateAndEventCount(t, databaseHandle, job.ID, workflow.StatePreflight, 1)

	_, secondEvent, err := service.Transition(ctx, TransitionInput{
		JobID:     job.ID,
		AttemptID: attempt.ID,
		Expected:  workflow.StatePreflight,
		Target:    workflow.StateRunning,
		Stage:     "running",
		Severity:  EventSeverityInfo,
		Message:   "worker running",
		Payload:   map[string]any{},
	})
	if err != nil {
		t.Fatalf("transition to running: %v", err)
	}
	if secondEvent.Sequence != 2 {
		t.Fatalf("second event sequence=%d want 2", secondEvent.Sequence)
	}
}

func TestAttemptsIncrementAndFinishWithCompareAndSwap(t *testing.T) {
	service, _, _ := openJobsTestService(t)
	ctx := context.Background()
	job, err := service.CreateJob(ctx, CreateJobInput{
		IdempotencyKey:    strings.Repeat("b", 64),
		Protocol:          "gh-session",
		JobType:           "produce-session",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig:    map[string]any{},
	})
	if err != nil {
		t.Fatalf("create attempt fixture job: %v", err)
	}
	first, err := service.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start first attempt: %v", err)
	}
	if _, err := service.StartAttempt(ctx, job.ID); !errors.Is(err, ErrActiveAttempt) {
		t.Fatalf("second active attempt error=%v", err)
	}
	finished, err := service.FinishAttempt(ctx, first.ID, AttemptStateRunning, AttemptStateInterrupted, nil)
	if err != nil {
		t.Fatalf("interrupt first attempt: %v", err)
	}
	if finished.State != AttemptStateInterrupted || finished.FinishedAt == "" {
		t.Fatalf("finished attempt=%#v", finished)
	}
	if _, err := service.FinishAttempt(
		ctx, first.ID, AttemptStateRunning, AttemptStateFailed,
		&workflow.TypedError{Category: workflow.ErrorFatal, Message: "stale attempt finish"},
	); !errors.Is(err, ErrAttemptStateConflict) {
		t.Fatalf("stale attempt finish error=%v", err)
	}
	if _, err := service.FinishAttempt(ctx, first.ID, AttemptStateInterrupted, AttemptStateFailed, nil); !errors.Is(err, ErrAttemptStateConflict) {
		t.Fatalf("terminal attempt rewrite error=%v", err)
	}
	second, err := service.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start second attempt: %v", err)
	}
	if second.Number != 2 || second.ID == first.ID {
		t.Fatalf("second attempt=%#v first=%#v", second, first)
	}
}

func TestConcurrentTransitionsHaveOneWinnerAndStableConflicts(t *testing.T) {
	service, databaseHandle, _ := openJobsTestService(t)
	ctx := context.Background()
	job, err := service.CreateJob(ctx, CreateJobInput{
		IdempotencyKey:    strings.Repeat("c", 64),
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig:    map[string]any{},
	})
	if err != nil {
		t.Fatalf("create concurrent transition job: %v", err)
	}
	attempt, err := service.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start concurrent transition attempt: %v", err)
	}

	const contenders = 20
	start := make(chan struct{})
	errorsChannel := make(chan error, contenders)
	var waitGroup sync.WaitGroup
	for index := 0; index < contenders; index++ {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			<-start
			_, _, err := service.Transition(ctx, TransitionInput{
				JobID:     job.ID,
				AttemptID: attempt.ID,
				Expected:  workflow.StateQueued,
				Target:    workflow.StatePreflight,
				Stage:     fmt.Sprintf("preflight.%d", index),
				Severity:  EventSeverityInfo,
				Message:   "concurrent preflight",
				Payload:   map[string]any{"contender": index},
			})
			errorsChannel <- err
		}(index)
	}
	close(start)
	waitGroup.Wait()
	close(errorsChannel)

	winners := 0
	conflicts := 0
	for err := range errorsChannel {
		switch {
		case err == nil:
			winners++
		case errors.Is(err, ErrStateConflict):
			conflicts++
		default:
			t.Fatalf("unexpected concurrent transition error: %v", err)
		}
	}
	if winners != 1 || conflicts != contenders-1 {
		t.Fatalf("transition winners=%d conflicts=%d", winners, conflicts)
	}
	assertJobStateAndEventCount(t, databaseHandle, job.ID, workflow.StatePreflight, 1)
}

func TestCreateJobRejectsPlaintextSecretsBeforePersistence(t *testing.T) {
	service, databaseHandle, _ := openJobsTestService(t)
	plainValue := strings.Repeat("z", 24)
	config := map[string]any{"protocol": "mail-register"}
	config["apiToken"] = plainValue
	_, err := service.CreateJob(context.Background(), CreateJobInput{
		IdempotencyKey:    strings.Repeat("d", 64),
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig:    config,
	})
	if err == nil {
		t.Fatal("job snapshot with plaintext secret was accepted")
	}
	if strings.Contains(err.Error(), plainValue) {
		t.Fatalf("plaintext value leaked in job validation error: %v", err)
	}
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM jobs WHERE idempotency_key = ?", strings.Repeat("d", 64)).Scan(&count); err != nil {
		t.Fatalf("query rejected job: %v", err)
	}
	if count != 0 {
		t.Fatalf("rejected job rows=%d want 0", count)
	}
}

func TestConcurrentAttemptStartsHaveOneWinner(t *testing.T) {
	service, _, _ := openJobsTestService(t)
	ctx := context.Background()
	job, err := service.CreateJob(ctx, CreateJobInput{
		IdempotencyKey:    strings.Repeat("e", 64),
		Protocol:          "gh-session",
		JobType:           "produce-session",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig:    map[string]any{},
	})
	if err != nil {
		t.Fatalf("create concurrent attempt job: %v", err)
	}

	const contenders = 20
	start := make(chan struct{})
	errorsChannel := make(chan error, contenders)
	var waitGroup sync.WaitGroup
	for range contenders {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			<-start
			_, err := service.StartAttempt(ctx, job.ID)
			errorsChannel <- err
		}()
	}
	close(start)
	waitGroup.Wait()
	close(errorsChannel)

	winners := 0
	conflicts := 0
	for err := range errorsChannel {
		switch {
		case err == nil:
			winners++
		case errors.Is(err, ErrActiveAttempt):
			conflicts++
		default:
			t.Fatalf("unexpected concurrent attempt error: %v", err)
		}
	}
	if winners != 1 || conflicts != contenders-1 {
		t.Fatalf("attempt winners=%d conflicts=%d", winners, conflicts)
	}
}

func TestPauseWithCheckpointPersistsStateEventAndCheckpointAtomically(t *testing.T) {
	service, databaseHandle, _ := openJobsTestService(t)
	ctx := context.Background()
	job, err := service.CreateJob(ctx, CreateJobInput{
		IdempotencyKey:    strings.Repeat("6", 64),
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig: map[string]any{
			"targetId": "site-fixture",
			"config": map[string]any{
				"protocol": "mail-register",
				"sinks": map[string]any{
					"panel": map[string]any{"destination_group": "group-old"},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("create checkpoint job: %v", err)
	}
	attempt, err := service.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start checkpoint attempt: %v", err)
	}
	job, _, err = service.Transition(ctx, TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StateQueued, Target: workflow.StatePreflight,
		Stage: "run.preflight", Severity: EventSeverityInfo,
		Message: "preflight started", Payload: map[string]any{},
	})
	if err != nil {
		t.Fatalf("enter checkpoint preflight: %v", err)
	}
	payload := map[string]any{
		"category": "stale_remote_config",
		"nodeId":   "sinks.panel.destination_group",
	}
	envelope, err := NewCheckpointEnvelope(CheckpointKindWizardStaleOption, payload)
	if err != nil {
		t.Fatalf("create stale checkpoint envelope: %v", err)
	}

	paused, event, err := service.PauseWithCheckpoint(ctx, TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: job.State, Target: workflow.StatePaused,
		Stage: "preflight.stale_option", Severity: EventSeverityWarn,
		Category: workflow.ErrorStaleRemoteConfig,
		Message:  "remote option requires repair",
		Payload:  map[string]any{"nodeId": "sinks.panel.destination_group"},
	}, envelope.Document())
	if err != nil {
		t.Fatalf("pause with checkpoint: %v", err)
	}
	if paused.State != workflow.StatePaused || event.Category != workflow.ErrorStaleRemoteConfig {
		t.Fatalf("paused job=%#v event=%#v", paused, event)
	}
	wantCheckpoint := `{"kind":"wizard.stale-option","payload":{"category":"stale_remote_config","nodeId":"sinks.panel.destination_group"},"version":"v1"}`
	if paused.CheckpointJSON != wantCheckpoint {
		t.Fatalf("paused checkpoint=%s want %s", paused.CheckpointJSON, wantCheckpoint)
	}
	reloaded, err := service.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("reload checkpoint job: %v", err)
	}
	if reloaded.CheckpointJSON != wantCheckpoint {
		t.Fatalf("reloaded checkpoint=%s", reloaded.CheckpointJSON)
	}
	var state, storedCheckpoint string
	if err := databaseHandle.QueryRowContext(ctx, `
		SELECT state, checkpoint_json FROM jobs WHERE id = ?`, job.ID,
	).Scan(&state, &storedCheckpoint); err != nil {
		t.Fatalf("query persisted checkpoint: %v", err)
	}
	if state != string(workflow.StatePaused) || storedCheckpoint != wantCheckpoint {
		t.Fatalf("stored state=%q checkpoint=%s", state, storedCheckpoint)
	}
}

func TestPauseAttemptWithCheckpointRollsBackEveryMutationOnTransitionFailure(t *testing.T) {
	service, databaseHandle, _ := openJobsTestService(t)
	ctx := context.Background()
	job, err := service.CreateJob(ctx, CreateJobInput{
		IdempotencyKey:    strings.Repeat("e", 64),
		Protocol:          "gh-session",
		JobType:           "github.session.produce",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig:    map[string]any{"protocol": "gh-session"},
	})
	if err != nil {
		t.Fatalf("create atomic manual-pause job: %v", err)
	}
	attempt, err := service.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start atomic manual-pause attempt: %v", err)
	}
	for _, target := range []workflow.State{workflow.StatePreflight, workflow.StateRunning} {
		job, _, err = service.Transition(ctx, TransitionInput{
			JobID: job.ID, AttemptID: attempt.ID,
			Expected: job.State, Target: target,
			Stage: "fixture." + string(target), Severity: EventSeverityInfo,
			Message: "fixture transition", Payload: map[string]any{},
		})
		if err != nil {
			t.Fatalf("enter atomic manual-pause state %s: %v", target, err)
		}
	}
	envelope, err := NewWorkerManualCheckpoint(
		"github.challenge", "registration", "github_challenge",
	)
	if err != nil {
		t.Fatalf("create atomic worker checkpoint: %v", err)
	}
	failure := &workflow.TypedError{
		Category: workflow.ErrorManualRequired, Message: "operator action is required",
		Field: "registration", ReasonCode: "github_challenge", Checkpoint: "github.challenge",
	}
	mustExec(t, databaseHandle, `
		CREATE TRIGGER reject_fixture_manual_pause
		BEFORE UPDATE OF state, checkpoint_json ON jobs
		WHEN NEW.state = 'paused'
		BEGIN
			SELECT RAISE(ABORT, 'fixture pause failure');
		END`)

	if _, _, err := service.PauseAttemptWithCheckpoint(ctx, TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: job.State, Target: workflow.StatePaused,
		Stage: "acquisition.manual_required", Severity: EventSeverityWarn,
		Category: workflow.ErrorManualRequired, Message: "acquisition requires operator action",
		Payload: map[string]any{"field": "registration", "reasonCode": "github_challenge"},
	}, envelope.Document(), failure); err == nil {
		t.Fatal("manual pause succeeded despite forced job transition failure")
	}

	assertJobStateAndEventCount(t, databaseHandle, job.ID, workflow.StateRunning, 2)
	stored, err := service.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("reload rolled-back manual-pause job: %v", err)
	}
	if stored.CheckpointJSON != "" {
		t.Fatalf("failed manual pause persisted checkpoint=%s", stored.CheckpointJSON)
	}
	reloadedAttempt, err := service.LatestAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("reload rolled-back manual-pause attempt: %v", err)
	}
	if reloadedAttempt.State != AttemptStateRunning || reloadedAttempt.ErrorCategory != "" ||
		reloadedAttempt.ErrorJSON != "" || reloadedAttempt.FinishedAt != "" {
		t.Fatalf("failed manual pause mutated attempt=%#v", reloadedAttempt)
	}
}

func TestApplyCheckpointRepairReplacesOnlyRunConfigAndClearsCheckpointAtomically(t *testing.T) {
	service, _, _ := openJobsTestService(t)
	ctx := context.Background()
	job, err := service.CreateJob(ctx, CreateJobInput{
		IdempotencyKey:    strings.Repeat("7", 64),
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig: map[string]any{
			"targetId": "site-fixture",
			"config": map[string]any{
				"protocol": "mail-register",
				"sinks": map[string]any{
					"panel": map[string]any{
						"destination_group": "group-old",
						"priority":          10,
					},
				},
			},
			"trigger": map[string]any{"source": "manual-cli"},
		},
	})
	if err != nil {
		t.Fatalf("create repairable job: %v", err)
	}
	attempt, err := service.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start repairable attempt: %v", err)
	}
	job, _, err = service.Transition(ctx, TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StateQueued, Target: workflow.StatePreflight,
		Stage: "run.preflight", Severity: EventSeverityInfo,
		Message: "preflight started", Payload: map[string]any{},
	})
	if err != nil {
		t.Fatalf("enter repairable preflight: %v", err)
	}
	envelope, err := NewCheckpointEnvelope(CheckpointKindWizardStaleOption, map[string]any{
		"category": "stale_remote_config",
		"nodeId":   "sinks.panel.destination_group",
	})
	if err != nil {
		t.Fatalf("create repairable checkpoint envelope: %v", err)
	}
	job, _, err = service.PauseWithCheckpoint(ctx, TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: job.State, Target: workflow.StatePaused,
		Stage: "preflight.stale_option", Severity: EventSeverityWarn,
		Category: workflow.ErrorStaleRemoteConfig,
		Message:  "remote option requires repair", Payload: map[string]any{},
	}, envelope.Document())
	if err != nil {
		t.Fatalf("pause repairable job: %v", err)
	}
	repairedConfig := map[string]any{
		"protocol": "mail-register",
		"sinks": map[string]any{
			"panel": map[string]any{
				"destination_group": "group-new",
				"priority":          10,
			},
		},
	}
	if _, _, err := service.ApplyCheckpointRepair(ctx, ApplyCheckpointRepairInput{
		JobID:                  job.ID,
		AttemptID:              attempt.ID,
		ExpectedCheckpointJSON: job.CheckpointJSON,
		ExpectedRunConfig: map[string]any{
			"protocol": "mail-register",
			"sinks": map[string]any{
				"panel": map[string]any{
					"destination_group": "group-concurrently-changed",
					"priority":          10,
				},
			},
		},
		ProfileRevisionID:    job.ProfileRevisionID,
		RunConfig:            repairedConfig,
		Mode:                 "run-only",
		OptionRevisionSHA256: strings.Repeat("8", 64),
		Stage:                "cli.repair.resume",
		Message:              "run repaired through poolctl",
	}); !errors.Is(err, ErrCheckpointConflict) {
		t.Fatalf("stale run-config CAS error=%v", err)
	}
	stillPaused, err := service.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("reload rejected checkpoint repair: %v", err)
	}
	if stillPaused.State != workflow.StatePaused || stillPaused.CheckpointJSON != job.CheckpointJSON {
		t.Fatalf("rejected checkpoint repair changed job=%#v", stillPaused)
	}

	resumed, event, err := service.ApplyCheckpointRepair(ctx, ApplyCheckpointRepairInput{
		JobID:                  job.ID,
		AttemptID:              attempt.ID,
		ExpectedCheckpointJSON: job.CheckpointJSON,
		ExpectedRunConfig: map[string]any{
			"protocol": "mail-register",
			"sinks": map[string]any{
				"panel": map[string]any{
					"destination_group": "group-old",
					"priority":          10,
				},
			},
		},
		ProfileRevisionID:    job.ProfileRevisionID,
		RunConfig:            repairedConfig,
		Mode:                 "run-only",
		OptionRevisionSHA256: strings.Repeat("8", 64),
		Stage:                "cli.repair.resume",
		Message:              "run repaired through poolctl",
	})
	if err != nil {
		t.Fatalf("apply checkpoint repair: %v", err)
	}
	if resumed.State != workflow.StatePreflight || resumed.CheckpointJSON != "" ||
		resumed.ProfileRevisionID != job.ProfileRevisionID {
		t.Fatalf("resumed checkpoint job=%#v", resumed)
	}
	if event.Stage != "cli.repair.resume" || event.Sequence != 3 {
		t.Fatalf("repair event=%#v", event)
	}
	var resolved map[string]any
	if err := json.Unmarshal([]byte(resumed.ResolvedConfigJSON), &resolved); err != nil {
		t.Fatalf("decode repaired run config: %v", err)
	}
	if resolved["targetId"] != "site-fixture" {
		t.Fatalf("repair changed target metadata: %#v", resolved)
	}
	trigger, _ := resolved["trigger"].(map[string]any)
	if trigger["source"] != "manual-cli" {
		t.Fatalf("repair changed trigger metadata: %#v", resolved)
	}
	config, _ := resolved["config"].(map[string]any)
	group, exists := lookupJobTestValue(config, "sinks.panel.destination_group")
	if !exists || group != "group-new" {
		t.Fatalf("repaired destination group=%#v exists=%t config=%#v", group, exists, config)
	}
	priority, exists := lookupJobTestValue(config, "sinks.panel.priority")
	if !exists || priority != float64(10) {
		t.Fatalf("repair changed unrelated priority=%#v exists=%t", priority, exists)
	}
}

func lookupJobTestValue(values map[string]any, path string) (any, bool) {
	var current any = values
	for _, segment := range strings.Split(path, ".") {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[segment]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

func openJobsTestService(t *testing.T) (*Service, *sql.DB, *manualClock) {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "jobs.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{MaxOpenConnections: 8})
	if err != nil {
		t.Fatalf("open jobs test database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := jobsTestTime.Format(time.RFC3339Nano)
	mustExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"profile-revision-fixture", "fixture", "v1", `{}`, strings.Repeat("f", 64), now,
	)
	clock := &manualClock{current: jobsTestTime}
	return NewService(databaseHandle, ServiceOptions{Now: clock.Now}), databaseHandle, clock
}

func assertJobStateAndEventCount(t *testing.T, databaseHandle *sql.DB, jobID string, state workflow.State, eventCount int) {
	t.Helper()
	var storedState string
	var storedCount int
	if err := databaseHandle.QueryRow("SELECT state FROM jobs WHERE id = ?", jobID).Scan(&storedState); err != nil {
		t.Fatalf("query job state: %v", err)
	}
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM events WHERE job_id = ?", jobID).Scan(&storedCount); err != nil {
		t.Fatalf("query event count: %v", err)
	}
	if workflow.State(storedState) != state || storedCount != eventCount {
		t.Fatalf("stored state=%s events=%d want state=%s events=%d", storedState, storedCount, state, eventCount)
	}
}

type manualClock struct {
	mutex   sync.Mutex
	current time.Time
}

func (clock *manualClock) Now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.current
}

func (clock *manualClock) Advance(duration time.Duration) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.current = clock.current.Add(duration)
}

type sqlExecutor interface {
	Exec(string, ...any) (sql.Result, error)
}

func mustExec(t *testing.T, executor sqlExecutor, query string, args ...any) {
	t.Helper()
	if _, err := executor.Exec(query, args...); err != nil {
		t.Fatalf("execute fixture SQL: %v", err)
	}
}

func fixtureHash(index int) string {
	return fmt.Sprintf("%064x", index+1)
}
