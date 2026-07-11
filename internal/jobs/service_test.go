package jobs

import (
	"context"
	"database/sql"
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
	if _, err := service.FinishAttempt(ctx, first.ID, AttemptStateRunning, AttemptStateFailed, nil); !errors.Is(err, ErrAttemptStateConflict) {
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
