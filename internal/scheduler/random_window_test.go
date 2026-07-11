package scheduler

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

func TestRandomWindowPersistsAcrossRestartAndAdvancesWithoutDrift(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	firstRandom := &sequenceRandom{values: []int64{int64(5 * time.Minute)}}
	triggerer := &recordingTriggerer{}
	first := NewRunner(databaseHandle, RunnerOptions{
		Now:       clock.Now,
		Random:    firstRandom,
		Triggerer: triggerer,
	})
	schedule, err := first.Install(context.Background(), ScheduleDefinition{
		ID:                "schedule-random-fixture",
		ProfileRevisionID: "profile-scheduler-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            PolicyRandomWindow,
		Config: RandomWindowConfig{
			MinimumDelay: 10 * time.Minute,
			MaximumDelay: 20 * time.Minute,
			Concurrency:  1,
		},
	})
	if err != nil {
		t.Fatalf("install random schedule: %v", err)
	}

	initial, err := first.Evaluate(context.Background(), schedule.ID, Observation{})
	if err != nil {
		t.Fatalf("evaluate unscheduled random window: %v", err)
	}
	wantFirstRun := schedulerTestTime.Add(15 * time.Minute)
	if initial.Kind != DecisionScheduled || !initial.NextRunAt.Equal(wantFirstRun) {
		t.Fatalf("initial random decision=%#v want next %s", initial, wantFirstRun)
	}
	if firstRandom.Calls() != 1 || triggerer.Calls() != 0 {
		t.Fatalf("initial calls random=%d trigger=%d", firstRandom.Calls(), triggerer.Calls())
	}

	restartRandom := &sequenceRandom{values: []int64{int64(2 * time.Minute)}}
	restarted := NewRunner(databaseHandle, RunnerOptions{
		Now:       clock.Now,
		Random:    restartRandom,
		Triggerer: triggerer,
	})
	waiting, err := restarted.Evaluate(context.Background(), schedule.ID, Observation{})
	if err != nil {
		t.Fatalf("evaluate persisted random window: %v", err)
	}
	if waiting.Kind != DecisionWaiting || !waiting.NextRunAt.Equal(wantFirstRun) || restartRandom.Calls() != 0 {
		t.Fatalf("restart changed persisted window: decision=%#v randomCalls=%d", waiting, restartRandom.Calls())
	}

	clock.Set(wantFirstRun.Add(2 * time.Minute))
	triggered, err := restarted.Evaluate(context.Background(), schedule.ID, Observation{})
	if err != nil {
		t.Fatalf("evaluate due random window: %v", err)
	}
	wantNextRun := wantFirstRun.Add(12 * time.Minute)
	if triggered.Kind != DecisionTriggered ||
		triggered.TriggerCount != 1 ||
		!triggered.ScheduledFor.Equal(wantFirstRun) ||
		!triggered.NextRunAt.Equal(wantNextRun) {
		t.Fatalf("triggered random decision=%#v want next %s", triggered, wantNextRun)
	}
	requests := triggerer.Requests()
	if len(requests) != 1 ||
		requests[0].ProfileRevisionID != "profile-scheduler-fixture" ||
		requests[0].TargetID != "site-fixture" ||
		requests[0].Protocol != "mail-register" ||
		requests[0].TriggerKey != "schedule:schedule-random-fixture:2026-07-11T20:15:00Z" {
		t.Fatalf("random trigger requests=%#v", requests)
	}
	if restartRandom.Calls() != 1 {
		t.Fatalf("due evaluation random calls=%d want 1", restartRandom.Calls())
	}

	loaded, err := restarted.Get(context.Background(), schedule.ID)
	if err != nil {
		t.Fatalf("reload random schedule: %v", err)
	}
	if loaded.NextRunAt == "" || loaded.LastRunAt == "" || loaded.DecisionSequence != 3 {
		t.Fatalf("persisted random schedule=%#v", loaded)
	}
}

func TestRandomWindowDefersQuietHoursAndConcurrencyWithoutChangingDueIdentity(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	clock.Set(time.Date(2026, 7, 11, 21, 45, 0, 0, time.UTC))
	triggerer := &recordingTriggerer{}
	runner := NewRunner(databaseHandle, RunnerOptions{
		Now:       clock.Now,
		Random:    &sequenceRandom{},
		Triggerer: triggerer,
	})
	schedule, err := runner.Install(context.Background(), ScheduleDefinition{
		ID:                "schedule-quiet-fixture",
		ProfileRevisionID: "profile-scheduler-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            PolicyRandomWindow,
		Config: RandomWindowConfig{
			MinimumDelay: 15 * time.Minute,
			MaximumDelay: 15 * time.Minute,
			Concurrency:  1,
			QuietHours: &QuietHoursConfig{
				Start:    "22:00",
				End:      "06:00",
				TimeZone: "UTC",
			},
		},
	})
	if err != nil {
		t.Fatalf("install quiet schedule: %v", err)
	}

	scheduled, err := runner.Evaluate(context.Background(), schedule.ID, Observation{})
	if err != nil {
		t.Fatalf("schedule around quiet hours: %v", err)
	}
	wantDue := time.Date(2026, 7, 12, 6, 0, 0, 0, time.UTC)
	if scheduled.Kind != DecisionScheduled || !scheduled.NextRunAt.Equal(wantDue) {
		t.Fatalf("quiet-hours schedule=%#v want due %s", scheduled, wantDue)
	}

	clock.Set(wantDue)
	deferred, err := runner.Evaluate(context.Background(), schedule.ID, Observation{ActiveRuns: 1})
	if err != nil {
		t.Fatalf("defer full-concurrency schedule: %v", err)
	}
	if deferred.Kind != DecisionDeferredConcurrency ||
		!deferred.ScheduledFor.Equal(wantDue) ||
		!deferred.NextRunAt.Equal(wantDue) ||
		triggerer.Calls() != 0 {
		t.Fatalf("concurrency decision=%#v triggerCalls=%d", deferred, triggerer.Calls())
	}

	triggered, err := runner.Evaluate(context.Background(), schedule.ID, Observation{ActiveRuns: 0})
	if err != nil {
		t.Fatalf("trigger after concurrency clears: %v", err)
	}
	if triggered.Kind != DecisionTriggered ||
		triggered.TriggerKey != "schedule:schedule-quiet-fixture:2026-07-12T06:00:00Z" ||
		!triggered.NextRunAt.Equal(wantDue.Add(15*time.Minute)) ||
		triggerer.Calls() != 1 {
		t.Fatalf("post-concurrency decision=%#v triggerCalls=%d", triggered, triggerer.Calls())
	}
}

var schedulerTestTime = time.Date(2026, 7, 11, 20, 0, 0, 0, time.UTC)

func openSchedulerTestDatabase(t *testing.T) (*sql.DB, *schedulerClock) {
	t.Helper()
	databaseHandle, err := database.Open(
		context.Background(),
		filepath.Join(t.TempDir(), "scheduler.db"),
		database.Options{},
	)
	if err != nil {
		t.Fatalf("open scheduler test database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := schedulerTestTime.Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-scheduler-fixture', 'scheduler-fixture', 'v1', '{}', ?, ?)`,
		strings.Repeat("a", 64),
		now,
	); err != nil {
		t.Fatalf("insert scheduler profile: %v", err)
	}
	return databaseHandle, &schedulerClock{current: schedulerTestTime}
}

type schedulerClock struct {
	mutex   sync.Mutex
	current time.Time
}

func (clock *schedulerClock) Now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.current
}

func (clock *schedulerClock) Set(value time.Time) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.current = value
}

type sequenceRandom struct {
	mutex  sync.Mutex
	values []int64
	calls  int
}

func (random *sequenceRandom) Int63n(limit int64) int64 {
	random.mutex.Lock()
	defer random.mutex.Unlock()
	if random.calls >= len(random.values) {
		panic("scheduler fixture RNG exhausted")
	}
	value := random.values[random.calls]
	random.calls++
	if value < 0 || value >= limit {
		panic("scheduler fixture RNG value is outside requested limit")
	}
	return value
}

func (random *sequenceRandom) Calls() int {
	random.mutex.Lock()
	defer random.mutex.Unlock()
	return random.calls
}

type recordingTriggerer struct {
	mutex    sync.Mutex
	requests []TriggerRequest
}

func (triggerer *recordingTriggerer) Trigger(_ context.Context, request TriggerRequest) (TriggerResult, error) {
	triggerer.mutex.Lock()
	defer triggerer.mutex.Unlock()
	triggerer.requests = append(triggerer.requests, request)
	return TriggerResult{JobID: "job-fixture-" + request.TriggerKey}, nil
}

func (triggerer *recordingTriggerer) Calls() int {
	triggerer.mutex.Lock()
	defer triggerer.mutex.Unlock()
	return len(triggerer.requests)
}

func (triggerer *recordingTriggerer) Requests() []TriggerRequest {
	triggerer.mutex.Lock()
	defer triggerer.mutex.Unlock()
	return append([]TriggerRequest(nil), triggerer.requests...)
}
