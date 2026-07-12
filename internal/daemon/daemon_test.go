package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var daemonTestTime = time.Date(2026, 7, 11, 18, 0, 0, 0, time.UTC)

func TestRestartResumesNonterminalJob(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job := createDaemonTestJob(t, jobService, strings.Repeat("a", 64))
	attempt, err := jobService.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start interrupted attempt: %v", err)
	}
	job = transitionDaemonJob(t, jobService, job, attempt.ID, workflow.StatePreflight)
	job = transitionDaemonJob(t, jobService, job, attempt.ID, workflow.StateRunning)

	runner := &fakeRunner{}
	sink := &daemonSink{}
	controller := New(databaseHandle, Options{
		Runner:       runner,
		SinkResolver: staticSinkResolver{"sink-fixture": sink},
		Now:          clock.Now,
		RetryDelay:   time.Minute,
	})
	recovery, err := controller.Recover(context.Background())
	if err != nil {
		t.Fatalf("recover daemon: %v", err)
	}
	if recovery.Jobs.ResetJobs != 1 || recovery.Jobs.InterruptedAttempts != 1 {
		t.Fatalf("daemon recovery=%#v", recovery)
	}
	if err := controller.Resume(context.Background()); err != nil {
		t.Fatalf("resume daemon jobs: %v", err)
	}
	assertDaemonJobState(t, databaseHandle, job.ID, workflow.StateSucceeded)
	if runner.Calls() != 1 || sink.UpsertCalls() != 1 {
		t.Fatalf("resume calls runner=%d sink=%d", runner.Calls(), sink.UpsertCalls())
	}
}

func TestOutboxRetryDoesNotRerunWorker(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job := createDaemonTestJob(t, jobService, strings.Repeat("b", 64))
	runner := &fakeRunner{}
	sink := &daemonSink{failuresRemaining: 1}
	options := Options{
		Runner:              runner,
		SinkResolver:        staticSinkResolver{"sink-fixture": sink},
		Now:                 clock.Now,
		RetryDelay:          time.Minute,
		MaxDeliveryAttempts: 3,
	}
	first := New(databaseHandle, options)
	if err := first.RunJob(context.Background(), job.ID); !errors.Is(err, sinks.ErrDeliveryFailed) {
		t.Fatalf("first daemon run error=%v", err)
	}
	assertDaemonJobState(t, databaseHandle, job.ID, workflow.StateDeliveryPending)
	if runner.Calls() != 1 {
		t.Fatalf("worker calls after acquisition=%d want 1", runner.Calls())
	}
	assertDaemonTableCount(t, databaseHandle, "credentials", 1)
	assertDaemonTableCount(t, databaseHandle, "sink_deliveries", 1)

	clock.Advance(time.Minute)
	restarted := New(databaseHandle, options)
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatalf("recover restarted daemon: %v", err)
	}
	if err := restarted.RunJob(context.Background(), job.ID); err != nil {
		t.Fatalf("retry outbox after restart: %v", err)
	}
	assertDaemonJobState(t, databaseHandle, job.ID, workflow.StateSucceeded)
	if runner.Calls() != 1 {
		t.Fatalf("outbox retry reran worker: calls=%d", runner.Calls())
	}
	if sink.UpsertCalls() != 2 {
		t.Fatalf("sink upsert calls=%d want 2", sink.UpsertCalls())
	}
	assertDaemonTableCount(t, databaseHandle, "credentials", 1)
	assertDaemonTableCount(t, databaseHandle, "sink_deliveries", 1)
}

func TestPreflightStaleOptionPausesBeforeRunnerMutation(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	ctx := context.Background()
	profileValues := map[string]any{
		"protocol": "mail-register",
		"sinks": map[string]any{
			"panel": map[string]any{"destination_group": "group-old"},
		},
	}
	profileJSON, err := json.Marshal(profileValues)
	if err != nil {
		t.Fatalf("encode daemon stale profile: %v", err)
	}
	mustDaemonExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-revision-stale', 'stale', 'v1', ?, ?, ?)`,
		string(profileJSON), strings.Repeat("e", 64), daemonTestTime.Format(time.RFC3339Nano),
	)
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job, err := jobService.CreateJob(ctx, jobs.CreateJobInput{
		IdempotencyKey: strings.Repeat("8", 64), Protocol: "mail-register",
		JobType: "site.register", ProfileRevisionID: "profile-revision-stale",
		ResolvedConfig: map[string]any{
			"targetId": "site-fixture", "config": profileValues,
			"trigger": map[string]any{"source": "manual-cli"},
		},
	})
	if err != nil {
		t.Fatalf("create daemon stale job: %v", err)
	}
	question := keyconfig.Question{
		ID: "sinks.panel.destination_group", SourceID: "sink-fixture",
		Type: "string", Label: "Destination group", Help: "Select a live group.",
		Required: true, OptionSource: "sinks.panel.groups",
	}
	checkpoint := &wizard.Checkpoint{
		Category: workflow.ErrorStaleRemoteConfig, NodeID: question.ID, Question: question,
		ProfileName: "stale", ProfileRevisionID: "profile-revision-stale", SchemaVersion: "v1",
		ProfileValues: profileValues, RunValues: profileValues,
		OptionSnapshot: keyconfig.OptionSnapshot{
			Source: question.OptionSource, RevisionSHA256: strings.Repeat("9", 64),
			FetchedAt: daemonTestTime, Options: []keyconfig.Option{{ID: "group-new", Name: "New Group"}},
		},
	}
	if err := checkpoint.Validate(); err != nil {
		t.Fatalf("validate daemon stale checkpoint: %v", err)
	}
	validator := &fakePreflightValidator{checkpoint: checkpoint}
	runner := &fakeRunner{}
	controller := New(databaseHandle, Options{
		Runner: runner, SinkResolver: staticSinkResolver{"sink-fixture": &daemonSink{}},
		PreflightValidator: validator, Now: clock.Now,
	})

	if err := controller.RunJob(ctx, job.ID); err != nil {
		t.Fatalf("run stale preflight job: %v", err)
	}
	if runner.Calls() != 0 || validator.calls != 1 {
		t.Fatalf("stale preflight runner calls=%d validator calls=%d", runner.Calls(), validator.calls)
	}
	paused, err := jobService.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("load daemon paused checkpoint: %v", err)
	}
	if paused.State != workflow.StatePaused || paused.CheckpointJSON == "" {
		t.Fatalf("daemon stale job=%#v", paused)
	}
	decoded, err := wizard.DecodeCheckpoint(paused.CheckpointJSON)
	if err != nil || decoded.NodeID != question.ID {
		t.Fatalf("decode daemon checkpoint=%#v error=%v", decoded, err)
	}
}

func TestServeRunsSchedulerUntilContextCancellation(t *testing.T) {
	databaseHandle, _ := openDaemonTestDatabase(t)
	loop := &daemonSchedulerLoop{started: make(chan struct{})}
	controller := New(databaseHandle, Options{Scheduler: loop})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- controller.Serve(ctx)
	}()
	select {
	case <-loop.started:
	case <-time.After(time.Second):
		t.Fatal("daemon did not start scheduler loop")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("cancel daemon scheduler: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("daemon scheduler ignored context cancellation")
	}
}

func TestServePollsQueuedJobsUntilContextCancellation(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job := createDaemonTestJob(t, jobService, strings.Repeat("9", 64))
	runner := &fakeRunner{}
	sink := &daemonSink{}
	controller := New(databaseHandle, Options{
		Runner: runner, SinkResolver: staticSinkResolver{"sink-fixture": sink},
		Now: clock.Now, PollInterval: 5 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- controller.Serve(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		current, err := jobService.GetJob(context.Background(), job.ID)
		if err != nil {
			cancel()
			<-done
			t.Fatalf("load polled job: %v", err)
		}
		if current.State == workflow.StateSucceeded {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("daemon did not process queued job; state=%s", current.State)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("stop polling daemon: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("polling daemon ignored cancellation")
	}
	if runner.Calls() != 1 || sink.UpsertCalls() != 1 {
		t.Fatalf("polled runner calls=%d sink calls=%d", runner.Calls(), sink.UpsertCalls())
	}
}

func openDaemonTestDatabase(t *testing.T) (*sql.DB, *daemonClock) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "daemon.db")
	databaseHandle, err := database.Open(context.Background(), path, database.Options{})
	if err != nil {
		t.Fatalf("open daemon database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := daemonTestTime.Format(time.RFC3339Nano)
	mustDaemonExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-revision-fixture', 'fixture', 'v1', '{}', ?, ?)`,
		strings.Repeat("f", 64),
		now,
	)
	mustDaemonExec(t, databaseHandle, `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('site-fixture', '1.0.0', '{}', ?, ?)`,
		now,
		now,
	)
	mustDaemonExec(t, databaseHandle, `
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES ('sink-fixture', 'sink', '1.0.0', '{}', ?, ?)`,
		now,
		now,
	)
	return databaseHandle, &daemonClock{current: daemonTestTime}
}

func createDaemonTestJob(t *testing.T, service *jobs.Service, idempotencyKey string) jobs.Job {
	t.Helper()
	job, err := service.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey:    idempotencyKey,
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: "profile-revision-fixture",
		ResolvedConfig:    map[string]any{"protocol": "mail-register"},
	})
	if err != nil {
		t.Fatalf("create daemon fixture job: %v", err)
	}
	return job
}

func transitionDaemonJob(
	t *testing.T,
	service *jobs.Service,
	job jobs.Job,
	attemptID string,
	target workflow.State,
) jobs.Job {
	t.Helper()
	updated, _, err := service.Transition(context.Background(), jobs.TransitionInput{
		JobID:     job.ID,
		AttemptID: attemptID,
		Expected:  job.State,
		Target:    target,
		Stage:     "fixture." + string(target),
		Severity:  jobs.EventSeverityInfo,
		Message:   "fixture transition",
		Payload:   map[string]any{},
	})
	if err != nil {
		t.Fatalf("transition daemon job %s -> %s: %v", job.State, target, err)
	}
	return updated
}

func assertDaemonJobState(t *testing.T, databaseHandle *sql.DB, jobID string, want workflow.State) {
	t.Helper()
	var state string
	if err := databaseHandle.QueryRow("SELECT state FROM jobs WHERE id = ?", jobID).Scan(&state); err != nil {
		t.Fatalf("query daemon job state: %v", err)
	}
	if workflow.State(state) != want {
		t.Fatalf("daemon job state=%s want %s", state, want)
	}
}

func assertDaemonTableCount(t *testing.T, databaseHandle *sql.DB, table string, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
		t.Fatalf("count daemon table %s: %v", table, err)
	}
	if count != want {
		t.Fatalf("daemon table %s count=%d want %d", table, count, want)
	}
}

func mustDaemonExec(t *testing.T, databaseHandle *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := databaseHandle.Exec(query, args...); err != nil {
		t.Fatalf("execute daemon fixture: %v", err)
	}
}

type daemonClock struct {
	mutex   sync.Mutex
	current time.Time
}

func (clock *daemonClock) Now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.current
}

func (clock *daemonClock) Advance(duration time.Duration) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.current = clock.current.Add(duration)
}

type fakeRunner struct {
	mutex sync.Mutex
	calls int
}

type fakePreflightValidator struct {
	checkpoint *wizard.Checkpoint
	calls      int
}

func (validator *fakePreflightValidator) Check(
	context.Context,
	jobs.Job,
) (*wizard.Checkpoint, error) {
	validator.calls++
	return validator.checkpoint, nil
}

func (runner *fakeRunner) Run(_ context.Context, job jobs.Job, attempt jobs.Attempt) (AcquisitionResult, error) {
	runner.mutex.Lock()
	runner.calls++
	runner.mutex.Unlock()
	return AcquisitionResult{
		Credential: sinks.CredentialRecord{
			ID:                "credential-" + job.ID,
			DedupeKey:         strings.Repeat("c", 64),
			SiteID:            "site-fixture",
			Protocol:          job.Protocol,
			Platform:          "openai",
			APIBaseURL:        "https://api.site.invalid",
			SecretRef:         "env://EXAMPLE_UPSTREAM_KEY",
			Payload:           map[string]any{"models": []any{"fixture-model"}},
			SourceIdentityRef: "identity-fixture",
		},
		Deliveries: []sinks.DeliveryInput{{
			ID:             "delivery-" + job.ID,
			SinkID:         "sink-fixture",
			Mapping:        map[string]any{"mode": "openai"},
			IdempotencyKey: strings.Repeat("d", 64),
		}},
	}, nil
}

func (runner *fakeRunner) Calls() int {
	runner.mutex.Lock()
	defer runner.mutex.Unlock()
	return runner.calls
}

type staticSinkResolver map[string]sinks.Sink

func (resolver staticSinkResolver) Resolve(sinkID string) (sinks.Sink, error) {
	sink, exists := resolver[sinkID]
	if !exists {
		return nil, errors.New("fixture sink missing")
	}
	return sink, nil
}

type daemonSink struct {
	mutex             sync.Mutex
	failuresRemaining int
	exists            bool
	upsertCalls       int
}

type daemonSchedulerLoop struct {
	started chan struct{}
}

func (loop *daemonSchedulerLoop) Run(ctx context.Context) error {
	close(loop.started)
	<-ctx.Done()
	return nil
}

func (sink *daemonSink) LookupByIdempotencyKey(_ context.Context, _ string) (bool, error) {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return sink.exists, nil
}

func (sink *daemonSink) UpsertCredential(_ context.Context, _ sinks.Delivery) error {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	sink.upsertCalls++
	if sink.failuresRemaining > 0 {
		sink.failuresRemaining--
		return &workflow.TypedError{Category: workflow.ErrorTransientNetwork, Message: "fixture sink unavailable"}
	}
	sink.exists = true
	return nil
}

func (sink *daemonSink) UpsertCalls() int {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return sink.upsertCalls
}
