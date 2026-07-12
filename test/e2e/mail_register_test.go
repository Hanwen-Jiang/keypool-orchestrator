package e2e_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/pipeline"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestMailRegisterPipelineSurvivesRestartWithoutDuplicateAcquisition(t *testing.T) {
	root := repositoryRoot(t)
	python := filepath.Join(root, ".venv", "bin", "python")
	if _, err := os.Stat(python); err != nil {
		t.Fatalf("compatibility worker Python is unavailable: %v", err)
	}
	address := "fixture.user@recipient.invalid"
	accountValue := "fixture-account-value"
	t.Setenv("KEYPOOL_E2E_MAIL_ADDRESS", address)
	t.Setenv("KEYPOOL_E2E_ACCOUNT_VALUE", accountValue)

	clock := &e2eClock{current: time.Now().UTC()}
	databasePath := filepath.Join(t.TempDir(), "mail-register.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open mail-register database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	seedRegistry(t, databaseHandle, clock.Now(), "fixture-new-api", "sink-mail-e2e")

	profileService := profiles.NewService(
		profiles.NewRepository(databaseHandle),
		profiles.ServiceOptions{Now: clock.Now},
	)
	revision, err := profileService.CreateRevision(context.Background(), "mail-e2e", "v1", map[string]any{
		"protocol": "mail-register",
		"mailRegister": map[string]any{
			"mailboxResourceId": "mailbox-fixture",
			"sourceIdentityRef": "identity-mail-e2e",
			"addressSecretRef":  "env://KEYPOOL_E2E_MAIL_ADDRESS",
			"accountSecretRef":  "env://KEYPOOL_E2E_ACCOUNT_VALUE",
			"mailFixtureRef":    "mail/otp-messages.json",
			"siteFixtureRef":    "sites/new-api.json",
			"selectedGroupId":   "gpt-pro",
			"keyOptions":        map[string]any{"name": "fixture-key"},
			"apiBaseURL":        "https://api.fixture-new-api.invalid/v1",
			"platform":          "openai",
			"siteVersion":       "1.0.0",
			"connectorVersions": map[string]any{"compatibility-python": "0.3.0"},
			"sinkId":            "sink-mail-e2e",
			"sinkMapping":       map[string]any{"mode": "openai", "groups": []any{"gpt-pro"}},
		},
	})
	if err != nil {
		t.Fatalf("create immutable mail profile: %v", err)
	}
	triggerService := scheduler.NewTriggerService(
		databaseHandle,
		scheduler.TriggerServiceOptions{Now: clock.Now},
	)
	triggered, err := triggerService.Trigger(context.Background(), scheduler.TriggerRequest{
		ProfileRevisionID: revision.ID,
		TargetID:          "fixture-new-api",
		Protocol:          "mail-register",
		JobType:           "site.register",
		TriggerKey:        "mail-e2e-trigger",
		Source:            "manual-cli",
	})
	if err != nil {
		t.Fatalf("trigger mail-register job: %v", err)
	}

	process := workers.ProcessSpec{
		Command:   python,
		Arguments: []string{"-m", "keypool_compat.worker"},
		Directory: root,
		Env: []string{
			"PYTHONPATH=" + filepath.Join(root, "workers", "compatibility-python", "src"),
		},
	}
	newPipeline := func() *pipeline.Runner {
		runner, err := pipeline.NewRunner(databaseHandle, pipeline.Options{
			Supervisor: workers.NewSupervisor(workers.SupervisorOptions{
				Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
			}),
			CompatibilityWorker: process,
			RunRoot:             filepath.Join(filepath.Dir(databasePath), "runs"),
			FixtureRoot:         filepath.Join(root, "testdata", "fixtures"),
			Now:                 clock.Now,
			LeaseTTL:            5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("create mail pipeline runner: %v", err)
		}
		return runner
	}
	firstRunner := &countingRunner{runner: newPipeline()}
	sink := &retrySink{failuresRemaining: 1}
	daemonOptions := func(runner daemon.Runner) daemon.Options {
		return daemon.Options{
			Runner:              runner,
			SinkResolver:        sinkResolver{"sink-mail-e2e": sink},
			Now:                 clock.Now,
			RetryDelay:          time.Minute,
			MaxDeliveryAttempts: 3,
		}
	}

	first := daemon.New(databaseHandle, daemonOptions(firstRunner))
	if err := first.RunJob(context.Background(), triggered.JobID); !errors.Is(err, sinks.ErrDeliveryFailed) {
		t.Fatalf("first mail pipeline run error=%v want sink delivery failure", err)
	}
	if firstRunner.Calls() != 1 {
		t.Fatalf("mail acquisition calls=%d want 1", firstRunner.Calls())
	}
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)
	assertTableCount(t, databaseHandle, "resources", 1)

	clock.Advance(time.Minute)
	restartedRunner := &countingRunner{runner: newPipeline()}
	restarted := daemon.New(databaseHandle, daemonOptions(restartedRunner))
	if _, err := restarted.Recover(context.Background()); err != nil {
		t.Fatalf("recover restarted mail daemon: %v", err)
	}
	if err := restarted.RunJob(context.Background(), triggered.JobID); err != nil {
		t.Fatalf("resume mail outbox after restart: %v", err)
	}
	if restartedRunner.Calls() != 0 || sink.UpsertCalls() != 2 {
		t.Fatalf("restart calls acquisition=%d sink=%d", restartedRunner.Calls(), sink.UpsertCalls())
	}
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)
	assertTableCount(t, databaseHandle, "resources", 1)
	assertJobState(t, databaseHandle, triggered.JobID, workflow.StateSucceeded)

	var deliveryState, payloadJSON, resolvedConfig string
	if err := databaseHandle.QueryRow("SELECT state FROM sink_deliveries").Scan(&deliveryState); err != nil {
		t.Fatalf("load mail delivery state: %v", err)
	}
	if err := databaseHandle.QueryRow("SELECT payload_json FROM credentials").Scan(&payloadJSON); err != nil {
		t.Fatalf("load mail credential payload: %v", err)
	}
	if err := databaseHandle.QueryRow(
		"SELECT resolved_config_json FROM jobs WHERE id = ?", triggered.JobID,
	).Scan(&resolvedConfig); err != nil {
		t.Fatalf("load mail job snapshot: %v", err)
	}
	if deliveryState != "delivered" {
		t.Fatalf("mail delivery state=%q want delivered", deliveryState)
	}
	rows, err := databaseHandle.Query(`
		SELECT stage
		FROM events
		WHERE job_id = ? AND stage IN ('mail.otp.poll.running', 'site.family.execute.running')
		ORDER BY sequence`, triggered.JobID)
	if err != nil {
		t.Fatalf("query mail worker events: %v", err)
	}
	var workerStages []string
	for rows.Next() {
		var stage string
		if err := rows.Scan(&stage); err != nil {
			_ = rows.Close()
			t.Fatalf("scan mail worker event: %v", err)
		}
		workerStages = append(workerStages, stage)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close mail worker events: %v", err)
	}
	if len(workerStages) != 2 ||
		workerStages[0] != "mail.otp.poll.running" ||
		workerStages[1] != "site.family.execute.running" {
		t.Fatalf("persisted mail worker stages=%#v", workerStages)
	}
	for _, forbidden := range []string{
		address,
		accountValue,
		"F1X2T3",
		"FIXTURE_NEW_API_KEY",
		"mail-e2e-trigger",
	} {
		if strings.Contains(payloadJSON+resolvedConfig, forbidden) {
			t.Fatalf("persisted mail pipeline data contains forbidden value %q", forbidden)
		}
	}
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job, err := jobService.GetJob(context.Background(), triggered.JobID)
	if err != nil || job.ProfileRevisionID != revision.ID {
		t.Fatalf("mail job immutable revision=%q want %q error=%v", job.ProfileRevisionID, revision.ID, err)
	}

	duplicate, err := triggerService.Trigger(context.Background(), scheduler.TriggerRequest{
		ProfileRevisionID: revision.ID,
		TargetID:          "fixture-new-api",
		Protocol:          "mail-register",
		JobType:           "site.register",
		TriggerKey:        "mail-e2e-duplicate-message-trigger",
		Source:            "manual-cli",
	})
	if err != nil {
		t.Fatalf("trigger duplicate mail-register job: %v", err)
	}
	if err := restarted.RunJob(context.Background(), duplicate.JobID); err != nil {
		t.Fatalf("record duplicate mail claim as a job-scoped failure: %v", err)
	}
	assertJobState(t, databaseHandle, duplicate.JobID, workflow.StateFailed)
	assertLatestAttemptFailure(t, databaseHandle, duplicate.JobID, workflow.ErrorFatal)
	if restartedRunner.Calls() != 1 {
		t.Fatalf("duplicate mail acquisition calls=%d want 1", restartedRunner.Calls())
	}
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)
	assertTableCount(t, databaseHandle, "resources", 1)
}

func assertLatestAttemptFailure(
	t *testing.T,
	databaseHandle *sql.DB,
	jobID string,
	wantCategory workflow.ErrorCategory,
) {
	t.Helper()
	var state, category string
	if err := databaseHandle.QueryRow(`
		SELECT state, error_category
		FROM attempts
		WHERE job_id = ?
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID).Scan(&state, &category); err != nil {
		t.Fatalf("load latest attempt for %s: %v", jobID, err)
	}
	if state != string(jobs.AttemptStateFailed) || category != string(wantCategory) {
		t.Fatalf("latest attempt state=%q category=%q want failed/%q", state, category, wantCategory)
	}
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve e2e source path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(filename), "..", ".."))
}

func seedRegistry(t *testing.T, databaseHandle *sql.DB, now time.Time, siteID, sinkID string) {
	t.Helper()
	timestamp := now.UTC().Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES (?, '1.0.0', '{}', ?, ?)`, siteID, timestamp, timestamp); err != nil {
		t.Fatalf("insert e2e site: %v", err)
	}
	if _, err := databaseHandle.Exec(`
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES (?, 'sink', '1.0.0', '{}', ?, ?)`, sinkID, timestamp, timestamp); err != nil {
		t.Fatalf("insert e2e sink: %v", err)
	}
}

type e2eClock struct {
	mutex   sync.Mutex
	current time.Time
}

func (clock *e2eClock) Now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.current
}

func (clock *e2eClock) Advance(duration time.Duration) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.current = clock.current.Add(duration)
}

type countingRunner struct {
	mutex  sync.Mutex
	runner daemon.Runner
	calls  int
}

func (runner *countingRunner) Run(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (daemon.AcquisitionResult, error) {
	runner.mutex.Lock()
	runner.calls++
	runner.mutex.Unlock()
	return runner.runner.Run(ctx, job, attempt)
}

func (runner *countingRunner) Calls() int {
	runner.mutex.Lock()
	defer runner.mutex.Unlock()
	return runner.calls
}

type sinkResolver map[string]sinks.Sink

func (resolver sinkResolver) Resolve(
	_ context.Context,
	sinkID string,
	_ string,
) (sinks.Sink, error) {
	sink, exists := resolver[sinkID]
	if !exists {
		return nil, errors.New("e2e sink is not configured")
	}
	return sink, nil
}

type retrySink struct {
	mutex             sync.Mutex
	failuresRemaining int
	exists            bool
	upsertCalls       int
}

func (sink *retrySink) LookupDelivery(context.Context, sinks.Delivery) (bool, error) {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return sink.exists, nil
}

func (sink *retrySink) UpsertCredential(context.Context, sinks.Delivery) error {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	sink.upsertCalls++
	if sink.failuresRemaining > 0 {
		sink.failuresRemaining--
		return &workflow.TypedError{
			Category: workflow.ErrorTransientNetwork,
			Message:  "e2e sink temporarily unavailable",
		}
	}
	sink.exists = true
	return nil
}

func (sink *retrySink) UpsertCalls() int {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return sink.upsertCalls
}

func assertTableCount(t *testing.T, databaseHandle *sql.DB, table string, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
		t.Fatalf("count e2e table %s: %v", table, err)
	}
	if count != want {
		t.Fatalf("e2e table %s count=%d want %d", table, count, want)
	}
}

func assertJobState(t *testing.T, databaseHandle *sql.DB, jobID string, want workflow.State) {
	t.Helper()
	var state string
	if err := databaseHandle.QueryRow("SELECT state FROM jobs WHERE id = ?", jobID).Scan(&state); err != nil {
		t.Fatalf("load e2e job state: %v", err)
	}
	if workflow.State(state) != want {
		t.Fatalf("e2e job state=%s want %s", state, want)
	}
}
