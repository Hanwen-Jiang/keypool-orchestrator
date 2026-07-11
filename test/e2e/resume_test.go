package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/pipeline"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestMailRegisterResumesFromPersistedOTPClaimAfterWorkerStartFailure(t *testing.T) {
	root := repositoryRoot(t)
	python := filepath.Join(root, ".venv", "bin", "python")
	if _, err := os.Stat(python); err != nil {
		t.Fatalf("compatibility worker Python is unavailable: %v", err)
	}
	t.Setenv("KEYPOOL_E2E_MAIL_ADDRESS", "fixture.user@recipient.invalid")
	t.Setenv("KEYPOOL_E2E_ACCOUNT_VALUE", "fixture-account-value")
	clock := &e2eClock{current: time.Now().UTC()}
	databasePath := filepath.Join(t.TempDir(), "mail-resume.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open mail resume database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	seedRegistry(t, databaseHandle, clock.Now(), "fixture-new-api", "sink-mail-resume")
	profileService := profiles.NewService(
		profiles.NewRepository(databaseHandle),
		profiles.ServiceOptions{Now: clock.Now},
	)
	revision, err := profileService.CreateRevision(context.Background(), "mail-resume", "v1", map[string]any{
		"protocol": "mail-register",
		"mailRegister": map[string]any{
			"mailboxResourceId": "mailbox-fixture",
			"sourceIdentityRef": "identity-mail-resume",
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
			"sinkId":            "sink-mail-resume",
			"sinkMapping":       map[string]any{"mode": "openai", "groups": []any{"gpt-pro"}},
		},
	})
	if err != nil {
		t.Fatalf("create mail resume profile: %v", err)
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
		TriggerKey:        "mail-resume-e2e-trigger",
		Source:            "manual-cli",
	})
	if err != nil {
		t.Fatalf("trigger mail resume job: %v", err)
	}
	process := workers.ProcessSpec{
		Command:   python,
		Arguments: []string{"-m", "keypool_compat.worker"},
		Directory: root,
		Env: []string{
			"PYTHONPATH=" + filepath.Join(root, "workers", "compatibility-python", "src"),
		},
	}
	newPipeline := func(factory workers.ProcessFactory) *pipeline.Runner {
		runner, err := pipeline.NewRunner(databaseHandle, pipeline.Options{
			Supervisor: workers.NewSupervisor(workers.SupervisorOptions{
				Factory:  factory,
				Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
			}),
			CompatibilityWorker: process,
			RunRoot:             filepath.Join(filepath.Dir(databasePath), "runs"),
			FixtureRoot:         filepath.Join(root, "testdata", "fixtures"),
			Now:                 clock.Now,
			LeaseTTL:            5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("create mail resume pipeline: %v", err)
		}
		return runner
	}
	failingFactory := &countingProcessFactory{delegate: workers.OSProcessFactory{}, failAt: 2}
	first := daemon.New(databaseHandle, daemon.Options{
		Runner: newPipeline(failingFactory),
		Now:    clock.Now,
	})
	if err := first.RunJob(context.Background(), triggered.JobID); !errors.Is(err, workers.ErrWorkerUnavailable) {
		t.Fatalf("interrupted mail pipeline error=%v want ErrWorkerUnavailable", err)
	}
	if failingFactory.Calls() != 2 {
		t.Fatalf("interrupted process starts=%d want 2", failingFactory.Calls())
	}
	assertJobState(t, databaseHandle, triggered.JobID, workflow.StateRunning)
	assertTableCount(t, databaseHandle, "resources", 1)
	assertTableCount(t, databaseHandle, "credentials", 0)
	var otpMaterialRef string
	if err := databaseHandle.QueryRow(`
		SELECT COALESCE(material_ref, '')
		FROM resources
		WHERE resource_type = 'mail-message' AND source_job_id = ?`,
		triggered.JobID,
	).Scan(&otpMaterialRef); err != nil {
		t.Fatalf("load persisted OTP material: %v", err)
	}
	if otpMaterialRef == "" {
		t.Fatal("persisted OTP claim has no resumable material reference")
	}

	restartedFactory := &countingProcessFactory{delegate: workers.OSProcessFactory{}}
	sink := &retrySink{}
	restarted := daemon.New(databaseHandle, daemon.Options{
		Runner:       newPipeline(restartedFactory),
		SinkResolver: sinkResolver{"sink-mail-resume": sink},
		Now:          clock.Now,
	})
	recovery, err := restarted.Recover(context.Background())
	if err != nil {
		t.Fatalf("recover interrupted mail pipeline: %v", err)
	}
	if recovery.Jobs.InterruptedAttempts != 1 || recovery.Jobs.ResetJobs != 1 {
		t.Fatalf("mail resume recovery=%#v", recovery)
	}
	if err := restarted.RunJob(context.Background(), triggered.JobID); err != nil {
		t.Fatalf("resume mail pipeline from OTP claim: %v", err)
	}
	if restartedFactory.Calls() != 1 {
		t.Fatalf("resumed process starts=%d want site worker only", restartedFactory.Calls())
	}
	assertJobState(t, databaseHandle, triggered.JobID, workflow.StateSucceeded)
	assertTableCount(t, databaseHandle, "resources", 1)
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)
	var attempts int
	if err := databaseHandle.QueryRow(
		"SELECT COUNT(*) FROM attempts WHERE job_id = ?", triggered.JobID,
	).Scan(&attempts); err != nil {
		t.Fatalf("count resumed mail attempts: %v", err)
	}
	if attempts != 2 || sink.UpsertCalls() != 1 {
		t.Fatalf("resumed attempts=%d sink calls=%d", attempts, sink.UpsertCalls())
	}
}

type countingProcessFactory struct {
	mutex    sync.Mutex
	delegate workers.ProcessFactory
	calls    int
	failAt   int
}

func (factory *countingProcessFactory) Start(
	ctx context.Context,
	spec workers.ProcessSpec,
) (workers.Process, error) {
	factory.mutex.Lock()
	factory.calls++
	call := factory.calls
	factory.mutex.Unlock()
	if factory.failAt > 0 && call == factory.failAt {
		return nil, fmt.Errorf("fixture worker start %d failed", call)
	}
	return factory.delegate.Start(ctx, spec)
}

func (factory *countingProcessFactory) Calls() int {
	factory.mutex.Lock()
	defer factory.mutex.Unlock()
	return factory.calls
}
