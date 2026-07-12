package daemon

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestAcquisitionErrorPolicyKeepsCycleProcessingLaterJobs(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	service := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	failedJob := createDaemonTestJob(t, service, strings.Repeat("1", 64))
	successfulJob := createDaemonTestJob(t, service, strings.Repeat("2", 64))
	runner := &acquisitionScriptRunner{run: func(
		_ context.Context,
		job jobs.Job,
		_ jobs.Attempt,
	) (AcquisitionResult, error) {
		if job.ID == failedJob.ID {
			return AcquisitionResult{}, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "fixture acquisition configuration is invalid",
				Field:    "mail.provider",
			}
		}
		return AcquisitionResult{ResourceOnly: true}, nil
	}}
	controller := New(databaseHandle, Options{
		Runner: runner, Now: clock.Now, MaxAcquisitionAttempts: 2,
	})

	if err := controller.runJobCycle(context.Background()); err != nil {
		t.Fatalf("run job cycle with one failed acquisition: %v", err)
	}
	assertDaemonJobState(t, databaseHandle, failedJob.ID, workflow.StateFailed)
	assertDaemonJobState(t, databaseHandle, successfulJob.ID, workflow.StateSucceeded)
	if runner.Calls() != 2 {
		t.Fatalf("job-scoped acquisition runner calls=%d", runner.Calls())
	}
	assertAcquisitionAttempt(t, service, failedJob.ID, jobs.AttemptStateFailed, workflow.ErrorInvalidConfig)
}

func TestAcquisitionErrorPolicyPersistsTerminalManualAndCancellationOutcomes(t *testing.T) {
	tests := []struct {
		name         string
		runError     error
		wantJob      workflow.State
		wantAttempt  jobs.AttemptState
		wantCategory workflow.ErrorCategory
		wantKind     jobs.CheckpointKind
	}{
		{
			name: "invalid", runError: &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig, Message: "invalid acquisition config", Field: "mail.provider",
			},
			wantJob: workflow.StateFailed, wantAttempt: jobs.AttemptStateFailed,
			wantCategory: workflow.ErrorInvalidConfig,
		},
		{
			name: "unsupported", runError: &workflow.TypedError{
				Category: workflow.ErrorUnsupportedCapability, Message: "unsupported acquisition capability",
			},
			wantJob: workflow.StateFailed, wantAttempt: jobs.AttemptStateFailed,
			wantCategory: workflow.ErrorUnsupportedCapability,
		},
		{
			name: "fatal", runError: &workflow.TypedError{
				Category: workflow.ErrorFatal, Message: "fatal acquisition failure",
			},
			wantJob: workflow.StateFailed, wantAttempt: jobs.AttemptStateFailed,
			wantCategory: workflow.ErrorFatal,
		},
		{
			name: "manual", runError: &workflow.TypedError{
				Category: workflow.ErrorManualRequired, Message: "operator action is required",
				Field: "registration", ReasonCode: "github_challenge", Checkpoint: "github.challenge",
			},
			wantJob: workflow.StatePaused, wantAttempt: jobs.AttemptStateFailed,
			wantCategory: workflow.ErrorManualRequired, wantKind: jobs.CheckpointKindWorkerManualRequired,
		},
		{
			name: "stale", runError: &workflow.TypedError{
				Category: workflow.ErrorStaleRemoteConfig, Message: "remote registration option is stale",
				Field: "registration.region", ReasonCode: "region_removed", Checkpoint: "registration.region",
			},
			wantJob: workflow.StatePaused, wantAttempt: jobs.AttemptStateFailed,
			wantCategory: workflow.ErrorStaleRemoteConfig, wantKind: jobs.CheckpointKindWorkerManualRequired,
		},
		{
			name: "cancelled", runError: context.Canceled,
			wantJob: workflow.StateCancelled, wantAttempt: jobs.AttemptStateCancelled,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			databaseHandle, clock := openDaemonTestDatabase(t)
			service := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
			job := createDaemonTestJob(t, service, strings.Repeat("3", 64))
			controller := New(databaseHandle, Options{
				Runner: &acquisitionScriptRunner{run: func(
					context.Context, jobs.Job, jobs.Attempt,
				) (AcquisitionResult, error) {
					return AcquisitionResult{}, test.runError
				}},
				Now: clock.Now, MaxAcquisitionAttempts: 2,
			})

			if err := controller.RunJob(context.Background(), job.ID); err != nil {
				t.Fatalf("apply %s acquisition outcome: %v", test.name, err)
			}
			stored, err := service.GetJob(context.Background(), job.ID)
			if err != nil {
				t.Fatalf("load %s acquisition job: %v", test.name, err)
			}
			if stored.State != test.wantJob {
				t.Fatalf("%s acquisition job state=%s want %s", test.name, stored.State, test.wantJob)
			}
			assertAcquisitionAttempt(t, service, job.ID, test.wantAttempt, test.wantCategory)
			if test.wantKind != "" {
				envelope, _, err := jobs.DecodeCheckpointEnvelopeCompatible(stored.CheckpointJSON)
				if err != nil || envelope.Kind != test.wantKind ||
					envelope.Payload["resumeCheckpoint"] != test.runError.(*workflow.TypedError).Checkpoint ||
					envelope.Payload["reasonCode"] != test.runError.(*workflow.TypedError).ReasonCode {
					t.Fatalf("manual checkpoint=%#v error=%v", envelope, err)
				}
			} else if stored.CheckpointJSON != "" {
				t.Fatalf("%s acquisition unexpectedly stored checkpoint=%s", test.name, stored.CheckpointJSON)
			}
		})
	}
}

func TestParentContextCancellationLeavesAcquisitionNonterminal(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	service := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job := createDaemonTestJob(t, service, strings.Repeat("6", 64))
	ctx, cancel := context.WithCancel(context.Background())
	runner := &acquisitionScriptRunner{run: func(
		context.Context, jobs.Job, jobs.Attempt,
	) (AcquisitionResult, error) {
		cancel()
		return AcquisitionResult{}, context.Canceled
	}}
	controller := New(databaseHandle, Options{Runner: runner, Now: clock.Now})

	if err := controller.RunJob(ctx, job.ID); err == nil || !strings.Contains(err.Error(), "context canceled") {
		t.Fatalf("parent-cancelled acquisition error=%v", err)
	}
	stored, err := service.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("load parent-cancelled job: %v", err)
	}
	if stored.State.Terminal() || stored.State == workflow.StatePaused {
		t.Fatalf("parent cancellation terminated acquisition job=%#v", stored)
	}
	attempt, err := service.LatestAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("load parent-cancelled attempt: %v", err)
	}
	if attempt.State != jobs.AttemptStateRunning || attempt.FinishedAt != "" {
		t.Fatalf("parent cancellation finished attempt=%#v", attempt)
	}
}

func TestUntypedAcquisitionInfrastructureErrorRemainsRecoverable(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	service := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job := createDaemonTestJob(t, service, strings.Repeat("7", 64))
	infrastructureErr := errors.New("fixture worker process unavailable")
	controller := New(databaseHandle, Options{
		Runner: &acquisitionScriptRunner{run: func(
			context.Context, jobs.Job, jobs.Attempt,
		) (AcquisitionResult, error) {
			return AcquisitionResult{}, infrastructureErr
		}},
		Now: clock.Now,
	})

	err := controller.RunJob(context.Background(), job.ID)
	if !errors.Is(err, infrastructureErr) {
		t.Fatalf("untyped acquisition error=%v", err)
	}
	stored, loadErr := service.GetJob(context.Background(), job.ID)
	if loadErr != nil {
		t.Fatalf("load recoverable infrastructure job: %v", loadErr)
	}
	if stored.State.Terminal() || stored.State == workflow.StatePaused {
		t.Fatalf("infrastructure error terminated acquisition job=%#v", stored)
	}
	attempt, loadErr := service.LatestAttempt(context.Background(), job.ID)
	if loadErr != nil {
		t.Fatalf("load recoverable infrastructure attempt: %v", loadErr)
	}
	if attempt.State != jobs.AttemptStateRunning || attempt.FinishedAt != "" ||
		attempt.ErrorCategory != "" || attempt.ErrorJSON != "" {
		t.Fatalf("infrastructure error finished acquisition attempt=%#v", attempt)
	}
}

func TestTransientAcquisitionRetryIsBoundedByAttemptNumber(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	service := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job := createDaemonTestJob(t, service, strings.Repeat("4", 64))
	runner := &acquisitionScriptRunner{run: func(
		context.Context, jobs.Job, jobs.Attempt,
	) (AcquisitionResult, error) {
		return AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorTransientNetwork, Message: "fixture transport unavailable",
		}
	}}
	controller := New(databaseHandle, Options{
		Runner: runner, Now: clock.Now, MaxAcquisitionAttempts: 2,
	})

	if err := controller.RunJob(context.Background(), job.ID); err != nil {
		t.Fatalf("record first transient acquisition attempt: %v", err)
	}
	assertDaemonJobState(t, databaseHandle, job.ID, workflow.StateRunning)
	assertAcquisitionAttempt(t, service, job.ID, jobs.AttemptStateFailed, workflow.ErrorTransientNetwork)
	if err := controller.RunJob(context.Background(), job.ID); err != nil {
		t.Fatalf("record terminal transient acquisition attempt: %v", err)
	}
	assertDaemonJobState(t, databaseHandle, job.ID, workflow.StateFailed)
	latest := assertAcquisitionAttempt(t, service, job.ID, jobs.AttemptStateFailed, workflow.ErrorTransientNetwork)
	if latest.Number != 2 || runner.Calls() != 2 {
		t.Fatalf("bounded transient attempt=%d runner calls=%d", latest.Number, runner.Calls())
	}
	if err := controller.RunJob(context.Background(), job.ID); err != nil || runner.Calls() != 2 {
		t.Fatalf("terminal transient job reran error=%v calls=%d", err, runner.Calls())
	}
}

func TestAcquisitionPolicyRunsAfterRunnerResourceMutation(t *testing.T) {
	databaseHandle, clock := openDaemonTestDatabase(t)
	service := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job := createDaemonTestJob(t, service, strings.Repeat("5", 64))
	runner := &acquisitionScriptRunner{run: func(
		_ context.Context,
		job jobs.Job,
		attempt jobs.Attempt,
	) (AcquisitionResult, error) {
		_, err := databaseHandle.Exec(`
			INSERT INTO resources
				(id, resource_type, state, data_json, source_job_id, source_attempt_id,
				 profile_revision_id, created_at, updated_at, quarantined_at)
			VALUES ('github-session-policy-fixture', 'github-session', 'suspended', '{}',
			        ?, ?, ?, ?, ?, ?)`,
			job.ID, attempt.ID, job.ProfileRevisionID,
			clock.Now().Format(time.RFC3339Nano), clock.Now().Format(time.RFC3339Nano),
			clock.Now().Format(time.RFC3339Nano),
		)
		if err != nil {
			return AcquisitionResult{}, err
		}
		return AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorFatal, Message: "session is suspended",
		}
	}}
	controller := New(databaseHandle, Options{Runner: runner, Now: clock.Now})
	if err := controller.RunJob(context.Background(), job.ID); err != nil {
		t.Fatalf("apply acquisition policy after resource mutation: %v", err)
	}
	assertDaemonJobState(t, databaseHandle, job.ID, workflow.StateFailed)
	var state string
	var quarantinedAt sql.NullString
	if err := databaseHandle.QueryRow(`
		SELECT state, quarantined_at FROM resources WHERE id = 'github-session-policy-fixture'`,
	).Scan(&state, &quarantinedAt); err != nil || state != "suspended" || !quarantinedAt.Valid {
		t.Fatalf("policy resource state=%q quarantined=%q error=%v", state, quarantinedAt.String, err)
	}
}

type acquisitionScriptRunner struct {
	mutex sync.Mutex
	calls int
	run   func(context.Context, jobs.Job, jobs.Attempt) (AcquisitionResult, error)
}

func (runner *acquisitionScriptRunner) Run(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (AcquisitionResult, error) {
	runner.mutex.Lock()
	runner.calls++
	runner.mutex.Unlock()
	return runner.run(ctx, job, attempt)
}

func (runner *acquisitionScriptRunner) Calls() int {
	runner.mutex.Lock()
	defer runner.mutex.Unlock()
	return runner.calls
}

func assertAcquisitionAttempt(
	t *testing.T,
	service *jobs.Service,
	jobID string,
	wantState jobs.AttemptState,
	wantCategory workflow.ErrorCategory,
) jobs.Attempt {
	t.Helper()
	attempt, err := service.LatestAttempt(context.Background(), jobID)
	if err != nil {
		t.Fatalf("load acquisition attempt: %v", err)
	}
	if attempt.State != wantState || attempt.ErrorCategory != wantCategory {
		t.Fatalf("acquisition attempt=%#v want state=%s category=%s", attempt, wantState, wantCategory)
	}
	return attempt
}
