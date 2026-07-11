package daemon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type Runner interface {
	Run(context.Context, jobs.Job, jobs.Attempt) (AcquisitionResult, error)
}

type SinkResolver interface {
	Resolve(string) (sinks.Sink, error)
}

type SchedulerLoop interface {
	Run(context.Context) error
}

type AcquisitionResult struct {
	Credential   sinks.CredentialRecord
	Deliveries   []sinks.DeliveryInput
	ResourceOnly bool
}

type Options struct {
	Runner              Runner
	SinkResolver        SinkResolver
	Now                 func() time.Time
	RetryDelay          time.Duration
	MaxDeliveryAttempts int
	Scheduler           SchedulerLoop
}

type RecoverySummary struct {
	Jobs       jobs.RecoverySummary
	Deliveries int64
}

type Daemon struct {
	jobs         *jobs.Service
	outbox       *sinks.Outbox
	runner       Runner
	sinkResolver SinkResolver
	scheduler    SchedulerLoop
}

func New(databaseHandle *sql.DB, options Options) *Daemon {
	return &Daemon{
		jobs: jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: options.Now}),
		outbox: sinks.NewOutbox(databaseHandle, sinks.OutboxOptions{
			Now:         options.Now,
			RetryDelay:  options.RetryDelay,
			MaxAttempts: options.MaxDeliveryAttempts,
		}),
		runner:       options.Runner,
		sinkResolver: options.SinkResolver,
		scheduler:    options.Scheduler,
	}
}

func (daemon *Daemon) Serve(ctx context.Context) error {
	if daemon.scheduler == nil {
		<-ctx.Done()
		return nil
	}
	err := daemon.scheduler.Run(ctx)
	if ctx.Err() != nil && (err == nil || errors.Is(err, context.Canceled)) {
		return nil
	}
	return err
}

func (daemon *Daemon) Recover(ctx context.Context) (RecoverySummary, error) {
	jobSummary, err := daemon.jobs.Recover(ctx)
	if err != nil {
		return RecoverySummary{}, err
	}
	deliveryCount, err := daemon.outbox.Recover(ctx)
	if err != nil {
		return RecoverySummary{}, err
	}
	return RecoverySummary{Jobs: jobSummary, Deliveries: deliveryCount}, nil
}

func (daemon *Daemon) Resume(ctx context.Context) error {
	nonterminal, err := daemon.jobs.ListNonterminalJobs(ctx)
	if err != nil {
		return err
	}
	for _, job := range nonterminal {
		if err := daemon.RunJob(ctx, job.ID); err != nil {
			return fmt.Errorf("resume job %q: %w", job.ID, err)
		}
	}
	return nil
}

func (daemon *Daemon) RunJob(ctx context.Context, jobID string) error {
	job, err := daemon.jobs.GetJob(ctx, jobID)
	if err != nil {
		return err
	}
	if job.State.Terminal() {
		return nil
	}
	committed, err := daemon.outbox.ListJobDeliveries(ctx, job.ID)
	if err != nil {
		return err
	}
	if len(committed) == 0 {
		if daemon.runner == nil {
			return fmt.Errorf("acquisition runner is not configured")
		}
		job, attempt, err := daemon.ensureRunningAttempt(ctx, job)
		if err != nil {
			return err
		}
		acquired, err := daemon.runner.Run(ctx, job, attempt)
		if err != nil {
			return fmt.Errorf("run acquisition worker: %w", err)
		}
		if acquired.ResourceOnly {
			if acquired.Credential.ID != "" || len(acquired.Deliveries) != 0 {
				return fmt.Errorf("resource-only acquisition cannot include credentials or deliveries")
			}
			if _, err := daemon.jobs.FinishAttempt(
				ctx,
				attempt.ID,
				jobs.AttemptStateRunning,
				jobs.AttemptStateSucceeded,
				nil,
			); err != nil {
				return err
			}
			_, err = daemon.transition(ctx, job, attempt.ID, workflow.StateSucceeded, "resource.succeeded")
			return err
		}
		acquired.Credential.SourceJobID = job.ID
		acquired.Credential.SourceAttemptID = attempt.ID
		acquired.Credential.ProfileRevisionID = job.ProfileRevisionID
		if _, _, err := daemon.outbox.Enqueue(ctx, acquired.Credential, acquired.Deliveries); err != nil {
			return fmt.Errorf("commit acquisition result: %w", err)
		}
		if _, err := daemon.jobs.FinishAttempt(
			ctx,
			attempt.ID,
			jobs.AttemptStateRunning,
			jobs.AttemptStateSucceeded,
			nil,
		); err != nil {
			return err
		}
		job, err = daemon.transition(ctx, job, attempt.ID, workflow.StateNormalizing, "result.normalizing")
		if err != nil {
			return err
		}
		job, err = daemon.transition(ctx, job, attempt.ID, workflow.StateDeliveryPending, "result.delivery_pending")
		if err != nil {
			return err
		}
	} else if job.State != workflow.StateDeliveryPending {
		job, err = daemon.reconcileCommittedResult(ctx, job)
		if err != nil {
			return err
		}
	}
	return daemon.deliverJob(ctx, job)
}

func (daemon *Daemon) ensureRunningAttempt(
	ctx context.Context,
	job jobs.Job,
) (jobs.Job, jobs.Attempt, error) {
	attempt, err := daemon.jobs.LatestAttempt(ctx, job.ID)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return jobs.Job{}, jobs.Attempt{}, err
		}
		attempt, err = daemon.jobs.StartAttempt(ctx, job.ID)
		if err != nil {
			return jobs.Job{}, jobs.Attempt{}, err
		}
	} else if attempt.State != jobs.AttemptStateRunning {
		attempt, err = daemon.jobs.StartAttempt(ctx, job.ID)
		if err != nil {
			return jobs.Job{}, jobs.Attempt{}, err
		}
	}

	switch job.State {
	case workflow.StateQueued:
		job, err = daemon.transition(ctx, job, attempt.ID, workflow.StatePreflight, "run.preflight")
		if err == nil {
			job, err = daemon.transition(ctx, job, attempt.ID, workflow.StateRunning, "run.running")
		}
	case workflow.StatePreflight, workflow.StateWaitingResource:
		job, err = daemon.transition(ctx, job, attempt.ID, workflow.StateRunning, "run.running")
	case workflow.StateRunning:
	case workflow.StatePaused:
		err = fmt.Errorf("job %q requires manual resume input", job.ID)
	default:
		err = fmt.Errorf("job %q cannot start acquisition from state %s", job.ID, job.State)
	}
	if err != nil {
		return jobs.Job{}, jobs.Attempt{}, err
	}
	return job, attempt, nil
}

func (daemon *Daemon) reconcileCommittedResult(ctx context.Context, job jobs.Job) (jobs.Job, error) {
	if job.State == workflow.StateNormalizing {
		attempt, err := daemon.jobs.LatestAttempt(ctx, job.ID)
		if err != nil {
			return jobs.Job{}, err
		}
		return daemon.transition(ctx, job, attempt.ID, workflow.StateDeliveryPending, "recovery.delivery_pending")
	}
	runningJob, attempt, err := daemon.ensureRunningAttempt(ctx, job)
	if err != nil {
		return jobs.Job{}, err
	}
	if attempt.State == jobs.AttemptStateRunning {
		if _, err := daemon.jobs.FinishAttempt(
			ctx,
			attempt.ID,
			jobs.AttemptStateRunning,
			jobs.AttemptStateSucceeded,
			nil,
		); err != nil {
			return jobs.Job{}, err
		}
	}
	normalizing, err := daemon.transition(
		ctx,
		runningJob,
		attempt.ID,
		workflow.StateNormalizing,
		"recovery.normalizing",
	)
	if err != nil {
		return jobs.Job{}, err
	}
	return daemon.transition(
		ctx,
		normalizing,
		attempt.ID,
		workflow.StateDeliveryPending,
		"recovery.delivery_pending",
	)
}

func (daemon *Daemon) deliverJob(ctx context.Context, job jobs.Job) error {
	if daemon.sinkResolver == nil {
		return fmt.Errorf("sink resolver is not configured")
	}
	deliveries, err := daemon.outbox.ListJobDeliveries(ctx, job.ID)
	if err != nil {
		return err
	}
	if len(deliveries) == 0 {
		return fmt.Errorf("job %q has no committed sink deliveries", job.ID)
	}
	for _, delivery := range deliveries {
		if delivery.State == sinks.DeliveryStateDelivered {
			continue
		}
		sink, err := daemon.sinkResolver.Resolve(delivery.SinkID)
		if err != nil {
			return fmt.Errorf("resolve sink %q: %w", delivery.SinkID, err)
		}
		if _, err := daemon.outbox.Deliver(ctx, delivery.ID, sink); err != nil {
			return err
		}
	}
	current, err := daemon.jobs.GetJob(ctx, job.ID)
	if err != nil {
		return err
	}
	if current.State == workflow.StateSucceeded {
		return nil
	}
	attempt, err := daemon.jobs.LatestAttempt(ctx, job.ID)
	if err != nil {
		return err
	}
	_, err = daemon.transition(ctx, current, attempt.ID, workflow.StateSucceeded, "delivery.succeeded")
	return err
}

func (daemon *Daemon) transition(
	ctx context.Context,
	job jobs.Job,
	attemptID string,
	target workflow.State,
	stage string,
) (jobs.Job, error) {
	updated, _, err := daemon.jobs.Transition(ctx, jobs.TransitionInput{
		JobID:     job.ID,
		AttemptID: attemptID,
		Expected:  job.State,
		Target:    target,
		Stage:     stage,
		Severity:  jobs.EventSeverityInfo,
		Message:   "daemon state transition",
		Payload:   map[string]any{},
	})
	if err != nil {
		return jobs.Job{}, err
	}
	return updated, nil
}
