package daemon

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type Runner interface {
	Run(context.Context, jobs.Job, jobs.Attempt) (AcquisitionResult, error)
}

type SinkResolver interface {
	Resolve(context.Context, string, string) (sinks.Sink, error)
}

type SchedulerLoop interface {
	Run(context.Context) error
}

type PreflightValidator interface {
	Check(context.Context, jobs.Job) (*wizard.Checkpoint, error)
}

type AcquisitionResult struct {
	Credential   sinks.CredentialRecord
	Deliveries   []sinks.DeliveryInput
	Acquisitions []sinks.EnqueueBatchInput
	ResourceOnly bool
}

type Options struct {
	Runner                 Runner
	SinkResolver           SinkResolver
	Now                    func() time.Time
	RetryDelay             time.Duration
	MaxDeliveryAttempts    int
	MaxAcquisitionAttempts int
	Scheduler              SchedulerLoop
	PreflightValidator     PreflightValidator
	PollInterval           time.Duration
}

type RecoverySummary struct {
	Jobs       jobs.RecoverySummary
	Deliveries int64
}

type Daemon struct {
	jobs               *jobs.Service
	outbox             *sinks.Outbox
	runner             Runner
	sinkResolver       SinkResolver
	scheduler          SchedulerLoop
	preflightValidator PreflightValidator
	pollInterval       time.Duration
	errorPolicy        workflow.ErrorPolicy
	now                func() time.Time
}

func New(databaseHandle *sql.DB, options Options) *Daemon {
	pollInterval := options.PollInterval
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	maxAcquisitionAttempts := options.MaxAcquisitionAttempts
	if maxAcquisitionAttempts <= 0 {
		maxAcquisitionAttempts = 3
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &Daemon{
		jobs: jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: now}),
		outbox: sinks.NewOutbox(databaseHandle, sinks.OutboxOptions{
			Now:         now,
			RetryDelay:  options.RetryDelay,
			MaxAttempts: options.MaxDeliveryAttempts,
		}),
		runner:             options.Runner,
		sinkResolver:       options.SinkResolver,
		scheduler:          options.Scheduler,
		preflightValidator: options.PreflightValidator,
		pollInterval:       pollInterval,
		errorPolicy:        workflow.ErrorPolicy{MaxTransientAttempts: maxAcquisitionAttempts},
		now:                now,
	}
}

func (daemon *Daemon) Serve(ctx context.Context) error {
	type serviceLoop struct {
		name string
		run  func(context.Context) error
	}
	var loops []serviceLoop
	if daemon.scheduler != nil {
		loops = append(loops, serviceLoop{name: "scheduler", run: daemon.scheduler.Run})
	}
	if daemon.runner != nil || daemon.sinkResolver != nil {
		loops = append(loops, serviceLoop{name: "jobs", run: daemon.runJobLoop})
	}
	if len(loops) == 0 {
		<-ctx.Done()
		return nil
	}
	runtimeContext, cancel := context.WithCancel(ctx)
	defer cancel()
	type loopResult struct {
		name string
		err  error
	}
	results := make(chan loopResult, len(loops))
	for _, loop := range loops {
		loop := loop
		go func() { results <- loopResult{name: loop.name, err: loop.run(runtimeContext)} }()
	}
	remaining := len(loops)
	var runtimeErr error
	select {
	case <-ctx.Done():
	case result := <-results:
		remaining--
		if result.err != nil && !errors.Is(result.err, context.Canceled) {
			runtimeErr = fmt.Errorf("%s loop: %w", result.name, result.err)
		} else if ctx.Err() == nil {
			runtimeErr = fmt.Errorf("%s loop stopped before shutdown", result.name)
		}
	}
	cancel()
	for remaining > 0 {
		result := <-results
		remaining--
		if runtimeErr == nil && result.err != nil && !errors.Is(result.err, context.Canceled) {
			runtimeErr = fmt.Errorf("%s loop shutdown: %w", result.name, result.err)
		}
	}
	return runtimeErr
}

func (daemon *Daemon) runJobLoop(ctx context.Context) error {
	for {
		if err := daemon.runJobCycle(ctx); err != nil {
			return err
		}
		timer := time.NewTimer(daemon.pollInterval)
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

func (daemon *Daemon) runJobCycle(ctx context.Context) error {
	jobsToRun, err := daemon.jobs.ListNonterminalJobs(ctx)
	if err != nil {
		return err
	}
	for _, job := range jobsToRun {
		if job.State == workflow.StatePaused {
			continue
		}
		if err := daemon.RunJob(ctx, job.ID); err != nil {
			if errors.Is(err, sinks.ErrDeliveryNotDue) ||
				errors.Is(err, sinks.ErrDeliveryBusy) ||
				errors.Is(err, sinks.ErrDeliveryFailed) {
				continue
			}
			return fmt.Errorf("process queued job %q: %w", job.ID, err)
		}
	}
	return nil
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
		job, attempt, paused, err := daemon.ensureRunningAttempt(ctx, job, true)
		if err != nil {
			return err
		}
		if paused {
			return nil
		}
		acquired, err := daemon.runner.Run(ctx, job, attempt)
		if err != nil {
			return daemon.handleAcquisitionError(ctx, job, attempt, err)
		}
		if acquired.ResourceOnly {
			if legacyCredentialPresent(acquired.Credential) ||
				len(acquired.Deliveries) != 0 || len(acquired.Acquisitions) != 0 {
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
		batch, err := prepareAcquisitionBatch(acquired, job, attempt)
		if err != nil {
			return err
		}
		if _, _, err := daemon.outbox.EnqueueBatchWith(ctx, batch, nil); err != nil {
			if errors.Is(err, sinks.ErrOutboxIdempotencyConflict) {
				return daemon.handleAcquisitionError(ctx, job, attempt, &workflow.TypedError{
					Category: workflow.ErrorFatal,
					Message:  "acquisition output conflicts with persisted state",
				})
			}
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

func prepareAcquisitionBatch(
	acquired AcquisitionResult,
	job jobs.Job,
	attempt jobs.Attempt,
) ([]sinks.EnqueueBatchInput, error) {
	legacyCredential := legacyCredentialPresent(acquired.Credential)
	legacyDeliveries := len(acquired.Deliveries) != 0
	batchPresent := len(acquired.Acquisitions) != 0
	if batchPresent && (legacyCredential || legacyDeliveries) {
		return nil, fmt.Errorf("acquisition result cannot mix legacy and batch credentials")
	}
	var batch []sinks.EnqueueBatchInput
	switch {
	case batchPresent:
		batch = make([]sinks.EnqueueBatchInput, len(acquired.Acquisitions))
		for index, input := range acquired.Acquisitions {
			batch[index] = sinks.EnqueueBatchInput{
				Credential: input.Credential,
				Deliveries: append([]sinks.DeliveryInput(nil), input.Deliveries...),
			}
		}
	case legacyCredential && legacyDeliveries:
		batch = []sinks.EnqueueBatchInput{{
			Credential: acquired.Credential,
			Deliveries: append([]sinks.DeliveryInput(nil), acquired.Deliveries...),
		}}
	default:
		return nil, fmt.Errorf("acquisition result requires credentials and deliveries")
	}
	for index := range batch {
		batch[index].Credential.SourceJobID = job.ID
		batch[index].Credential.SourceAttemptID = attempt.ID
		batch[index].Credential.ProfileRevisionID = job.ProfileRevisionID
	}
	return batch, nil
}

func legacyCredentialPresent(credential sinks.CredentialRecord) bool {
	return credential.ID != "" || credential.DedupeKey != "" || credential.SiteID != "" ||
		credential.Protocol != "" || credential.Platform != "" || credential.APIBaseURL != "" ||
		credential.SecretRef != "" || credential.SourceIdentityRef != "" ||
		credential.SourceJobID != "" || credential.SourceAttemptID != "" ||
		credential.ProfileRevisionID != "" || credential.CreatedAt != "" || len(credential.Payload) != 0
}

func (daemon *Daemon) ensureRunningAttempt(
	ctx context.Context,
	job jobs.Job,
	validatePreflight bool,
) (jobs.Job, jobs.Attempt, bool, error) {
	attempt, err := daemon.jobs.LatestAttempt(ctx, job.ID)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return jobs.Job{}, jobs.Attempt{}, false, err
		}
		attempt, err = daemon.jobs.StartAttempt(ctx, job.ID)
		if err != nil {
			return jobs.Job{}, jobs.Attempt{}, false, err
		}
	} else if attempt.State != jobs.AttemptStateRunning {
		attempt, err = daemon.jobs.StartAttempt(ctx, job.ID)
		if err != nil {
			return jobs.Job{}, jobs.Attempt{}, false, err
		}
	}

	switch job.State {
	case workflow.StateQueued:
		job, err = daemon.transition(ctx, job, attempt.ID, workflow.StatePreflight, "run.preflight")
	case workflow.StatePreflight, workflow.StateWaitingResource:
	case workflow.StateRunning:
		return job, attempt, false, nil
	case workflow.StatePaused:
		err = fmt.Errorf("job %q requires manual resume input", job.ID)
	default:
		err = fmt.Errorf("job %q cannot start acquisition from state %s", job.ID, job.State)
	}
	if err != nil {
		return jobs.Job{}, jobs.Attempt{}, false, err
	}
	if validatePreflight && daemon.preflightValidator != nil {
		checkpoint, err := daemon.preflightValidator.Check(ctx, job)
		if err != nil {
			return jobs.Job{}, jobs.Attempt{}, false, err
		}
		if checkpoint != nil {
			document, err := checkpointDocument(*checkpoint)
			if err != nil {
				return jobs.Job{}, jobs.Attempt{}, false, err
			}
			paused, _, err := daemon.jobs.PauseWithCheckpoint(ctx, jobs.TransitionInput{
				JobID: job.ID, AttemptID: attempt.ID,
				Expected: job.State, Target: workflow.StatePaused,
				Stage: "preflight.stale_option", Severity: jobs.EventSeverityWarn,
				Category: checkpoint.Category,
				Message:  "remote option requires repair",
				Payload: map[string]any{
					"nodeId":               checkpoint.NodeID,
					"optionSource":         checkpoint.Question.OptionSource,
					"optionRevisionSha256": checkpoint.OptionSnapshot.RevisionSHA256,
				},
			}, document)
			if err != nil {
				return jobs.Job{}, jobs.Attempt{}, false, err
			}
			return paused, attempt, true, nil
		}
	}
	job, err = daemon.transition(ctx, job, attempt.ID, workflow.StateRunning, "run.running")
	if err != nil {
		return jobs.Job{}, jobs.Attempt{}, false, err
	}
	return job, attempt, false, nil
}

func checkpointDocument(checkpoint wizard.Checkpoint) (map[string]any, error) {
	envelope, err := checkpoint.Envelope()
	if err != nil {
		return nil, fmt.Errorf("prepare preflight checkpoint: %w", err)
	}
	return envelope.Document(), nil
}

func (daemon *Daemon) handleAcquisitionError(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
	runErr error,
) error {
	if errors.Is(runErr, context.Canceled) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, _, err := daemon.jobs.FinishAttemptWithTransition(ctx, jobs.TransitionInput{
			JobID: job.ID, AttemptID: attempt.ID,
			Expected: job.State, Target: workflow.StateCancelled,
			Stage: "acquisition.cancelled", Severity: jobs.EventSeverityWarn,
			Message: "acquisition was cancelled", Payload: map[string]any{},
		}, jobs.AttemptStateCancelled, nil)
		return err
	}
	failure, typed := acquisitionTypedError(runErr)
	if !typed {
		return fmt.Errorf("run acquisition worker: %w", runErr)
	}
	decision, err := daemon.errorPolicy.Decide(failure, attempt.Number)
	if err != nil {
		failure = &workflow.TypedError{
			Category: workflow.ErrorFatal,
			Message:  "acquisition returned invalid failure metadata",
		}
		decision, err = daemon.errorPolicy.Decide(failure, attempt.Number)
		if err != nil {
			return err
		}
	}
	switch decision.Action {
	case workflow.ErrorActionRetry:
		if _, err := daemon.jobs.FinishAttempt(
			ctx, attempt.ID, jobs.AttemptStateRunning, jobs.AttemptStateFailed, failure,
		); err != nil {
			return err
		}
		_, err := daemon.jobs.RecordEvent(ctx, jobs.RecordEventInput{
			JobID: job.ID, AttemptID: attempt.ID, Stage: "acquisition.retry",
			Timestamp: daemon.jobsNow(), Severity: jobs.EventSeverityWarn,
			Category: failure.Category, Message: "acquisition will retry in a new attempt",
			Payload: map[string]any{"attemptNumber": attempt.Number},
		})
		return err
	case workflow.ErrorActionPause:
		envelope, err := jobs.NewWorkerManualCheckpoint(
			failure.Checkpoint, failure.Field, failure.ReasonCode,
		)
		if err != nil {
			return err
		}
		_, _, err = daemon.jobs.PauseAttemptWithCheckpoint(ctx, jobs.TransitionInput{
			JobID: job.ID, AttemptID: attempt.ID,
			Expected: job.State, Target: workflow.StatePaused,
			Stage: "acquisition.manual_required", Severity: jobs.EventSeverityWarn,
			Category: failure.Category, Message: "acquisition requires operator action",
			Payload: map[string]any{
				"field": failure.Field, "reasonCode": failure.ReasonCode,
			},
		}, envelope.Document(), failure)
		return err
	case workflow.ErrorActionFail:
		_, _, err := daemon.jobs.FinishAttemptWithTransition(ctx, jobs.TransitionInput{
			JobID: job.ID, AttemptID: attempt.ID,
			Expected: job.State, Target: workflow.StateFailed,
			Stage: "acquisition.failed", Severity: jobs.EventSeverityError,
			Category: failure.Category, Message: "acquisition failed",
			Payload: map[string]any{
				"field": failure.Field, "reasonCode": failure.ReasonCode,
			},
		}, jobs.AttemptStateFailed, failure)
		return err
	default:
		return fmt.Errorf("acquisition error policy returned unsupported action %q", decision.Action)
	}
}

func acquisitionTypedError(err error) (*workflow.TypedError, bool) {
	var failure *workflow.TypedError
	if !errors.As(err, &failure) {
		return nil, false
	}
	if failure.Validate() == nil {
		return failure, true
	}
	return &workflow.TypedError{
		Category: workflow.ErrorFatal,
		Message:  "acquisition returned invalid failure metadata",
	}, true
}

func (daemon *Daemon) jobsNow() time.Time {
	return daemon.now().UTC()
}

func (daemon *Daemon) reconcileCommittedResult(ctx context.Context, job jobs.Job) (jobs.Job, error) {
	if job.State == workflow.StateNormalizing {
		attempt, err := daemon.jobs.LatestAttempt(ctx, job.ID)
		if err != nil {
			return jobs.Job{}, err
		}
		return daemon.transition(ctx, job, attempt.ID, workflow.StateDeliveryPending, "recovery.delivery_pending")
	}
	runningJob, attempt, paused, err := daemon.ensureRunningAttempt(ctx, job, false)
	if err != nil {
		return jobs.Job{}, err
	}
	if paused {
		return jobs.Job{}, fmt.Errorf("committed result cannot pause in preflight")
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
	var deliveryErr error
	var deadDelivery *sinks.Delivery
	for _, delivery := range deliveries {
		if delivery.State == sinks.DeliveryStateDelivered {
			continue
		}
		updated, err := daemon.outbox.DeliverWithResolver(
			ctx,
			delivery.ID,
			func(ctx context.Context, claimed sinks.Delivery) (sinks.Sink, error) {
				if claimed.Credential.SourceJobID != job.ID ||
					claimed.Credential.ProfileRevisionID != job.ProfileRevisionID {
					return nil, &workflow.TypedError{
						Category: workflow.ErrorInvalidConfig,
						Message:  "sink delivery provenance does not match the job profile revision",
						Field:    "profileRevisionId",
					}
				}
				return daemon.sinkResolver.Resolve(ctx, claimed.SinkID, job.ProfileRevisionID)
			},
		)
		if err != nil {
			if deliveryErr == nil {
				deliveryErr = err
			}
			if updated.State == sinks.DeliveryStateDead && deadDelivery == nil {
				dead := updated
				deadDelivery = &dead
			}
		}
	}
	if deadDelivery != nil {
		current, err := daemon.jobs.GetJob(ctx, job.ID)
		if err != nil {
			return err
		}
		if !current.State.Terminal() {
			attempt, err := daemon.jobs.LatestAttempt(ctx, job.ID)
			if err != nil {
				return err
			}
			category := deadDelivery.LastErrorCategory
			if !category.Valid() {
				category = workflow.ErrorFatal
			}
			if _, _, err := daemon.jobs.Transition(ctx, jobs.TransitionInput{
				JobID: job.ID, AttemptID: attempt.ID,
				Expected: current.State, Target: workflow.StateFailed,
				Stage: "delivery.failed", Severity: jobs.EventSeverityError,
				Category: category, Message: "sink delivery failed permanently",
				Payload: map[string]any{
					"deliveryId": deadDelivery.ID,
					"sinkId":     deadDelivery.SinkID,
				},
			}); err != nil {
				return err
			}
		}
	}
	if deliveryErr != nil {
		return deliveryErr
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
