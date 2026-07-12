package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/identities"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	proxyruntime "github.com/keypool-orchestrator/keypool-orchestrator/internal/proxy"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type Options struct {
	Supervisor          *workers.Supervisor
	CompatibilityWorker workers.ProcessSpec
	GitHubWorker        workers.ProcessSpec
	RunRoot             string
	FixtureRoot         string
	Now                 func() time.Time
	LeaseTTL            time.Duration
	OTPProvider         OTPProvider
	EnableLiveOTP       bool
	EnableLiveChallenge bool
	SecretResolver      secrets.Resolver
	ChallengeProvider   ChallengeProvider
	ProxyManager        *proxyruntime.Manager
}

type Runner struct {
	database            *sql.DB
	supervisor          *workers.Supervisor
	compatibilityWorker workers.ProcessSpec
	githubWorker        workers.ProcessSpec
	runRoot             string
	fixtureRoot         string
	now                 func() time.Time
	leaseTTL            time.Duration
	jobs                *jobs.Service
	resources           *resources.Store
	identities          *identities.Service
	otpProvider         OTPProvider
	challengeProvider   ChallengeProvider
	secretResolver      secrets.Resolver
	proxyManager        *proxyruntime.Manager
}

var errExecutionConfigMissing = errors.New("pipeline execution configuration is missing")

func NewRunner(databaseHandle *sql.DB, options Options) (*Runner, error) {
	if databaseHandle == nil || options.Supervisor == nil {
		return nil, fmt.Errorf("pipeline database and worker supervisor are required")
	}
	if !filepath.IsAbs(options.RunRoot) || !filepath.IsAbs(options.FixtureRoot) {
		return nil, fmt.Errorf("pipeline run and fixture roots must be absolute")
	}
	if err := os.MkdirAll(options.RunRoot, 0o700); err != nil {
		return nil, fmt.Errorf("create pipeline run root: %w", err)
	}
	if err := os.Chmod(options.RunRoot, 0o700); err != nil {
		return nil, fmt.Errorf("restrict pipeline run root: %w", err)
	}
	fixtureInfo, err := os.Stat(options.FixtureRoot)
	if err != nil || !fixtureInfo.IsDir() {
		return nil, fmt.Errorf("pipeline fixture root must be an existing directory")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	leaseTTL := options.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = 5 * time.Minute
	}
	runner := &Runner{
		database:            databaseHandle,
		supervisor:          options.Supervisor,
		compatibilityWorker: options.CompatibilityWorker,
		githubWorker:        options.GitHubWorker,
		runRoot:             options.RunRoot,
		fixtureRoot:         options.FixtureRoot,
		now:                 now,
		leaseTTL:            leaseTTL,
		jobs:                jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: now}),
		resources:           resources.NewStore(databaseHandle, resources.StoreOptions{Now: now}),
		identities:          identities.NewService(databaseHandle, identities.ServiceOptions{Now: now}),
		otpProvider:         options.OTPProvider,
		challengeProvider:   options.ChallengeProvider,
		secretResolver:      options.SecretResolver,
		proxyManager:        options.ProxyManager,
	}
	if runner.proxyManager == nil && runner.secretResolver != nil {
		manager, err := proxyruntime.NewManager(databaseHandle, proxyruntime.ManagerOptions{
			Now: now, Resolver: runner.secretResolver,
			SecretRoot: filepath.Join(options.RunRoot, "proxy-secrets"),
		})
		if err != nil {
			return nil, fmt.Errorf("create pipeline proxy manager: %w", err)
		}
		runner.proxyManager = manager
	}
	if runner.otpProvider == nil && options.EnableLiveOTP {
		if runner.secretResolver == nil {
			return nil, fmt.Errorf("live compatibility OTP requires secret resolution")
		}
		provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
			Process: runner.compatibilityWorker, Dispatch: runner.dispatch,
			Claims: runner.resources, Now: runner.now,
		})
		if err != nil {
			return nil, err
		}
		runner.otpProvider = provider
	}
	if runner.challengeProvider == nil && options.EnableLiveChallenge {
		if runner.secretResolver == nil {
			return nil, fmt.Errorf("live challenge providers require secret resolution")
		}
		provider, err := newConfiguredChallengeProvider(configuredChallengeProviderOptions{
			Process: runner.compatibilityWorker, Dispatch: runner.dispatch,
			Resolver: runner.secretResolver, Now: runner.now,
		})
		if err != nil {
			return nil, err
		}
		runner.challengeProvider = provider
	}
	return runner, nil
}

func (runner *Runner) dispatch(
	ctx context.Context,
	input workers.DispatchInput,
) (contracts.JobResult, error) {
	var eventMutex sync.Mutex
	var eventErr error
	result, err := runner.supervisor.Dispatch(ctx, input, func(event contracts.JobEvent) {
		eventMutex.Lock()
		defer eventMutex.Unlock()
		if eventErr != nil {
			return
		}
		payload := map[string]any{"workerSequence": event.Sequence}
		if event.Progress != nil {
			payload["progress"] = event.Progress
		}
		if len(event.Artifacts) != 0 {
			payload["artifacts"] = event.Artifacts
		}
		_, eventErr = runner.jobs.RecordEvent(ctx, jobs.RecordEventInput{
			JobID:     event.JobID,
			AttemptID: event.AttemptID,
			Stage:     event.Stage,
			Timestamp: event.Timestamp,
			Severity:  jobs.EventSeverity(event.Severity),
			Category:  workflow.ErrorCategory(event.Category),
			Message:   event.Message,
			Payload:   payload,
		})
	})
	eventMutex.Lock()
	recordErr := eventErr
	eventMutex.Unlock()
	if recordErr != nil {
		return contracts.JobResult{}, fmt.Errorf("persist worker event: %w", recordErr)
	}
	return result, err
}

func (runner *Runner) Run(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
) (daemon.AcquisitionResult, error) {
	if job.ID == "" || attempt.ID == "" || attempt.JobID != job.ID {
		return daemon.AcquisitionResult{}, fmt.Errorf("pipeline job and attempt provenance are required")
	}
	switch {
	case job.Protocol == "mail-register" && job.JobType == "site.register":
		return runner.runMailRegister(ctx, job, attempt)
	case job.Protocol == "gh-session" && job.JobType == "github.session.produce":
		return runner.runGitHubSessionProduction(ctx, job, attempt)
	case job.Protocol == "gh-session" && job.JobType == "github.session.verify":
		return runner.runGitHubSessionVerification(ctx, job, attempt)
	case job.Protocol == "gh-session" && job.JobType == "github.session.refresh":
		return runner.runGitHubSessionRefresh(ctx, job, attempt)
	case job.Protocol == "gh-session" && job.JobType == "site.oauth.consume":
		return runner.runGitHubOAuthConsumption(ctx, job, attempt)
	default:
		return daemon.AcquisitionResult{}, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "pipeline execution capability is not installed",
		}
	}
}

func resourceApplyFailure(err error) error {
	if errors.Is(err, resources.ErrCreateConflict) {
		return &workflow.TypedError{
			Category: workflow.ErrorFatal,
			Message:  "worker resource conflicts with persisted state",
		}
	}
	return err
}

func (runner *Runner) stageDirectory(jobID, attemptID, stage string) (string, error) {
	for _, segment := range []string{jobID, attemptID, stage} {
		if segment == "" || segment == "." || segment == ".." || strings.ContainsAny(segment, "/\\\x00") {
			return "", fmt.Errorf("pipeline run path segment is invalid")
		}
	}
	directory := filepath.Join(runner.runRoot, jobID, attemptID, stage)
	relative, err := filepath.Rel(runner.runRoot, directory)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("pipeline stage directory escapes run root")
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return "", fmt.Errorf("create pipeline stage directory: %w", err)
	}
	if err := os.Chmod(directory, 0o700); err != nil {
		return "", fmt.Errorf("restrict pipeline stage directory: %w", err)
	}
	return directory, nil
}

func decodeJobConfig(job jobs.Job, field string, target any) error {
	var snapshot struct {
		Config map[string]json.RawMessage `json:"config"`
	}
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &snapshot); err != nil {
		return fmt.Errorf("decode pipeline job snapshot: %w", err)
	}
	raw, exists := snapshot.Config[field]
	if !exists {
		return fmt.Errorf("%w for %q", errExecutionConfigMissing, field)
	}
	if err := json.Unmarshal(raw, target); err != nil {
		return fmt.Errorf("decode pipeline %s configuration: %w", field, err)
	}
	return nil
}
