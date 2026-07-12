package workers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

var (
	ErrWorkerUnavailable = errors.New("worker unavailable before execute acceptance")
	ErrWorkerInterrupted = errors.New("worker interrupted after execute acceptance")
	ErrArtifactPath      = errors.New("worker artifact path escapes run directory")
)

type SupervisorOptions struct {
	Factory                ProcessFactory
	Resolver               secrets.Resolver
	MaxPreAcceptRestarts   int
	InitializationTimeout  time.Duration
	ProcessShutdownTimeout time.Duration
	MaxStderrBytes         int
}

type DispatchInput struct {
	Process          ProcessSpec
	Request          contracts.JobRequest
	SecretReferences map[string]secrets.Reference
}

type Supervisor struct {
	factory                ProcessFactory
	resolver               secrets.Resolver
	maxPreAcceptRestarts   int
	initializationTimeout  time.Duration
	processShutdownTimeout time.Duration
	maxStderrBytes         int
}

func NewSupervisor(options SupervisorOptions) *Supervisor {
	factory := options.Factory
	if factory == nil {
		factory = OSProcessFactory{}
	}
	initializationTimeout := options.InitializationTimeout
	if initializationTimeout <= 0 {
		initializationTimeout = 5 * time.Second
	}
	processShutdownTimeout := options.ProcessShutdownTimeout
	if processShutdownTimeout <= 0 {
		processShutdownTimeout = time.Second
	}
	maxStderrBytes := options.MaxStderrBytes
	if maxStderrBytes <= 0 {
		maxStderrBytes = 64 * 1024
	}
	maxRestarts := options.MaxPreAcceptRestarts
	if maxRestarts < 0 {
		maxRestarts = 0
	}
	return &Supervisor{
		factory:                factory,
		resolver:               options.Resolver,
		maxPreAcceptRestarts:   maxRestarts,
		initializationTimeout:  initializationTimeout,
		processShutdownTimeout: processShutdownTimeout,
		maxStderrBytes:         maxStderrBytes,
	}
}

func (supervisor *Supervisor) Probe(ctx context.Context, spec ProcessSpec) (HealthResult, error) {
	process, err := supervisor.factory.Start(ctx, spec)
	if err != nil {
		return HealthResult{}, err
	}
	waitResult := make(chan error, 1)
	go func() {
		waitResult <- process.Wait()
		close(waitResult)
	}()
	stderr := &limitedBuffer{limit: supervisor.maxStderrBytes}
	stderrDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(stderr, process.Stderr())
		close(stderrDone)
	}()

	client := NewClient(process.Stdout(), process.Stdin())
	probeContext, cancelProbe := context.WithTimeout(ctx, supervisor.initializationTimeout)
	_, err = client.Initialize(probeContext, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	})
	var health HealthResult
	if err == nil {
		health, err = client.Health(probeContext)
	}
	cancelProbe()

	supervisor.finishProcess(process, waitResult)
	<-stderrDone
	if err != nil {
		return HealthResult{}, withStderr(err, stderr.String(), secrets.NewRedactor())
	}
	return health, nil
}

func (supervisor *Supervisor) Dispatch(
	ctx context.Context,
	input DispatchInput,
	onEvent EventHandler,
) (contracts.JobResult, error) {
	request, redactor, forget, err := supervisor.resolveDispatchSecrets(ctx, input)
	if err != nil {
		return contracts.JobResult{}, err
	}
	defer forget()

	for attempt := 0; ; attempt++ {
		result, accepted, dispatchErr := supervisor.dispatchOnce(ctx, input.Process, request, redactor, onEvent)
		if dispatchErr == nil {
			return result, nil
		}
		if accepted {
			return contracts.JobResult{}, fmt.Errorf("%w: %w", ErrWorkerInterrupted, dispatchErr)
		}
		if err := ctx.Err(); err != nil {
			return contracts.JobResult{}, err
		}
		if attempt >= supervisor.maxPreAcceptRestarts {
			return contracts.JobResult{}, fmt.Errorf(
				"%w after %d start(s): %w",
				ErrWorkerUnavailable,
				attempt+1,
				dispatchErr,
			)
		}
	}
}

func (supervisor *Supervisor) dispatchOnce(
	ctx context.Context,
	spec ProcessSpec,
	request contracts.JobRequest,
	redactor secrets.Redactor,
	onEvent EventHandler,
) (contracts.JobResult, bool, error) {
	process, err := supervisor.factory.Start(ctx, spec)
	if err != nil {
		return contracts.JobResult{}, false, err
	}
	waitResult := make(chan error, 1)
	go func() {
		waitResult <- process.Wait()
		close(waitResult)
	}()
	stderr := &limitedBuffer{limit: supervisor.maxStderrBytes}
	stderrDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(stderr, process.Stderr())
		close(stderrDone)
	}()

	client := NewClient(process.Stdout(), process.Stdin())
	initializeContext, cancelInitialize := context.WithTimeout(ctx, supervisor.initializationTimeout)
	initialized, err := client.Initialize(initializeContext, InitializeParams{
		ProtocolVersions: []string{ProtocolV1},
		Controller:       ControllerInfo{ID: "poold", Version: "0.1.0"},
		MaxFrameBytes:    MaxFrameBytes,
	})
	cancelInitialize()
	if err != nil {
		supervisor.finishProcess(process, waitResult)
		<-stderrDone
		return contracts.JobResult{}, false, withStderr(err, stderr.String(), redactor)
	}
	if _, exists := initialized.Manifest.TaskSchemas[request.TaskType]; !exists {
		supervisor.finishProcess(process, waitResult)
		<-stderrDone
		return contracts.JobResult{}, false, withStderr(
			fmt.Errorf("worker %q does not advertise task %q", initialized.Manifest.WorkerID, request.TaskType),
			stderr.String(),
			redactor,
		)
	}

	var eventMutex sync.Mutex
	var eventValidationErr error
	result, executeErr := client.Execute(ctx, request, func(event contracts.JobEvent) {
		eventMutex.Lock()
		defer eventMutex.Unlock()
		if eventValidationErr != nil {
			return
		}
		if err := validateEventArtifactPaths(request.RunDirectory, event); err != nil {
			eventValidationErr = err
			return
		}
		if err := redactJSONStrings(&event, redactor); err != nil {
			eventValidationErr = err
			return
		}
		if onEvent != nil {
			onEvent(event)
		}
	})
	var executionError *ExecutionError
	accepted := errors.As(executeErr, &executionError) && executionError.Accepted
	eventMutex.Lock()
	if eventValidationErr != nil {
		executeErr = eventValidationErr
		accepted = true
	}
	eventMutex.Unlock()
	if executeErr == nil {
		if err := validateResultArtifactPaths(request.RunDirectory, result); err != nil {
			executeErr = err
			accepted = true
		} else if err := redactJSONStrings(&result, redactor); err != nil {
			executeErr = err
			accepted = true
		}
	}

	supervisor.finishProcess(process, waitResult)
	<-stderrDone
	if executeErr != nil {
		return contracts.JobResult{}, accepted, withStderr(executeErr, stderr.String(), redactor)
	}
	return result, true, nil
}

func (supervisor *Supervisor) finishProcess(process Process, waitResult <-chan error) {
	_ = process.Stdin().Close()
	timer := time.NewTimer(supervisor.processShutdownTimeout)
	defer timer.Stop()
	select {
	case <-waitResult:
		return
	case <-timer.C:
		_ = process.Kill()
	}
	select {
	case <-waitResult:
	case <-time.After(supervisor.processShutdownTimeout):
	}
}

func withStderr(err error, stderr string, redactor secrets.Redactor) error {
	message := redactor.RedactString(err.Error())
	sanitizedStderr := redactor.RedactString(stderr)
	if sanitizedStderr != "" {
		message += "; stderr: " + sanitizedStderr
	}
	return &sanitizedProcessError{message: message, cause: err}
}

type sanitizedProcessError struct {
	message string
	cause   error
}

func (processError *sanitizedProcessError) Error() string { return processError.message }
func (processError *sanitizedProcessError) Unwrap() error { return processError.cause }

type limitedBuffer struct {
	mutex     sync.Mutex
	buffer    bytes.Buffer
	limit     int
	truncated bool
}

func (buffer *limitedBuffer) Write(value []byte) (int, error) {
	buffer.mutex.Lock()
	defer buffer.mutex.Unlock()
	originalLength := len(value)
	remaining := buffer.limit - buffer.buffer.Len()
	if remaining > 0 {
		if len(value) > remaining {
			value = value[:remaining]
		}
		_, _ = buffer.buffer.Write(value)
	}
	if originalLength > remaining {
		buffer.truncated = true
	}
	return originalLength, nil
}

func (buffer *limitedBuffer) String() string {
	buffer.mutex.Lock()
	defer buffer.mutex.Unlock()
	result := buffer.buffer.String()
	if buffer.truncated {
		result += "\n[TRUNCATED]"
	}
	return result
}
