package workflow

import (
	"errors"
	"fmt"
)

type ErrorCategory string

const (
	ErrorTransientNetwork      ErrorCategory = "transient_network"
	ErrorStaleRemoteConfig     ErrorCategory = "stale_remote_config"
	ErrorInvalidConfig         ErrorCategory = "invalid_config"
	ErrorUnsupportedCapability ErrorCategory = "unsupported_capability"
	ErrorManualRequired        ErrorCategory = "manual_required"
	ErrorFatal                 ErrorCategory = "fatal"
)

func (category ErrorCategory) Valid() bool {
	switch category {
	case ErrorTransientNetwork,
		ErrorStaleRemoteConfig,
		ErrorInvalidConfig,
		ErrorUnsupportedCapability,
		ErrorManualRequired,
		ErrorFatal:
		return true
	default:
		return false
	}
}

type TypedError struct {
	Category   ErrorCategory
	Message    string
	Field      string
	Checkpoint string
	Cause      error
}

func (failure *TypedError) Error() string {
	if failure == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s: %s", failure.Category, failure.Message)
}

func (failure *TypedError) Unwrap() error {
	if failure == nil {
		return nil
	}
	return failure.Cause
}

func (failure *TypedError) validate() error {
	if failure == nil {
		return fmt.Errorf("typed workflow error is required")
	}
	if !failure.Category.Valid() || failure.Message == "" {
		return fmt.Errorf("typed workflow error category and message are required")
	}
	if (failure.Category == ErrorStaleRemoteConfig || failure.Category == ErrorManualRequired) && failure.Checkpoint == "" {
		return fmt.Errorf("%s error requires a resumable checkpoint", failure.Category)
	}
	return nil
}

type ErrorAction string

const (
	ErrorActionRetry ErrorAction = "retry"
	ErrorActionPause ErrorAction = "pause"
	ErrorActionFail  ErrorAction = "fail"
)

type ErrorDecision struct {
	Category      ErrorCategory
	Action        ErrorAction
	NextState     State
	RefreshRemote bool
	Checkpoint    string
}

type ErrorPolicy struct {
	MaxTransientAttempts int
}

func (policy ErrorPolicy) Decide(err error, attemptNumber int) (ErrorDecision, error) {
	if attemptNumber < 1 {
		return ErrorDecision{}, fmt.Errorf("attempt number must be positive")
	}
	var failure *TypedError
	if !errors.As(err, &failure) {
		return ErrorDecision{}, fmt.Errorf("workflow error must use a typed category")
	}
	if err := failure.validate(); err != nil {
		return ErrorDecision{}, err
	}
	decision := ErrorDecision{Category: failure.Category}
	switch failure.Category {
	case ErrorTransientNetwork:
		maximum := policy.MaxTransientAttempts
		if maximum <= 0 {
			maximum = 1
		}
		if attemptNumber < maximum {
			decision.Action = ErrorActionRetry
			decision.NextState = StateRunning
		} else {
			decision.Action = ErrorActionFail
			decision.NextState = StateFailed
		}
	case ErrorStaleRemoteConfig:
		decision.Action = ErrorActionPause
		decision.NextState = StatePaused
		decision.RefreshRemote = true
		decision.Checkpoint = failure.Checkpoint
	case ErrorManualRequired:
		decision.Action = ErrorActionPause
		decision.NextState = StatePaused
		decision.Checkpoint = failure.Checkpoint
	case ErrorInvalidConfig, ErrorUnsupportedCapability, ErrorFatal:
		decision.Action = ErrorActionFail
		decision.NextState = StateFailed
	}
	return decision, nil
}
