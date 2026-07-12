package pipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestWorkerFailurePreservesTypedCategoryAndSafeFields(t *testing.T) {
	result := contracts.JobResult{
		Status: "failed",
		Retry: contracts.RetryAdvice{
			Recommended:      false,
			ResumeCheckpoint: "github.challenge",
		},
		Error: &contracts.JobError{
			Category: string(workflow.ErrorManualRequired),
			Message:  "GitHub challenge requires operator action",
			Details: map[string]any{
				"field": "registration", "code": "github_challenge",
				"untrusted": "must not survive",
			},
		},
	}
	err := requireSucceeded(result)
	var failure *workflow.TypedError
	if !errors.As(err, &failure) {
		t.Fatalf("worker failure type=%T error=%v", err, err)
	}
	if failure.Category != workflow.ErrorManualRequired ||
		failure.Message != "GitHub challenge requires operator action" ||
		failure.Field != "registration" || failure.ReasonCode != "github_challenge" ||
		failure.Checkpoint != "github.challenge" || errors.Is(err, context.Canceled) {
		t.Fatalf("typed worker failure=%#v", failure)
	}
	if failure.Cause != nil || failure.Error() == "must not survive" {
		t.Fatalf("typed worker failure retained uncontrolled detail=%#v", failure)
	}
}

func TestWorkerFailureMapsEveryProtocolCategoryAndCancellation(t *testing.T) {
	for _, category := range []workflow.ErrorCategory{
		workflow.ErrorTransientNetwork,
		workflow.ErrorInvalidConfig,
		workflow.ErrorUnsupportedCapability,
		workflow.ErrorFatal,
	} {
		t.Run(string(category), func(t *testing.T) {
			err := requireSucceeded(contracts.JobResult{
				Status: "failed",
				Error: &contracts.JobError{
					Category: string(category), Message: "fixed worker failure",
				},
			})
			var failure *workflow.TypedError
			if !errors.As(err, &failure) || failure.Category != category ||
				failure.Message != "fixed worker failure" {
				t.Fatalf("worker category %s error=%#v", category, err)
			}
		})
	}
	if err := requireSucceeded(contracts.JobResult{Status: "cancelled"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled worker result error=%v", err)
	}
}

func TestMalformedWorkerFailureBecomesFixedFatalTypedError(t *testing.T) {
	for _, result := range []contracts.JobResult{
		{
			Status: "failed",
			Error: &contracts.JobError{
				Category: string(workflow.ErrorManualRequired), Message: "missing checkpoint",
			},
		},
		{
			Status: "failed",
			Error:  &contracts.JobError{Category: "unknown", Message: "unknown category"},
		},
		{Status: "unexpected"},
		{
			Status: "succeeded",
			Error:  &contracts.JobError{Category: string(workflow.ErrorFatal), Message: "hidden failure"},
		},
		{
			Status: "failed",
			Retry:  contracts.RetryAdvice{Recommended: true},
			Error: &contracts.JobError{
				Category: string(workflow.ErrorInvalidConfig), Message: "retry mismatch", Retryable: true,
			},
		},
		{
			Status: "succeeded",
			Retry:  contracts.RetryAdvice{DelayMS: 100},
		},
		{
			Status: "failed",
			Retry: contracts.RetryAdvice{
				DelayMS: 100,
			},
			Error: &contracts.JobError{
				Category: string(workflow.ErrorFatal), Message: "non-retry delay",
			},
		},
		{
			Status: "failed",
			Retry: contracts.RetryAdvice{
				ResumeCheckpoint: "github.challenge",
			},
			Error: &contracts.JobError{
				Category: string(workflow.ErrorInvalidConfig), Message: "non-resumable checkpoint",
			},
		},
	} {
		err := requireSucceeded(result)
		var failure *workflow.TypedError
		if !errors.As(err, &failure) || failure.Category != workflow.ErrorFatal ||
			failure.Message != "worker returned invalid failure metadata" {
			t.Fatalf("malformed worker result error=%#v", err)
		}
	}
}
