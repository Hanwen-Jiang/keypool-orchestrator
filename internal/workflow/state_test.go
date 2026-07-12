package workflow

import (
	"errors"
	"testing"
)

func TestMachineAllowsOnlyDocumentedTransitions(t *testing.T) {
	machine := NewMachine()
	allowed := [][2]State{
		{StateQueued, StatePreflight},
		{StateQueued, StateCancelled},
		{StatePreflight, StateWaitingResource},
		{StatePreflight, StateRunning},
		{StateWaitingResource, StateRunning},
		{StateRunning, StatePaused},
		{StateRunning, StateNormalizing},
		{StateRunning, StateSucceeded},
		{StatePaused, StatePreflight},
		{StatePaused, StateWaitingResource},
		{StatePaused, StateRunning},
		{StateNormalizing, StateDeliveryPending},
		{StateDeliveryPending, StateSucceeded},
	}
	for _, transition := range allowed {
		t.Run(string(transition[0])+"_to_"+string(transition[1]), func(t *testing.T) {
			got, err := machine.Transition(transition[0], transition[1])
			if err != nil || got != transition[1] {
				t.Fatalf("transition %s -> %s: state=%s error=%v", transition[0], transition[1], got, err)
			}
		})
	}

	denied := [][2]State{
		{StateQueued, StateSucceeded},
		{StatePreflight, StateDeliveryPending},
		{StateWaitingResource, StateNormalizing},
		{StateNormalizing, StateRunning},
		{StateSucceeded, StateQueued},
		{StateFailed, StateRunning},
		{StateCancelled, StateRunning},
		{StateRunning, StateRunning},
	}
	for _, transition := range denied {
		t.Run("deny_"+string(transition[0])+"_to_"+string(transition[1]), func(t *testing.T) {
			_, err := machine.Transition(transition[0], transition[1])
			if !errors.Is(err, ErrInvalidTransition) {
				t.Fatalf("transition %s -> %s error=%v want ErrInvalidTransition", transition[0], transition[1], err)
			}
		})
	}
}

func TestStatesExposeTerminalAndResumableSemantics(t *testing.T) {
	for _, state := range []State{StateSucceeded, StateFailed, StateCancelled} {
		if !state.Terminal() || state.Resumable() {
			t.Fatalf("terminal state %s has wrong semantics", state)
		}
	}
	if StatePaused.Terminal() || !StatePaused.Resumable() {
		t.Fatalf("paused state has wrong semantics")
	}
	for _, state := range []State{StateQueued, StatePreflight, StateWaitingResource, StateRunning, StateNormalizing, StateDeliveryPending} {
		if state.Terminal() || state.Resumable() {
			t.Fatalf("active state %s has wrong semantics", state)
		}
	}
	if State("unknown").Valid() {
		t.Fatal("unknown state was valid")
	}
}

func TestErrorPolicyMapsTypedFailuresToExplicitActions(t *testing.T) {
	policy := ErrorPolicy{MaxTransientAttempts: 3}
	tests := []struct {
		name       string
		failure    *TypedError
		attempt    int
		action     ErrorAction
		nextState  State
		refresh    bool
		checkpoint string
	}{
		{
			name:      "transient retry",
			failure:   &TypedError{Category: ErrorTransientNetwork, Message: "fixture timeout"},
			attempt:   1,
			action:    ErrorActionRetry,
			nextState: StateRunning,
		},
		{
			name:      "transient exhausted",
			failure:   &TypedError{Category: ErrorTransientNetwork, Message: "fixture timeout"},
			attempt:   3,
			action:    ErrorActionFail,
			nextState: StateFailed,
		},
		{
			name:       "stale remote config",
			failure:    &TypedError{Category: ErrorStaleRemoteConfig, Message: "group removed", Checkpoint: "sinks.panel.groups"},
			attempt:    1,
			action:     ErrorActionPause,
			nextState:  StatePaused,
			refresh:    true,
			checkpoint: "sinks.panel.groups",
		},
		{
			name:      "invalid config",
			failure:   &TypedError{Category: ErrorInvalidConfig, Message: "invalid field", Field: "mail.timeout"},
			attempt:   1,
			action:    ErrorActionFail,
			nextState: StateFailed,
		},
		{
			name:      "unsupported capability",
			failure:   &TypedError{Category: ErrorUnsupportedCapability, Message: "unsupported fixture"},
			attempt:   1,
			action:    ErrorActionFail,
			nextState: StateFailed,
		},
		{
			name:       "manual required",
			failure:    &TypedError{Category: ErrorManualRequired, Message: "manual fixture", Checkpoint: "challenge.manual"},
			attempt:    1,
			action:     ErrorActionPause,
			nextState:  StatePaused,
			checkpoint: "challenge.manual",
		},
		{
			name:      "fatal",
			failure:   &TypedError{Category: ErrorFatal, Message: "fixture fatal"},
			attempt:   1,
			action:    ErrorActionFail,
			nextState: StateFailed,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			decision, err := policy.Decide(test.failure, test.attempt)
			if err != nil {
				t.Fatalf("decide error policy: %v", err)
			}
			if decision.Action != test.action || decision.NextState != test.nextState || decision.RefreshRemote != test.refresh || decision.Checkpoint != test.checkpoint {
				t.Fatalf("decision=%#v", decision)
			}
		})
	}
}

func TestErrorPolicyRequiresPauseCheckpointAndRejectsUnknownCategory(t *testing.T) {
	policy := ErrorPolicy{MaxTransientAttempts: 3}
	for _, failure := range []*TypedError{
		{Category: ErrorStaleRemoteConfig, Message: "missing checkpoint"},
		{Category: ErrorManualRequired, Message: "missing checkpoint"},
		{Category: ErrorInvalidConfig, Message: "unexpected checkpoint", Checkpoint: "invalid.config"},
		{Category: ErrorCategory("unknown"), Message: "unknown category"},
	} {
		if _, err := policy.Decide(failure, 1); err == nil {
			t.Fatalf("invalid typed error %#v was accepted", failure)
		}
	}
}
