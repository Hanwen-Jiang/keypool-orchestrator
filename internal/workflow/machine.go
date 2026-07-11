package workflow

import (
	"errors"
	"fmt"
)

var ErrInvalidTransition = errors.New("invalid workflow transition")

type Machine struct {
	transitions map[State]map[State]struct{}
}

func NewMachine() Machine {
	transitions := map[State][]State{
		StateQueued: {
			StatePreflight,
		},
		StatePreflight: {
			StateWaitingResource,
			StateRunning,
			StatePaused,
		},
		StateWaitingResource: {
			StateRunning,
			StatePaused,
		},
		StateRunning: {
			StatePaused,
			StateNormalizing,
			StateSucceeded,
		},
		StatePaused: {
			StatePreflight,
			StateWaitingResource,
			StateRunning,
		},
		StateNormalizing: {
			StateDeliveryPending,
		},
		StateDeliveryPending: {
			StateSucceeded,
		},
	}
	result := make(map[State]map[State]struct{}, len(transitions))
	for from, targets := range transitions {
		result[from] = make(map[State]struct{}, len(targets)+2)
		for _, target := range targets {
			result[from][target] = struct{}{}
		}
		result[from][StateFailed] = struct{}{}
		result[from][StateCancelled] = struct{}{}
	}
	return Machine{transitions: result}
}

func (machine Machine) CanTransition(from, to State) bool {
	if !from.Valid() || !to.Valid() || from == to || from.Terminal() {
		return false
	}
	_, allowed := machine.transitions[from][to]
	return allowed
}

func (machine Machine) Transition(from, to State) (State, error) {
	if !machine.CanTransition(from, to) {
		return from, fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return to, nil
}
