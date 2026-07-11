package workflow

type State string

const (
	StateQueued          State = "queued"
	StatePreflight       State = "preflight"
	StateWaitingResource State = "waiting_resource"
	StateRunning         State = "running"
	StatePaused          State = "paused"
	StateNormalizing     State = "normalizing"
	StateDeliveryPending State = "delivery_pending"
	StateSucceeded       State = "succeeded"
	StateFailed          State = "failed"
	StateCancelled       State = "cancelled"
)

func (state State) Valid() bool {
	switch state {
	case StateQueued,
		StatePreflight,
		StateWaitingResource,
		StateRunning,
		StatePaused,
		StateNormalizing,
		StateDeliveryPending,
		StateSucceeded,
		StateFailed,
		StateCancelled:
		return true
	default:
		return false
	}
}

func (state State) Terminal() bool {
	return state == StateSucceeded || state == StateFailed || state == StateCancelled
}

func (state State) Resumable() bool {
	return state == StatePaused
}
