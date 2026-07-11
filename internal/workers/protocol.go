package workers

import (
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

const (
	ProtocolV1 = "keypool.worker/v1"

	MethodInitialize   = "initialize"
	MethodHealth       = "health"
	MethodCapabilities = "capabilities"
	MethodExecute      = "execute"
	MethodCancel       = "cancel"

	NotificationEvent  = "event"
	NotificationResult = "result"
)

type ControllerInfo struct {
	ID      string `json:"id"`
	Version string `json:"version"`
}

type InitializeParams struct {
	ProtocolVersions []string       `json:"protocolVersions"`
	Controller       ControllerInfo `json:"controller"`
	MaxFrameBytes    int            `json:"maxFrameBytes"`
}

type InitializeResult struct {
	ProtocolVersion string                   `json:"protocolVersion"`
	Manifest        contracts.WorkerManifest `json:"manifest"`
}

type ExecuteAck struct {
	Accepted bool `json:"accepted"`
}

type CancelParams struct {
	AttemptID string `json:"attemptId"`
	Reason    string `json:"reason,omitempty"`
}

type CancelResult struct {
	Accepted bool `json:"accepted"`
}

type HealthResult struct {
	Status    string         `json:"status"`
	CheckedAt time.Time      `json:"checkedAt"`
	Details   map[string]any `json:"details,omitempty"`
}

type CapabilitiesResult struct {
	Capabilities []contracts.WorkerCapability    `json:"capabilities"`
	TaskSchemas  map[string]contracts.TaskSchema `json:"taskSchemas"`
}
