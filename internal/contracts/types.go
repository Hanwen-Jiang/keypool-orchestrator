package contracts

import "time"

type WorkerManifest struct {
	SchemaVersion    string                `json:"schemaVersion"`
	WorkerID         string                `json:"workerId"`
	WorkerVersion    string                `json:"workerVersion"`
	ProtocolVersions []string              `json:"protocolVersions"`
	Capabilities     []WorkerCapability    `json:"capabilities"`
	TaskSchemas      map[string]TaskSchema `json:"taskSchemas"`
	ArtifactTypes    []string              `json:"artifactTypes,omitempty"`
	Health           *WorkerManifestHealth `json:"health,omitempty"`
}

type WorkerCapability struct {
	Name    string   `json:"name"`
	Version string   `json:"version"`
	Modes   []string `json:"modes,omitempty"`
}

type TaskSchema struct {
	Request string `json:"request"`
	Result  string `json:"result"`
}

type WorkerManifestHealth struct {
	Summary      string   `json:"summary,omitempty"`
	Dependencies []string `json:"dependencies,omitempty"`
}

type JobRequest struct {
	SchemaVersion     string            `json:"schemaVersion"`
	ProtocolVersion   string            `json:"protocolVersion"`
	JobID             string            `json:"jobId"`
	AttemptID         string            `json:"attemptId"`
	TraceID           string            `json:"traceId,omitempty"`
	ProfileRevisionID string            `json:"profileRevisionId,omitempty"`
	TaskType          string            `json:"taskType"`
	Deadline          time.Time         `json:"deadline"`
	RunDirectory      string            `json:"runDirectory"`
	Config            map[string]any    `json:"config"`
	TransientSecrets  map[string]string `json:"transientSecrets"`
	Leases            []ResourceLease   `json:"leases"`
}

type ResourceLease struct {
	LeaseID      string         `json:"leaseId"`
	ResourceType string         `json:"resourceType"`
	ResourceID   string         `json:"resourceId"`
	ExpiresAt    time.Time      `json:"expiresAt"`
	Metadata     map[string]any `json:"metadata,omitempty"`
}

type JobEvent struct {
	SchemaVersion string        `json:"schemaVersion"`
	JobID         string        `json:"jobId"`
	AttemptID     string        `json:"attemptId"`
	Sequence      int64         `json:"sequence"`
	Stage         string        `json:"stage"`
	Timestamp     time.Time     `json:"timestamp"`
	Severity      string        `json:"severity"`
	Category      string        `json:"category,omitempty"`
	Message       string        `json:"message"`
	Progress      *Progress     `json:"progress,omitempty"`
	Artifacts     []ArtifactRef `json:"artifacts"`
}

type Progress struct {
	Current int64  `json:"current"`
	Total   int64  `json:"total"`
	Unit    string `json:"unit,omitempty"`
}

type ArtifactRef struct {
	Path      string `json:"path"`
	Kind      string `json:"kind"`
	SHA256    string `json:"sha256"`
	Sensitive bool   `json:"sensitive"`
}

type JobResult struct {
	SchemaVersion   string           `json:"schemaVersion"`
	JobID           string           `json:"jobId"`
	AttemptID       string           `json:"attemptId"`
	Status          string           `json:"status"`
	Outputs         []map[string]any `json:"outputs"`
	ResourceUpdates []ResourceUpdate `json:"resourceUpdates"`
	Diagnostics     Diagnostics      `json:"diagnostics"`
	Retry           RetryAdvice      `json:"retry"`
	Error           *JobError        `json:"error,omitempty"`
}

type ResourceUpdate struct {
	ResourceType string         `json:"resourceType"`
	ResourceID   string         `json:"resourceId"`
	Action       string         `json:"action"`
	State        string         `json:"state"`
	Data         map[string]any `json:"data"`
}

type Diagnostics struct {
	Summary      string         `json:"summary"`
	ArtifactRefs []string       `json:"artifactRefs"`
	Fields       map[string]any `json:"fields,omitempty"`
}

type RetryAdvice struct {
	Recommended      bool   `json:"recommended"`
	Category         string `json:"category,omitempty"`
	DelayMS          int64  `json:"delayMs,omitempty"`
	ResumeCheckpoint string `json:"resumeCheckpoint,omitempty"`
}

type JobError struct {
	Category  string         `json:"category"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable"`
	Details   map[string]any `json:"details,omitempty"`
}
