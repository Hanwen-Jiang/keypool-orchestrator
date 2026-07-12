package resources

import (
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
)

type Resource struct {
	ID                string
	Type              string
	State             string
	Data              map[string]any
	MaterialRef       string
	SourceJobID       string
	SourceAttemptID   string
	ProfileRevisionID string
	CreatedAt         string
	UpdatedAt         string
	QuarantinedAt     string
	ReleasedAt        string
}

type ApplyInput struct {
	JobID             string
	AttemptID         string
	ProfileRevisionID string
	RunDirectory      string
	Updates           []contracts.ResourceUpdate
}

type LeaseUsableInput struct {
	ResourceType   string
	OwnerJobID     string
	OwnerAttemptID string
	TTL            time.Duration
	Metadata       map[string]any
}

type LeaseExactInput struct {
	ResourceType   string
	ResourceID     string
	OwnerJobID     string
	OwnerAttemptID string
	TTL            time.Duration
	Metadata       map[string]any
	AllowedStates  []string
}

type LeasedResource struct {
	Resource Resource
	Lease    jobs.Lease
}
