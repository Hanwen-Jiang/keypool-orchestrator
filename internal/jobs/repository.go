package jobs

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var (
	ErrIdempotencyConflict  = errors.New("job idempotency conflict")
	ErrStateConflict        = errors.New("job state conflict")
	ErrActiveAttempt        = errors.New("job already has an active attempt")
	ErrAttemptStateConflict = errors.New("attempt state conflict")
	ErrCheckpointConflict   = errors.New("job checkpoint conflict")
	ErrLeaseUnavailable     = errors.New("resource lease unavailable")
	ErrLeaseNotOwned        = errors.New("resource lease is not owned by attempt")
)

type Job struct {
	ID                 string
	IdempotencyKey     string
	Protocol           string
	JobType            string
	ProfileRevisionID  string
	State              workflow.State
	ResolvedConfigJSON string
	CheckpointJSON     string
	CreatedAt          string
	UpdatedAt          string
}

type AttemptState string

const (
	AttemptStatePending     AttemptState = "pending"
	AttemptStateRunning     AttemptState = "running"
	AttemptStatePaused      AttemptState = "paused"
	AttemptStateInterrupted AttemptState = "interrupted"
	AttemptStateSucceeded   AttemptState = "succeeded"
	AttemptStateFailed      AttemptState = "failed"
	AttemptStateCancelled   AttemptState = "cancelled"
)

func (state AttemptState) Valid() bool {
	switch state {
	case AttemptStatePending,
		AttemptStateRunning,
		AttemptStatePaused,
		AttemptStateInterrupted,
		AttemptStateSucceeded,
		AttemptStateFailed,
		AttemptStateCancelled:
		return true
	default:
		return false
	}
}

func (state AttemptState) terminal() bool {
	return state == AttemptStateInterrupted ||
		state == AttemptStateSucceeded ||
		state == AttemptStateFailed ||
		state == AttemptStateCancelled
}

type Attempt struct {
	ID            string
	JobID         string
	Number        int
	State         AttemptState
	ErrorCategory workflow.ErrorCategory
	ErrorJSON     string
	CreatedAt     string
	StartedAt     string
	FinishedAt    string
}

type EventSeverity string

const (
	EventSeverityDebug EventSeverity = "debug"
	EventSeverityInfo  EventSeverity = "info"
	EventSeverityWarn  EventSeverity = "warn"
	EventSeverityError EventSeverity = "error"
)

func (severity EventSeverity) valid() bool {
	return severity == EventSeverityDebug ||
		severity == EventSeverityInfo ||
		severity == EventSeverityWarn ||
		severity == EventSeverityError
}

type Event struct {
	ID          int64
	JobID       string
	AttemptID   string
	Sequence    int
	Stage       string
	Timestamp   string
	Severity    EventSeverity
	Category    workflow.ErrorCategory
	Message     string
	PayloadJSON string
}

type Lease struct {
	ID             string
	ResourceType   string
	ResourceID     string
	OwnerJobID     string
	OwnerAttemptID string
	ExpiresAt      string
	HeartbeatAt    string
	ReleasedAt     string
	ReleaseReason  string
	MetadataJSON   string
	CreatedAt      string
	UpdatedAt      string
}

type CreateJobInput struct {
	IdempotencyKey    string
	Protocol          string
	JobType           string
	ProfileRevisionID string
	ResolvedConfig    map[string]any
}

type TransitionInput struct {
	JobID     string
	AttemptID string
	Expected  workflow.State
	Target    workflow.State
	Stage     string
	Severity  EventSeverity
	Category  workflow.ErrorCategory
	Message   string
	Payload   map[string]any
}

type RecordEventInput struct {
	JobID     string
	AttemptID string
	Stage     string
	Timestamp time.Time
	Severity  EventSeverity
	Category  workflow.ErrorCategory
	Message   string
	Payload   map[string]any
}

type ApplyCheckpointRepairInput struct {
	JobID                  string
	AttemptID              string
	ExpectedCheckpointJSON string
	ExpectedRunConfig      map[string]any
	ProfileRevisionID      string
	RunConfig              map[string]any
	Mode                   string
	OptionRevisionSHA256   string
	Stage                  string
	Message                string
}

type AcquireLeaseInput struct {
	ID             string
	ResourceType   string
	ResourceID     string
	OwnerJobID     string
	OwnerAttemptID string
	TTL            time.Duration
	Metadata       map[string]any
}

type RecoverySummary struct {
	InterruptedAttempts int64
	ReleasedLeases      int64
	ResetJobs           int64
}

type Repository struct {
	database *sql.DB
}

func NewRepository(databaseHandle *sql.DB) *Repository {
	return &Repository{database: databaseHandle}
}

type rowScanner interface {
	Scan(...any) error
}

func scanJob(row rowScanner, job *Job) error {
	var state string
	var checkpointJSON sql.NullString
	if err := row.Scan(
		&job.ID,
		&job.IdempotencyKey,
		&job.Protocol,
		&job.JobType,
		&job.ProfileRevisionID,
		&state,
		&job.ResolvedConfigJSON,
		&checkpointJSON,
		&job.CreatedAt,
		&job.UpdatedAt,
	); err != nil {
		return err
	}
	job.State = workflow.State(state)
	job.CheckpointJSON = checkpointJSON.String
	return nil
}

func scanAttempt(row rowScanner, attempt *Attempt) error {
	var category, errorJSON, startedAt, finishedAt sql.NullString
	var state string
	if err := row.Scan(
		&attempt.ID,
		&attempt.JobID,
		&attempt.Number,
		&state,
		&category,
		&errorJSON,
		&attempt.CreatedAt,
		&startedAt,
		&finishedAt,
	); err != nil {
		return err
	}
	attempt.State = AttemptState(state)
	attempt.ErrorCategory = workflow.ErrorCategory(category.String)
	attempt.ErrorJSON = errorJSON.String
	attempt.StartedAt = startedAt.String
	attempt.FinishedAt = finishedAt.String
	return nil
}

func scanLease(row rowScanner, lease *Lease) error {
	var heartbeatAt, releasedAt, releaseReason, updatedAt sql.NullString
	if err := row.Scan(
		&lease.ID,
		&lease.ResourceType,
		&lease.ResourceID,
		&lease.OwnerJobID,
		&lease.OwnerAttemptID,
		&lease.ExpiresAt,
		&heartbeatAt,
		&releasedAt,
		&releaseReason,
		&lease.MetadataJSON,
		&lease.CreatedAt,
		&updatedAt,
	); err != nil {
		return err
	}
	lease.HeartbeatAt = heartbeatAt.String
	lease.ReleasedAt = releasedAt.String
	lease.ReleaseReason = releaseReason.String
	lease.UpdatedAt = updatedAt.String
	return nil
}

func canonicalObject(value map[string]any) (string, error) {
	if value == nil {
		value = map[string]any{}
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode JSON object: %w", err)
	}
	return string(encoded), nil
}

func validSHA256(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}
