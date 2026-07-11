package sinks

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var (
	ErrOutboxIdempotencyConflict = errors.New("outbox idempotency conflict")
	ErrDeliveryFailed            = errors.New("sink delivery failed")
	ErrDeliveryNotDue            = errors.New("sink delivery is not due")
	ErrDeliveryBusy              = errors.New("sink delivery is already claimed")
)

type DeliveryState string

const (
	DeliveryStatePending    DeliveryState = "pending"
	DeliveryStateDelivering DeliveryState = "delivering"
	DeliveryStateRetryWait  DeliveryState = "retry_wait"
	DeliveryStateDelivered  DeliveryState = "delivered"
	DeliveryStateDead       DeliveryState = "dead"
)

type CredentialRecord struct {
	ID                string
	DedupeKey         string
	SiteID            string
	Protocol          string
	Platform          string
	APIBaseURL        string
	SecretRef         string
	Payload           map[string]any
	SourceIdentityRef string
	SourceJobID       string
	SourceAttemptID   string
	ProfileRevisionID string
	CreatedAt         string
}

type DeliveryInput struct {
	ID             string
	SinkID         string
	Mapping        map[string]any
	IdempotencyKey string
}

type Delivery struct {
	ID                string
	CredentialID      string
	SinkID            string
	Mapping           map[string]any
	IdempotencyKey    string
	State             DeliveryState
	AttemptCount      int
	NextAttemptAt     string
	LastErrorCategory workflow.ErrorCategory
	LastErrorJSON     string
	CreatedAt         string
	UpdatedAt         string
	DeliveredAt       string
	Credential        CredentialRecord
}

type Sink interface {
	LookupByIdempotencyKey(context.Context, string) (bool, error)
	UpsertCredential(context.Context, Delivery) error
}

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func loadCredential(ctx context.Context, queryer queryRower, credentialID string) (CredentialRecord, error) {
	return loadCredentialWhere(ctx, queryer, "id = ?", credentialID)
}

func loadCredentialByDedupeKey(ctx context.Context, queryer queryRower, dedupeKey string) (CredentialRecord, error) {
	return loadCredentialWhere(ctx, queryer, "dedupe_key = ?", dedupeKey)
}

func loadCredentialWhere(ctx context.Context, queryer queryRower, predicate string, value any) (CredentialRecord, error) {
	var credential CredentialRecord
	var payloadJSON string
	var sourceJobID, sourceAttemptID, profileRevisionID sql.NullString
	query := `
		SELECT id, dedupe_key, site_id, protocol, platform, api_base_url, secret_ref,
		       payload_json, source_identity_ref, source_job_id, source_attempt_id,
		       profile_revision_id, created_at
		FROM credentials
		WHERE ` + predicate
	if err := queryer.QueryRowContext(ctx, query, value).Scan(
		&credential.ID,
		&credential.DedupeKey,
		&credential.SiteID,
		&credential.Protocol,
		&credential.Platform,
		&credential.APIBaseURL,
		&credential.SecretRef,
		&payloadJSON,
		&credential.SourceIdentityRef,
		&sourceJobID,
		&sourceAttemptID,
		&profileRevisionID,
		&credential.CreatedAt,
	); err != nil {
		return CredentialRecord{}, fmt.Errorf("load credential: %w", err)
	}
	if err := json.Unmarshal([]byte(payloadJSON), &credential.Payload); err != nil {
		return CredentialRecord{}, fmt.Errorf("decode credential payload: %w", err)
	}
	credential.SourceJobID = sourceJobID.String
	credential.SourceAttemptID = sourceAttemptID.String
	credential.ProfileRevisionID = profileRevisionID.String
	return credential, nil
}

func loadDelivery(ctx context.Context, queryer queryRower, deliveryID string) (Delivery, error) {
	return loadDeliveryWhere(ctx, queryer, "id = ?", deliveryID)
}

func loadDeliveryByIdempotencyKey(ctx context.Context, queryer queryRower, key string) (Delivery, error) {
	return loadDeliveryWhere(ctx, queryer, "idempotency_key = ?", key)
}

func loadDeliveryWhere(ctx context.Context, queryer queryRower, predicate string, value any) (Delivery, error) {
	var delivery Delivery
	var mappingJSON, state string
	var nextAttemptAt, lastCategory, lastErrorJSON, deliveredAt sql.NullString
	query := `
		SELECT id, credential_id, sink_id, mapping_json, idempotency_key, state,
		       attempt_count, next_attempt_at, last_error_category, last_error_json,
		       created_at, updated_at, delivered_at
		FROM sink_deliveries
		WHERE ` + predicate
	if err := queryer.QueryRowContext(ctx, query, value).Scan(
		&delivery.ID,
		&delivery.CredentialID,
		&delivery.SinkID,
		&mappingJSON,
		&delivery.IdempotencyKey,
		&state,
		&delivery.AttemptCount,
		&nextAttemptAt,
		&lastCategory,
		&lastErrorJSON,
		&delivery.CreatedAt,
		&delivery.UpdatedAt,
		&deliveredAt,
	); err != nil {
		return Delivery{}, fmt.Errorf("load sink delivery: %w", err)
	}
	if err := json.Unmarshal([]byte(mappingJSON), &delivery.Mapping); err != nil {
		return Delivery{}, fmt.Errorf("decode sink delivery mapping: %w", err)
	}
	delivery.State = DeliveryState(state)
	delivery.NextAttemptAt = nextAttemptAt.String
	delivery.LastErrorCategory = workflow.ErrorCategory(lastCategory.String)
	delivery.LastErrorJSON = lastErrorJSON.String
	delivery.DeliveredAt = deliveredAt.String
	return delivery, nil
}

func parseTimestamp(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse outbox timestamp: %w", err)
	}
	return parsed, nil
}
