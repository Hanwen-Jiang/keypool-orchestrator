package sinks

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type OutboxOptions struct {
	Now         func() time.Time
	RetryDelay  time.Duration
	MaxAttempts int
}

type Outbox struct {
	database    *sql.DB
	now         func() time.Time
	retryDelay  time.Duration
	maxAttempts int
}

type EnqueueBatchInput struct {
	Credential CredentialRecord
	Deliveries []DeliveryInput
}

type preparedEnqueueBatchInput struct {
	credential  CredentialRecord
	deliveries  []DeliveryInput
	payloadJSON string
	mappingJSON []string
}

func NewOutbox(databaseHandle *sql.DB, options OutboxOptions) *Outbox {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	retryDelay := options.RetryDelay
	if retryDelay <= 0 {
		retryDelay = time.Minute
	}
	maxAttempts := options.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	return &Outbox{
		database:    databaseHandle,
		now:         now,
		retryDelay:  retryDelay,
		maxAttempts: maxAttempts,
	}
}

func (outbox *Outbox) Enqueue(
	ctx context.Context,
	credential CredentialRecord,
	inputs []DeliveryInput,
) (CredentialRecord, []Delivery, error) {
	credentials, deliveries, err := outbox.EnqueueBatchWith(ctx, []EnqueueBatchInput{{
		Credential: credential,
		Deliveries: inputs,
	}}, nil)
	if err != nil {
		return CredentialRecord{}, nil, err
	}
	return credentials[0], deliveries[0], nil
}

func (outbox *Outbox) EnqueueBatchWith(
	ctx context.Context,
	inputs []EnqueueBatchInput,
	operation func(database.Tx) error,
) ([]CredentialRecord, [][]Delivery, error) {
	if outbox == nil || outbox.database == nil {
		return nil, nil, fmt.Errorf("outbox database is required")
	}
	if len(inputs) == 0 && operation == nil {
		return nil, nil, fmt.Errorf("outbox batch requires inputs or a transaction operation")
	}
	prepared := make([]preparedEnqueueBatchInput, len(inputs))
	credentialKeys := make(map[string]struct{}, len(inputs))
	deliveryKeys := make(map[string]struct{})
	for index, input := range inputs {
		payloadJSON, err := validateCredential(input.Credential)
		if err != nil {
			return nil, nil, fmt.Errorf("validate batch credential %d: %w", index, err)
		}
		if len(input.Deliveries) == 0 {
			return nil, nil, fmt.Errorf("batch credential %d requires at least one sink delivery", index)
		}
		if _, duplicate := credentialKeys[input.Credential.DedupeKey]; duplicate {
			return nil, nil, fmt.Errorf("outbox batch contains duplicate credential dedupe key")
		}
		credentialKeys[input.Credential.DedupeKey] = struct{}{}
		mappingJSON := make([]string, len(input.Deliveries))
		for deliveryIndex, delivery := range input.Deliveries {
			mappingJSON[deliveryIndex], err = validateDeliveryInput(delivery)
			if err != nil {
				return nil, nil, fmt.Errorf(
					"validate batch credential %d delivery %d: %w", index, deliveryIndex, err,
				)
			}
			if _, duplicate := deliveryKeys[delivery.IdempotencyKey]; duplicate {
				return nil, nil, fmt.Errorf("outbox batch contains duplicate delivery idempotency key")
			}
			deliveryKeys[delivery.IdempotencyKey] = struct{}{}
		}
		prepared[index] = preparedEnqueueBatchInput{
			credential: input.Credential, deliveries: append([]DeliveryInput(nil), input.Deliveries...),
			payloadJSON: payloadJSON, mappingJSON: mappingJSON,
		}
	}
	now := outbox.now().UTC().Format(time.RFC3339Nano)
	credentials := make([]CredentialRecord, 0, len(prepared))
	deliveryBatches := make([][]Delivery, 0, len(prepared))
	err := database.WithTx(ctx, outbox.database, func(transaction database.Tx) error {
		for _, input := range prepared {
			input.credential.CreatedAt = now
			stored, deliveries, err := enqueuePrepared(
				ctx, transaction, input.credential, input.deliveries,
				input.payloadJSON, input.mappingJSON, now,
			)
			if err != nil {
				return err
			}
			credentials = append(credentials, stored)
			deliveryBatches = append(deliveryBatches, deliveries)
		}
		if operation != nil {
			return operation(transaction)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return credentials, deliveryBatches, nil
}

func enqueuePrepared(
	ctx context.Context,
	transaction database.Tx,
	credential CredentialRecord,
	inputs []DeliveryInput,
	payloadJSON string,
	mappingJSON []string,
	now string,
) (CredentialRecord, []Delivery, error) {
	if _, err := transaction.ExecContext(ctx, `
		INSERT INTO credentials
			(id, dedupe_key, site_id, protocol, platform, api_base_url, secret_ref,
			 payload_json, source_identity_ref, source_job_id, source_attempt_id,
			 profile_revision_id, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(dedupe_key) DO NOTHING`,
		credential.ID,
		credential.DedupeKey,
		credential.SiteID,
		credential.Protocol,
		credential.Platform,
		credential.APIBaseURL,
		credential.SecretRef,
		payloadJSON,
		credential.SourceIdentityRef,
		nullableString(credential.SourceJobID),
		nullableString(credential.SourceAttemptID),
		nullableString(credential.ProfileRevisionID),
		credential.CreatedAt,
	); err != nil {
		return CredentialRecord{}, nil, fmt.Errorf("insert credential outbox record: %w", err)
	}
	stored, err := loadCredentialByDedupeKey(ctx, transaction, credential.DedupeKey)
	if err != nil {
		return CredentialRecord{}, nil, err
	}
	storedPayloadJSON, err := canonicalObject(stored.Payload)
	if err != nil {
		return CredentialRecord{}, nil, err
	}
	if stored.ID != credential.ID ||
		stored.SiteID != credential.SiteID ||
		stored.Protocol != credential.Protocol ||
		stored.Platform != credential.Platform ||
		stored.APIBaseURL != credential.APIBaseURL ||
		stored.SecretRef != credential.SecretRef ||
		stored.SourceIdentityRef != credential.SourceIdentityRef ||
		stored.SourceJobID != credential.SourceJobID ||
		stored.SourceAttemptID != credential.SourceAttemptID ||
		stored.ProfileRevisionID != credential.ProfileRevisionID ||
		storedPayloadJSON != payloadJSON {
		return CredentialRecord{}, nil, fmt.Errorf(
			"%w for credential key %s", ErrOutboxIdempotencyConflict, credential.DedupeKey,
		)
	}

	deliveries := make([]Delivery, 0, len(inputs))
	for index, input := range inputs {
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO sink_deliveries
				(id, credential_id, sink_id, mapping_json, idempotency_key, state,
				 attempt_count, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?)
			ON CONFLICT(idempotency_key) DO NOTHING`,
			input.ID,
			stored.ID,
			input.SinkID,
			mappingJSON[index],
			input.IdempotencyKey,
			now,
			now,
		); err != nil {
			return CredentialRecord{}, nil, fmt.Errorf("insert sink delivery %d: %w", index, err)
		}
		delivery, err := loadDeliveryByIdempotencyKey(ctx, transaction, input.IdempotencyKey)
		if err != nil {
			return CredentialRecord{}, nil, err
		}
		storedMappingJSON, err := canonicalObject(delivery.Mapping)
		if err != nil {
			return CredentialRecord{}, nil, err
		}
		if delivery.ID != input.ID ||
			delivery.CredentialID != stored.ID ||
			delivery.SinkID != input.SinkID ||
			storedMappingJSON != mappingJSON[index] {
			return CredentialRecord{}, nil, fmt.Errorf(
				"%w for delivery key %s", ErrOutboxIdempotencyConflict, input.IdempotencyKey,
			)
		}
		deliveries = append(deliveries, delivery)
	}
	return stored, deliveries, nil
}

func (outbox *Outbox) Deliver(ctx context.Context, deliveryID string, sink Sink) (Delivery, error) {
	if sink == nil {
		return Delivery{}, fmt.Errorf("sink implementation is required")
	}
	return outbox.DeliverWithResolver(
		ctx,
		deliveryID,
		func(context.Context, Delivery) (Sink, error) { return sink, nil },
	)
}

func (outbox *Outbox) DeliverWithResolver(
	ctx context.Context,
	deliveryID string,
	resolver func(context.Context, Delivery) (Sink, error),
) (Delivery, error) {
	if resolver == nil {
		return Delivery{}, fmt.Errorf("sink delivery resolver is required")
	}
	delivery, err := loadDelivery(ctx, outbox.database, deliveryID)
	if err != nil {
		return Delivery{}, err
	}
	credential, err := loadCredential(ctx, outbox.database, delivery.CredentialID)
	if err != nil {
		return Delivery{}, err
	}
	delivery.Credential = credential
	switch delivery.State {
	case DeliveryStateDelivered:
		return delivery, nil
	case DeliveryStateDead:
		return delivery, fmt.Errorf("%w: delivery is dead", ErrDeliveryFailed)
	case DeliveryStateDelivering:
		return delivery, ErrDeliveryBusy
	case DeliveryStatePending, DeliveryStateRetryWait:
	default:
		return Delivery{}, fmt.Errorf("unsupported delivery state %q", delivery.State)
	}
	nowTime := outbox.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	if delivery.NextAttemptAt != "" {
		nextAttempt, err := parseTimestamp(delivery.NextAttemptAt)
		if err != nil {
			return Delivery{}, err
		}
		if nowTime.Before(nextAttempt) {
			return delivery, ErrDeliveryNotDue
		}
	}
	result, err := outbox.database.ExecContext(ctx, `
		UPDATE sink_deliveries
		SET state = 'delivering', attempt_count = attempt_count + 1, updated_at = ?
		WHERE id = ?
		  AND state IN ('pending', 'retry_wait')
		  AND (next_attempt_at IS NULL OR julianday(next_attempt_at) <= julianday(?))`,
		now,
		deliveryID,
		now,
	)
	if err != nil {
		return Delivery{}, fmt.Errorf("claim sink delivery: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return Delivery{}, fmt.Errorf("count claimed sink deliveries: %w", err)
	}
	if affected != 1 {
		current, loadErr := loadDelivery(ctx, outbox.database, deliveryID)
		if loadErr != nil {
			return Delivery{}, loadErr
		}
		if current.State == DeliveryStateDelivered {
			return current, nil
		}
		return current, ErrDeliveryBusy
	}
	delivery, err = loadDelivery(ctx, outbox.database, deliveryID)
	if err != nil {
		return Delivery{}, err
	}
	delivery.Credential = credential

	sink, sinkErr := resolver(ctx, delivery)
	if sinkErr == nil && sink == nil {
		sinkErr = &workflow.TypedError{
			Category: workflow.ErrorFatal,
			Message:  "sink resolver returned no implementation",
		}
	}
	if sinkErr != nil {
		return outbox.recordFailure(ctx, delivery, sinkErr)
	}
	exists, sinkErr := sink.LookupByIdempotencyKey(ctx, delivery.IdempotencyKey)
	if sinkErr == nil && !exists {
		sinkErr = sink.UpsertCredential(ctx, delivery)
	}
	if sinkErr != nil {
		return outbox.recordFailure(ctx, delivery, sinkErr)
	}
	if _, err := outbox.database.ExecContext(ctx, `
		UPDATE sink_deliveries
		SET state = 'delivered',
		    next_attempt_at = NULL,
		    last_error_category = NULL,
		    last_error_json = NULL,
		    updated_at = ?,
		    delivered_at = ?
		WHERE id = ? AND state = 'delivering'`,
		now,
		now,
		delivery.ID,
	); err != nil {
		return Delivery{}, fmt.Errorf("complete sink delivery: %w", err)
	}
	completed, err := loadDelivery(ctx, outbox.database, delivery.ID)
	if err != nil {
		return Delivery{}, err
	}
	completed.Credential = credential
	return completed, nil
}

func (outbox *Outbox) Recover(ctx context.Context) (int64, error) {
	now := outbox.now().UTC().Format(time.RFC3339Nano)
	result, err := outbox.database.ExecContext(ctx, `
		UPDATE sink_deliveries
		SET state = 'retry_wait',
		    next_attempt_at = ?,
		    last_error_category = 'transient_network',
		    last_error_json = '{"message":"controller restart interrupted delivery"}',
		    updated_at = ?
		WHERE state = 'delivering'`,
		now,
		now,
	)
	if err != nil {
		return 0, fmt.Errorf("recover interrupted sink deliveries: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count recovered sink deliveries: %w", err)
	}
	return count, nil
}

func (outbox *Outbox) ListJobDeliveries(ctx context.Context, jobID string) ([]Delivery, error) {
	rows, err := outbox.database.QueryContext(ctx, `
		SELECT sink_deliveries.id
		FROM sink_deliveries
		JOIN credentials ON credentials.id = sink_deliveries.credential_id
		WHERE credentials.source_job_id = ?
		ORDER BY sink_deliveries.created_at, sink_deliveries.id`,
		jobID,
	)
	if err != nil {
		return nil, fmt.Errorf("list job sink deliveries: %w", err)
	}
	var deliveryIDs []string
	for rows.Next() {
		var deliveryID string
		if err := rows.Scan(&deliveryID); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan job sink delivery ID: %w", err)
		}
		deliveryIDs = append(deliveryIDs, deliveryID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate job sink deliveries: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close job sink deliveries: %w", err)
	}
	deliveries := make([]Delivery, 0, len(deliveryIDs))
	for _, deliveryID := range deliveryIDs {
		delivery, err := loadDelivery(ctx, outbox.database, deliveryID)
		if err != nil {
			return nil, err
		}
		deliveries = append(deliveries, delivery)
	}
	return deliveries, nil
}

func (outbox *Outbox) recordFailure(
	ctx context.Context,
	delivery Delivery,
	sinkErr error,
) (Delivery, error) {
	category := workflow.ErrorFatal
	var typedError *workflow.TypedError
	if errors.Is(sinkErr, context.Canceled) || errors.Is(sinkErr, context.DeadlineExceeded) {
		category = workflow.ErrorTransientNetwork
	} else if errors.As(sinkErr, &typedError) && typedError.Category.Valid() {
		category = typedError.Category
	}
	state := DeliveryStateDead
	var nextAttemptAt any
	if category == workflow.ErrorTransientNetwork && delivery.AttemptCount < outbox.maxAttempts {
		state = DeliveryStateRetryWait
		nextAttemptAt = outbox.now().UTC().Add(outbox.retryDelay).Format(time.RFC3339Nano)
	}
	now := outbox.now().UTC().Format(time.RFC3339Nano)
	errorJSON, _ := json.Marshal(map[string]string{"message": "sink delivery failed"})
	if _, err := outbox.database.ExecContext(ctx, `
		UPDATE sink_deliveries
		SET state = ?,
		    next_attempt_at = ?,
		    last_error_category = ?,
		    last_error_json = ?,
		    updated_at = ?
		WHERE id = ? AND state = 'delivering'`,
		state,
		nextAttemptAt,
		category,
		string(errorJSON),
		now,
		delivery.ID,
	); err != nil {
		return Delivery{}, fmt.Errorf("record sink delivery failure: %w", err)
	}
	updated, err := loadDelivery(ctx, outbox.database, delivery.ID)
	if err != nil {
		return Delivery{}, err
	}
	return updated, fmt.Errorf("%w: %s", ErrDeliveryFailed, category)
}

func validateCredential(credential CredentialRecord) (string, error) {
	if credential.ID == "" ||
		!validSHA256(credential.DedupeKey) ||
		credential.SiteID == "" ||
		credential.SourceIdentityRef == "" {
		return "", fmt.Errorf("credential identity fields and SHA-256 dedupe key are required")
	}
	if credential.Protocol != "gh-session" && credential.Protocol != "mail-register" {
		return "", fmt.Errorf("unsupported credential protocol %q", credential.Protocol)
	}
	switch credential.Platform {
	case "openai", "anthropic", "gemini", "other":
	default:
		return "", fmt.Errorf("unsupported credential platform %q", credential.Platform)
	}
	parsedURL, err := url.Parse(credential.APIBaseURL)
	if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
		return "", fmt.Errorf("credential API base URL must be absolute")
	}
	if _, err := secrets.ParseReference(credential.SecretRef); err != nil {
		return "", fmt.Errorf("credential secret must use a supported reference")
	}
	if (credential.SourceJobID == "") != (credential.SourceAttemptID == "") {
		return "", fmt.Errorf("credential job and attempt provenance must be supplied together")
	}
	if credential.SourceJobID != "" && credential.ProfileRevisionID == "" {
		return "", fmt.Errorf("credential profile provenance is required with job and attempt provenance")
	}
	payload := credential.Payload
	if payload == nil {
		payload = map[string]any{}
	}
	if err := profiles.ValidatePersistentConfig(payload); err != nil {
		return "", fmt.Errorf("validate credential payload: %w", err)
	}
	return canonicalObject(payload)
}

func validateDeliveryInput(input DeliveryInput) (string, error) {
	if input.ID == "" || input.SinkID == "" || !validSHA256(input.IdempotencyKey) {
		return "", fmt.Errorf("delivery identity, sink, and SHA-256 idempotency key are required")
	}
	mapping := input.Mapping
	if mapping == nil {
		mapping = map[string]any{}
	}
	if err := profiles.ValidatePersistentConfig(mapping); err != nil {
		return "", fmt.Errorf("validate delivery mapping: %w", err)
	}
	return canonicalObject(mapping)
}

func canonicalObject(value map[string]any) (string, error) {
	if value == nil {
		value = map[string]any{}
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode outbox JSON: %w", err)
	}
	return string(encoded), nil
}

func validSHA256(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
