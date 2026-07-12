package sinks

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var outboxTestTime = time.Date(2026, 7, 11, 16, 0, 0, 0, time.UTC)

func TestEnqueueCredentialAndDeliveriesIsAtomicAndIdempotent(t *testing.T) {
	t.Run("idempotent commit", func(t *testing.T) {
		outbox, databaseHandle, _ := openOutboxTest(t)
		credential := fixtureCredential()
		inputs := fixtureDeliveries()
		storedCredential, deliveries, err := outbox.Enqueue(context.Background(), credential, inputs)
		if err != nil {
			t.Fatalf("enqueue credential: %v", err)
		}
		if storedCredential.ID != credential.ID || len(deliveries) != 2 {
			t.Fatalf("enqueue result credential=%#v deliveries=%#v", storedCredential, deliveries)
		}
		repeatedCredential, repeatedDeliveries, err := outbox.Enqueue(context.Background(), credential, inputs)
		if err != nil {
			t.Fatalf("repeat enqueue credential: %v", err)
		}
		if !reflect.DeepEqual(repeatedCredential, storedCredential) || len(repeatedDeliveries) != len(deliveries) {
			t.Fatalf("repeated enqueue credential=%#v deliveries=%#v", repeatedCredential, repeatedDeliveries)
		}
		assertTableCount(t, databaseHandle, "credentials", 1)
		assertTableCount(t, databaseHandle, "sink_deliveries", 2)

		conflict := append([]DeliveryInput(nil), inputs...)
		conflict[0].Mapping = map[string]any{"mode": "different"}
		if _, _, err := outbox.Enqueue(context.Background(), credential, conflict); !errors.Is(err, ErrOutboxIdempotencyConflict) {
			t.Fatalf("delivery idempotency conflict error=%v", err)
		}
		assertTableCount(t, databaseHandle, "credentials", 1)
		assertTableCount(t, databaseHandle, "sink_deliveries", 2)
	})

	t.Run("rollback all routes", func(t *testing.T) {
		outbox, databaseHandle, _ := openOutboxTest(t)
		inputs := fixtureDeliveries()
		inputs[1].SinkID = "missing-sink"
		if _, _, err := outbox.Enqueue(context.Background(), fixtureCredential(), inputs); err == nil {
			t.Fatal("enqueue with invalid second route was accepted")
		}
		assertTableCount(t, databaseHandle, "credentials", 0)
		assertTableCount(t, databaseHandle, "sink_deliveries", 0)
	})
}

func TestOutboxEnqueueBatchCommitsCallbackAndRollsBackTogether(t *testing.T) {
	batchFixture := func(t *testing.T) (*Outbox, *sql.DB, []EnqueueBatchInput) {
		t.Helper()
		outbox, databaseHandle, _ := openOutboxTest(t)
		now := outboxTestTime.Format(time.RFC3339Nano)
		mustOutboxExec(t, databaseHandle, `
			INSERT INTO profile_revisions
				(id, profile_name, schema_version, config_json, content_sha256, created_at)
			VALUES ('profile-import-batch', 'import-batch', 'v1', '{}', ?, ?)`,
			strings.Repeat("d", 64), now,
		)
		primary := fixtureCredential()
		primary.ID = "credential-batch-primary"
		primary.DedupeKey = strings.Repeat("1", 64)
		secondary := fixtureCredential()
		secondary.ID = "credential-batch-secondary"
		secondary.DedupeKey = strings.Repeat("2", 64)
		secondary.SecretRef = "env://EXAMPLE_SECONDARY_UPSTREAM_KEY"
		primaryDelivery := fixtureDeliveries()[0]
		primaryDelivery.ID = "delivery-batch-primary"
		primaryDelivery.IdempotencyKey = strings.Repeat("3", 64)
		secondaryDelivery := fixtureDeliveries()[1]
		secondaryDelivery.ID = "delivery-batch-secondary"
		secondaryDelivery.IdempotencyKey = strings.Repeat("4", 64)
		return outbox, databaseHandle, []EnqueueBatchInput{
			{Credential: primary, Deliveries: []DeliveryInput{primaryDelivery}},
			{Credential: secondary, Deliveries: []DeliveryInput{secondaryDelivery}},
		}
	}

	t.Run("commit", func(t *testing.T) {
		outbox, databaseHandle, batch := batchFixture(t)
		credentials, deliveries, err := outbox.EnqueueBatchWith(
			context.Background(), batch,
			func(transaction database.Tx) error {
				for _, fingerprint := range []string{strings.Repeat("5", 64), strings.Repeat("6", 64)} {
					if _, err := transaction.ExecContext(context.Background(), `
						INSERT INTO legacy_import_records(source_sha256, profile_revision_id, processed_at)
						VALUES (?, 'profile-import-batch', ?)`,
						fingerprint, outboxTestTime.Format(time.RFC3339Nano),
					); err != nil {
						return err
					}
				}
				return nil
			},
		)
		if err != nil || len(credentials) != 2 || len(deliveries) != 2 ||
			len(deliveries[0]) != 1 || len(deliveries[1]) != 1 {
			t.Fatalf("batch enqueue credentials=%#v deliveries=%#v error=%v", credentials, deliveries, err)
		}
		assertTableCount(t, databaseHandle, "credentials", 2)
		assertTableCount(t, databaseHandle, "sink_deliveries", 2)
		assertTableCount(t, databaseHandle, "legacy_import_records", 2)
	})

	t.Run("callback rollback", func(t *testing.T) {
		outbox, databaseHandle, batch := batchFixture(t)
		callbackErr := errors.New("fixture source ledger failure")
		if _, _, err := outbox.EnqueueBatchWith(
			context.Background(), batch,
			func(database.Tx) error { return callbackErr },
		); !errors.Is(err, callbackErr) {
			t.Fatalf("batch callback error=%v want %v", err, callbackErr)
		}
		assertTableCount(t, databaseHandle, "credentials", 0)
		assertTableCount(t, databaseHandle, "sink_deliveries", 0)
		assertTableCount(t, databaseHandle, "legacy_import_records", 0)
	})
}

func TestEnqueueAcceptsProfileOnlyProvenance(t *testing.T) {
	outbox, databaseHandle, _ := openOutboxTest(t)
	credential := fixtureCredential()
	credential.ProfileRevisionID = "profile-import-source"
	mustOutboxExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, 'import-source', 'v1', '{}', ?, ?)`,
		credential.ProfileRevisionID,
		strings.Repeat("7", 64),
		outboxTestTime.Format(time.RFC3339Nano),
	)

	stored, _, err := outbox.Enqueue(context.Background(), credential, fixtureDeliveries()[:1])
	if err != nil {
		t.Fatalf("enqueue profile-only provenance: %v", err)
	}
	if stored.ProfileRevisionID != credential.ProfileRevisionID ||
		stored.SourceJobID != "" || stored.SourceAttemptID != "" {
		t.Fatalf("stored profile-only provenance=%#v", stored)
	}
}

func TestDeliveryRetrySurvivesOutboxRestartWithoutChangingCredential(t *testing.T) {
	outbox, databaseHandle, clock := openOutboxTest(t)
	credential, deliveries, err := outbox.Enqueue(context.Background(), fixtureCredential(), fixtureDeliveries()[:1])
	if err != nil {
		t.Fatalf("enqueue retry fixture: %v", err)
	}
	sink := &fakeSink{failuresRemaining: 1}
	if _, err := outbox.Deliver(context.Background(), deliveries[0].ID, sink); !errors.Is(err, ErrDeliveryFailed) {
		t.Fatalf("first delivery error=%v", err)
	}
	failed := loadDeliveryForTest(t, databaseHandle, deliveries[0].ID)
	if failed.State != DeliveryStateRetryWait || failed.AttemptCount != 1 || failed.NextAttemptAt == "" {
		t.Fatalf("failed delivery=%#v", failed)
	}
	assertTableCount(t, databaseHandle, "credentials", 1)

	clock.Advance(time.Minute)
	restarted := NewOutbox(databaseHandle, OutboxOptions{
		Now:         clock.Now,
		RetryDelay:  time.Minute,
		MaxAttempts: 3,
	})
	delivered, err := restarted.Deliver(context.Background(), deliveries[0].ID, sink)
	if err != nil {
		t.Fatalf("retry delivery after restart: %v", err)
	}
	if delivered.State != DeliveryStateDelivered || delivered.AttemptCount != 2 {
		t.Fatalf("delivered retry=%#v", delivered)
	}
	if sink.UpsertCalls() != 2 || sink.LookupCalls() != 2 {
		t.Fatalf("sink calls lookup=%d upsert=%d", sink.LookupCalls(), sink.UpsertCalls())
	}
	repeated, err := restarted.Deliver(context.Background(), deliveries[0].ID, sink)
	if err != nil || repeated.State != DeliveryStateDelivered {
		t.Fatalf("repeat delivered row=%#v error=%v", repeated, err)
	}
	if sink.UpsertCalls() != 2 {
		t.Fatalf("delivered row invoked sink again: %d", sink.UpsertCalls())
	}
	loadedCredential := loadCredentialForTest(t, databaseHandle, credential.ID)
	if !reflect.DeepEqual(loadedCredential, credential) {
		t.Fatalf("credential changed during delivery retry: got=%#v want=%#v", loadedCredential, credential)
	}
}

func TestDeliveryLookupPreventsDuplicateRemoteUpsert(t *testing.T) {
	outbox, _, _ := openOutboxTest(t)
	credential := fixtureCredential()
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, fixtureDeliveries()[:1])
	if err != nil {
		t.Fatalf("enqueue lookup fixture: %v", err)
	}
	sink := &fakeSink{alreadyExists: true}
	delivered, err := outbox.Deliver(context.Background(), deliveries[0].ID, sink)
	if err != nil {
		t.Fatalf("deliver existing remote row: %v", err)
	}
	if delivered.State != DeliveryStateDelivered || sink.LookupCalls() != 1 || sink.UpsertCalls() != 0 {
		t.Fatalf("lookup delivery=%#v lookup=%d upsert=%d", delivered, sink.LookupCalls(), sink.UpsertCalls())
	}
	lookedUp := sink.LookupDeliveries()
	if len(lookedUp) != 1 || lookedUp[0].ID != deliveries[0].ID ||
		lookedUp[0].Credential.ID != credential.ID ||
		lookedUp[0].Mapping["mode"] != "openai" {
		t.Fatalf("delivery-aware lookup input=%#v", lookedUp)
	}
}

func TestDeliveryResolverFailureIsPersistedAfterClaim(t *testing.T) {
	outbox, databaseHandle, _ := openOutboxTest(t)
	credential := fixtureCredential()
	credential.SourceJobID = "job-fixture"
	credential.SourceAttemptID = "attempt-fixture"
	credential.ProfileRevisionID = "profile-fixture"
	seedOutboxProvenance(t, databaseHandle, credential)
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, fixtureDeliveries()[:1])
	if err != nil {
		t.Fatalf("enqueue resolver failure fixture: %v", err)
	}
	resolverCalls := 0
	_, err = outbox.DeliverWithResolver(
		context.Background(),
		deliveries[0].ID,
		func(_ context.Context, delivery Delivery) (Sink, error) {
			resolverCalls++
			if delivery.Credential.ProfileRevisionID != credential.ProfileRevisionID ||
				delivery.Credential.SourceJobID != credential.SourceJobID {
				t.Fatalf("resolver delivery provenance=%#v", delivery.Credential)
			}
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "fixture sink configuration is invalid",
			}
		},
	)
	if !errors.Is(err, ErrDeliveryFailed) || resolverCalls != 1 {
		t.Fatalf("resolver failure error=%v calls=%d", err, resolverCalls)
	}
	failed := loadDeliveryForTest(t, databaseHandle, deliveries[0].ID)
	if failed.State != DeliveryStateDead || failed.AttemptCount != 1 ||
		failed.LastErrorCategory != workflow.ErrorInvalidConfig {
		t.Fatalf("persisted resolver failure=%#v", failed)
	}
}

func TestDeliveryCancellationIsRetryable(t *testing.T) {
	outbox, databaseHandle, _ := openOutboxTest(t)
	_, deliveries, err := outbox.Enqueue(
		context.Background(), fixtureCredential(), fixtureDeliveries()[:1],
	)
	if err != nil {
		t.Fatalf("enqueue cancellation fixture: %v", err)
	}
	_, err = outbox.DeliverWithResolver(
		context.Background(), deliveries[0].ID,
		func(context.Context, Delivery) (Sink, error) { return nil, context.Canceled },
	)
	if !errors.Is(err, ErrDeliveryFailed) {
		t.Fatalf("cancelled delivery error=%v", err)
	}
	failed := loadDeliveryForTest(t, databaseHandle, deliveries[0].ID)
	if failed.State != DeliveryStateRetryWait || failed.AttemptCount != 1 ||
		failed.LastErrorCategory != workflow.ErrorTransientNetwork || failed.NextAttemptAt == "" {
		t.Fatalf("cancelled delivery state=%#v", failed)
	}
}

func TestRecoverDeliveringRowsSchedulesIndependentRetry(t *testing.T) {
	outbox, databaseHandle, _ := openOutboxTest(t)
	_, deliveries, err := outbox.Enqueue(context.Background(), fixtureCredential(), fixtureDeliveries()[:1])
	if err != nil {
		t.Fatalf("enqueue recovery fixture: %v", err)
	}
	if _, err := databaseHandle.Exec("UPDATE sink_deliveries SET state = 'delivering' WHERE id = ?", deliveries[0].ID); err != nil {
		t.Fatalf("mark delivery interrupted: %v", err)
	}
	count, err := outbox.Recover(context.Background())
	if err != nil || count != 1 {
		t.Fatalf("recover deliveries count=%d error=%v", count, err)
	}
	recovered := loadDeliveryForTest(t, databaseHandle, deliveries[0].ID)
	if recovered.State != DeliveryStateRetryWait || recovered.NextAttemptAt == "" {
		t.Fatalf("recovered delivery=%#v", recovered)
	}
	repeated, err := outbox.Recover(context.Background())
	if err != nil || repeated != 0 {
		t.Fatalf("repeat delivery recovery count=%d error=%v", repeated, err)
	}
}

func openOutboxTest(t *testing.T) (*Outbox, *sql.DB, *outboxClock) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "outbox.db")
	databaseHandle, err := database.Open(context.Background(), path, database.Options{})
	if err != nil {
		t.Fatalf("open outbox test database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := outboxTestTime.Format(time.RFC3339Nano)
	for _, connectorID := range []string{"sink-primary", "sink-secondary"} {
		mustOutboxExec(t, databaseHandle, `
			INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
			VALUES (?, 'sink', '1.0.0', '{}', ?, ?)`,
			connectorID,
			now,
			now,
		)
	}
	mustOutboxExec(t, databaseHandle, `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('site-fixture', '1.0.0', '{}', ?, ?)`,
		now,
		now,
	)
	clock := &outboxClock{current: outboxTestTime}
	return NewOutbox(databaseHandle, OutboxOptions{
		Now:         clock.Now,
		RetryDelay:  time.Minute,
		MaxAttempts: 3,
	}), databaseHandle, clock
}

func seedOutboxProvenance(t *testing.T, databaseHandle *sql.DB, credential CredentialRecord) {
	t.Helper()
	now := outboxTestTime.Format(time.RFC3339Nano)
	mustOutboxExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, 'fixture', 'v1', '{}', ?, ?)`,
		credential.ProfileRevisionID, strings.Repeat("d", 64), now,
	)
	mustOutboxExec(t, databaseHandle, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES (?, ?, 'mail-register', 'acquire', ?, 'delivery_pending', '{}', ?, ?)`,
		credential.SourceJobID, strings.Repeat("e", 64), credential.ProfileRevisionID, now, now,
	)
	mustOutboxExec(t, databaseHandle, `
		INSERT INTO attempts
			(id, job_id, attempt_number, state, created_at, started_at, finished_at)
		VALUES (?, ?, 1, 'succeeded', ?, ?, ?)`,
		credential.SourceAttemptID, credential.SourceJobID, now, now, now,
	)
}

func fixtureCredential() CredentialRecord {
	return CredentialRecord{
		ID:                "credential-fixture",
		DedupeKey:         strings.Repeat("a", 64),
		SiteID:            "site-fixture",
		Protocol:          "mail-register",
		Platform:          "openai",
		APIBaseURL:        "https://api.site.invalid",
		SecretRef:         "env://EXAMPLE_UPSTREAM_KEY",
		Payload:           map[string]any{"models": []any{"fixture-model"}},
		SourceIdentityRef: "identity-fixture",
	}
}

func fixtureDeliveries() []DeliveryInput {
	return []DeliveryInput{
		{
			ID:             "delivery-primary",
			SinkID:         "sink-primary",
			Mapping:        map[string]any{"mode": "openai", "groups": []any{"group-1"}},
			IdempotencyKey: strings.Repeat("b", 64),
		},
		{
			ID:             "delivery-secondary",
			SinkID:         "sink-secondary",
			Mapping:        map[string]any{"mode": "openai", "groups": []any{"group-2"}},
			IdempotencyKey: strings.Repeat("c", 64),
		},
	}
}

func assertTableCount(t *testing.T, databaseHandle *sql.DB, table string, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
		t.Fatalf("count table %s: %v", table, err)
	}
	if count != want {
		t.Fatalf("table %s count=%d want %d", table, count, want)
	}
}

func mustOutboxExec(t *testing.T, databaseHandle *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := databaseHandle.Exec(query, args...); err != nil {
		t.Fatalf("execute outbox fixture: %v", err)
	}
}

func loadDeliveryForTest(t *testing.T, databaseHandle *sql.DB, deliveryID string) Delivery {
	t.Helper()
	delivery, err := loadDelivery(context.Background(), databaseHandle, deliveryID)
	if err != nil {
		t.Fatalf("load delivery fixture: %v", err)
	}
	return delivery
}

func loadCredentialForTest(t *testing.T, databaseHandle *sql.DB, credentialID string) CredentialRecord {
	t.Helper()
	credential, err := loadCredential(context.Background(), databaseHandle, credentialID)
	if err != nil {
		t.Fatalf("load credential fixture: %v", err)
	}
	return credential
}

type outboxClock struct {
	mutex   sync.Mutex
	current time.Time
}

func (clock *outboxClock) Now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.current
}

func (clock *outboxClock) Advance(duration time.Duration) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.current = clock.current.Add(duration)
}

type fakeSink struct {
	mutex             sync.Mutex
	failuresRemaining int
	alreadyExists     bool
	lookupCalls       int
	upsertCalls       int
	lookupDeliveries  []Delivery
}

func (sink *fakeSink) LookupDelivery(_ context.Context, delivery Delivery) (bool, error) {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	sink.lookupCalls++
	sink.lookupDeliveries = append(sink.lookupDeliveries, delivery)
	return sink.alreadyExists, nil
}

func (sink *fakeSink) UpsertCredential(_ context.Context, _ Delivery) error {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	sink.upsertCalls++
	if sink.failuresRemaining > 0 {
		sink.failuresRemaining--
		return &workflow.TypedError{
			Category: workflow.ErrorTransientNetwork,
			Message:  "fixture sink unavailable",
		}
	}
	sink.alreadyExists = true
	return nil
}

func (sink *fakeSink) LookupCalls() int {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return sink.lookupCalls
}

func (sink *fakeSink) LookupDeliveries() []Delivery {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return append([]Delivery(nil), sink.lookupDeliveries...)
}

func (sink *fakeSink) UpsertCalls() int {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	return sink.upsertCalls
}
