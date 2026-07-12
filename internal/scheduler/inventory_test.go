package scheduler

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
)

func TestPersistentInventorySeparatesDeliveredSinkStockFromGitHubSessions(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	now := clock.Now().UTC().Format(time.RFC3339Nano)
	for _, sinkID := range []string{"sink-primary", "sink-secondary"} {
		mustInventoryExec(t, databaseHandle, `
			INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
			VALUES (?, 'sink', '1.0.0', '{}', ?, ?)`, sinkID, now, now)
	}
	mustInventoryExec(t, databaseHandle, `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('site-inventory', '1.0.0', '{}', ?, ?)`, now, now)
	for index, credential := range []struct {
		id          string
		protocol    string
		quarantined bool
	}{
		{id: "credential-delivered-mail", protocol: "mail-register"},
		{id: "credential-pending", protocol: "mail-register"},
		{id: "credential-quarantined", protocol: "mail-register", quarantined: true},
		{id: "credential-other-sink", protocol: "mail-register"},
		{id: "credential-delivered-oauth", protocol: "gh-session"},
	} {
		var quarantinedAt any
		if credential.quarantined {
			quarantinedAt = now
		}
		mustInventoryExec(t, databaseHandle, `
			INSERT INTO credentials
				(id, dedupe_key, site_id, protocol, platform, api_base_url, secret_ref,
				 payload_json, source_identity_ref, created_at, quarantined_at)
			VALUES (?, ?, 'site-inventory', ?, 'openai', 'https://api.inventory.invalid',
			        'env://EXAMPLE_INVENTORY_KEY', '{}', ?, ?, ?)`,
			credential.id,
			fmt.Sprintf("%064x", index+1),
			credential.protocol,
			fmt.Sprintf("identity-%d", index+1),
			now,
			quarantinedAt,
		)
	}
	deliveries := []struct {
		id           string
		credentialID string
		sinkID       string
		state        string
		key          int
	}{
		{id: "delivery-mail", credentialID: "credential-delivered-mail", sinkID: "sink-primary", state: "delivered", key: 11},
		{id: "delivery-mail-duplicate-route", credentialID: "credential-delivered-mail", sinkID: "sink-primary", state: "delivered", key: 12},
		{id: "delivery-pending", credentialID: "credential-pending", sinkID: "sink-primary", state: "pending", key: 13},
		{id: "delivery-quarantined", credentialID: "credential-quarantined", sinkID: "sink-primary", state: "delivered", key: 14},
		{id: "delivery-other-sink", credentialID: "credential-other-sink", sinkID: "sink-secondary", state: "delivered", key: 15},
		{id: "delivery-oauth", credentialID: "credential-delivered-oauth", sinkID: "sink-primary", state: "delivered", key: 16},
	}
	for _, delivery := range deliveries {
		var deliveredAt any
		if delivery.state == "delivered" {
			deliveredAt = now
		}
		mustInventoryExec(t, databaseHandle, `
			INSERT INTO sink_deliveries
				(id, credential_id, sink_id, mapping_json, idempotency_key, state,
				 attempt_count, created_at, updated_at, delivered_at)
			VALUES (?, ?, ?, '{}', ?, ?, 0, ?, ?, ?)`,
			delivery.id,
			delivery.credentialID,
			delivery.sinkID,
			fmt.Sprintf("%064x", delivery.key),
			delivery.state,
			now,
			now,
			deliveredAt,
		)
	}

	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now})
	job, err := jobService.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey:    strings.Repeat("f", 64),
		Protocol:          "gh-session",
		JobType:           "github.session.produce",
		ProfileRevisionID: "profile-scheduler-fixture",
		ResolvedConfig:    map[string]any{},
	})
	if err != nil {
		t.Fatalf("create inventory resource job: %v", err)
	}
	attempt, err := jobService.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start inventory resource attempt: %v", err)
	}
	resourceStore := resources.NewStore(databaseHandle, resources.StoreOptions{Now: clock.Now})
	if _, err := resourceStore.Apply(context.Background(), resources.ApplyInput{
		JobID:             job.ID,
		AttemptID:         attempt.ID,
		ProfileRevisionID: "profile-scheduler-fixture",
		RunDirectory:      t.TempDir(),
		Updates: []contracts.ResourceUpdate{
			{ResourceType: "github-session", ResourceID: "session-usable", Action: "create", State: "active", Data: map[string]any{}},
			{ResourceType: "github-session", ResourceID: "session-quarantined", Action: "create", State: "active", Data: map[string]any{}},
			{ResourceType: "github-session", ResourceID: "session-leased", Action: "create", State: "active", Data: map[string]any{}},
			{ResourceType: "github-session", ResourceID: "session-login", Action: "create", State: "login_required", Data: map[string]any{}},
		},
	}); err != nil {
		t.Fatalf("create scheduler inventory resources: %v", err)
	}
	if _, err := resourceStore.Apply(context.Background(), resources.ApplyInput{
		JobID:             job.ID,
		AttemptID:         attempt.ID,
		ProfileRevisionID: "profile-scheduler-fixture",
		RunDirectory:      t.TempDir(),
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "session-quarantined",
			Action:       "quarantine",
			State:        "suspended",
			Data:         map[string]any{},
		}},
	}); err != nil {
		t.Fatalf("quarantine scheduler inventory resource: %v", err)
	}
	if _, err := jobService.AcquireLease(context.Background(), jobs.AcquireLeaseInput{
		ID:             "lease-scheduler-inventory",
		ResourceType:   "github-session",
		ResourceID:     "session-leased",
		OwnerJobID:     job.ID,
		OwnerAttemptID: attempt.ID,
		TTL:            time.Minute,
	}); err != nil {
		t.Fatalf("lease scheduler inventory resource: %v", err)
	}

	inventory := NewPersistentInventory(databaseHandle, PersistentInventoryOptions{Now: clock.Now})
	sinkCount, err := inventory.UsableInventory(context.Background(), Schedule{
		TargetID:   "site-inventory",
		Protocol:   "mail-register",
		JobType:    "site.register",
		ConfigJSON: `{"inventoryTargetId":"sink-primary"}`,
	})
	if err != nil {
		t.Fatalf("read delivered sink inventory: %v", err)
	}
	githubCount, err := inventory.UsableInventory(context.Background(), Schedule{
		TargetID: "github-session-stock",
		Protocol: "gh-session",
		JobType:  "github.session.produce",
	})
	if err != nil {
		t.Fatalf("read GitHub session inventory: %v", err)
	}
	if sinkCount != 2 || githubCount != 1 {
		t.Fatalf("inventory sink=%d want 2 github=%d want 1", sinkCount, githubCount)
	}
}

func mustInventoryExec(t *testing.T, database *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := database.Exec(query, args...); err != nil {
		t.Fatalf("execute inventory fixture: %v", err)
	}
}
