package database

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestDatabasePragmasAndProfileConstraints(t *testing.T) {
	database := openTestDatabase(t)
	ctx := context.Background()

	var foreignKeys int
	if err := database.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
		t.Fatalf("query foreign_keys: %v", err)
	}
	if foreignKeys != 1 {
		t.Fatalf("foreign_keys=%d want 1", foreignKeys)
	}
	var journalMode string
	if err := database.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode); err != nil {
		t.Fatalf("query journal_mode: %v", err)
	}
	if strings.ToLower(journalMode) != "wal" {
		t.Fatalf("journal_mode=%q want wal", journalMode)
	}
	var busyTimeout int
	if err := database.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		t.Fatalf("query busy_timeout: %v", err)
	}
	if busyTimeout < 5000 {
		t.Fatalf("busy_timeout=%d want at least 5000", busyTimeout)
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := database.ExecContext(ctx, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"profile-revision-1", "fixture", "v1", `{}`, strings.Repeat("a", 64), now,
	); err != nil {
		t.Fatalf("insert profile revision: %v", err)
	}
	if _, err := database.ExecContext(ctx,
		"UPDATE profile_revisions SET config_json = ? WHERE id = ?",
		`{"changed":true}`, "profile-revision-1",
	); err == nil || !strings.Contains(strings.ToLower(err.Error()), "immutable") {
		t.Fatalf("profile revision update was not rejected as immutable: %v", err)
	}
	if _, err := database.ExecContext(ctx,
		"DELETE FROM profile_revisions WHERE id = ?", "profile-revision-1",
	); err == nil || !strings.Contains(strings.ToLower(err.Error()), "immutable") {
		t.Fatalf("profile revision delete was not rejected as immutable: %v", err)
	}
	if _, err := database.ExecContext(ctx, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"profile-invalid-json", "fixture-invalid", "v1", `not-json`, strings.Repeat("b", 64), now,
	); err == nil {
		t.Fatal("invalid profile JSON was accepted")
	}

	if _, err := database.ExecContext(ctx, `
		INSERT INTO default_profile_pointer
			(singleton, profile_name, revision_id, updated_at)
		VALUES (1, ?, ?, ?)`,
		"fixture", "profile-revision-1", now,
	); err != nil {
		t.Fatalf("insert default profile pointer: %v", err)
	}
	if _, err := database.ExecContext(ctx, `
		INSERT INTO default_profile_pointer
			(singleton, profile_name, revision_id, updated_at)
		VALUES (1, ?, ?, ?)`,
		"other", "profile-revision-1", now,
	); err == nil {
		t.Fatal("second default profile pointer was accepted")
	}

	if _, err := database.ExecContext(ctx, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"job-invalid-profile", strings.Repeat("c", 64), "mail-register", "acquire",
		"missing-profile", "queued", `{}`, now, now,
	); err == nil {
		t.Fatal("job with missing profile revision was accepted")
	}
}

func TestLeaseAndDeliveryIdempotencyConstraints(t *testing.T) {
	database := openTestDatabase(t)
	ctx := context.Background()
	now := time.Now().UTC()
	nowText := now.Format(time.RFC3339Nano)
	expiresText := now.Add(time.Minute).Format(time.RFC3339Nano)

	mustExec(t, database, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"profile-revision-1", "fixture", "v1", `{}`, strings.Repeat("a", 64), nowText,
	)
	mustExec(t, database, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"job-1", strings.Repeat("b", 64), "mail-register", "acquire",
		"profile-revision-1", "queued", `{}`, nowText, nowText,
	)
	mustExec(t, database, `
		INSERT INTO attempts
			(id, job_id, attempt_number, state, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		"attempt-1", "job-1", 1, "running", nowText,
	)
	mustExec(t, database, `
		INSERT INTO resource_leases
			(id, resource_type, resource_id, owner_job_id, owner_attempt_id, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"lease-1", "mailbox", "mailbox-1", "job-1", "attempt-1", expiresText, nowText,
	)
	if _, err := database.ExecContext(ctx, `
		INSERT INTO resource_leases
			(id, resource_type, resource_id, owner_job_id, owner_attempt_id, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"lease-2", "mailbox", "mailbox-1", "job-1", "attempt-1", expiresText, nowText,
	); err == nil {
		t.Fatal("second active lease for one resource was accepted")
	}
	mustExec(t, database, "UPDATE resource_leases SET released_at = ? WHERE id = ?", nowText, "lease-1")
	mustExec(t, database, `
		INSERT INTO resource_leases
			(id, resource_type, resource_id, owner_job_id, owner_attempt_id, expires_at, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"lease-2", "mailbox", "mailbox-1", "job-1", "attempt-1", expiresText, nowText,
	)

	mustExec(t, database, `
		INSERT INTO connectors
			(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"sink-fixture", "sink", "1.0.0", `{}`, nowText, nowText,
	)
	mustExec(t, database, `
		INSERT INTO sites
			(id, current_version, manifest_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?)`,
		"site-fixture", "1.0.0", `{}`, nowText, nowText,
	)
	mustExec(t, database, `
		INSERT INTO credentials
			(id, dedupe_key, site_id, protocol, platform, api_base_url, secret_ref,
			 payload_json, source_identity_ref, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"credential-1", strings.Repeat("d", 64), "site-fixture", "mail-register", "openai",
		"https://api.site.invalid", "env://EXAMPLE_UPSTREAM_KEY", `{}`, "identity-1", nowText,
	)
	if _, err := database.ExecContext(ctx, `
		INSERT INTO credentials
			(id, dedupe_key, site_id, protocol, platform, api_base_url, secret_ref,
			 payload_json, source_identity_ref, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"credential-duplicate", strings.Repeat("d", 64), "site-fixture", "mail-register", "openai",
		"https://api.site.invalid", "env://EXAMPLE_OTHER_KEY", `{}`, "identity-2", nowText,
	); err == nil {
		t.Fatal("duplicate credential dedupe key was accepted")
	}
	mustExec(t, database, `
		INSERT INTO sink_deliveries
			(id, credential_id, sink_id, mapping_json, idempotency_key, state,
			 attempt_count, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"delivery-1", "credential-1", "sink-fixture", `{}`, strings.Repeat("e", 64),
		"pending", 0, nowText, nowText,
	)
	if _, err := database.ExecContext(ctx, `
		INSERT INTO sink_deliveries
			(id, credential_id, sink_id, mapping_json, idempotency_key, state,
			 attempt_count, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"delivery-2", "credential-1", "sink-fixture", `{}`, strings.Repeat("e", 64),
		"pending", 0, nowText, nowText,
	); err == nil {
		t.Fatal("duplicate delivery idempotency key was accepted")
	}
}

func TestIdentityReservationSchemaIsPermanentAndClosed(t *testing.T) {
	databaseHandle := openTestDatabase(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	mustExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-identity-schema', 'identity-schema', 'v1', '{}', ?, ?)`,
		strings.Repeat("7", 64), now,
	)
	for index, jobID := range []string{"job-identity-schema-a", "job-identity-schema-b"} {
		mustExec(t, databaseHandle, `
			INSERT INTO jobs
				(id, idempotency_key, protocol, job_type, profile_revision_id, state,
				 resolved_config_json, created_at, updated_at)
			VALUES (?, ?, 'gh-session', 'produce-session', 'profile-identity-schema',
			        'queued', '{}', ?, ?)`,
			jobID, fmt.Sprintf("%064x", index+100), now, now,
		)
	}
	mustExec(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('identity-schema', 'gh-session', 'job-identity-schema-a',
		        'profile-identity-schema', 'reserved', 'identity_reserved', ?, ?)`,
		now, now,
	)
	requireExecRejected(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('identity-schema', 'gh-session', 'job-identity-schema-b',
		        'profile-identity-schema', 'reserved', 'identity_reserved', ?, ?)`,
		now, now,
	)
	requireExecRejected(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('identity-schema-second', 'gh-session', 'job-identity-schema-a',
		        'profile-identity-schema', 'reserved', 'identity_reserved', ?, ?)`,
		now, now,
	)
	requireExecRejected(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('private@example.invalid', 'gh-session', 'job-identity-schema-b',
		        'profile-identity-schema', 'reserved', 'identity_reserved', ?, ?)`,
		now, now,
	)
	requireExecRejected(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('identity-invalid-state', 'gh-session', 'job-identity-schema-b',
		        'profile-identity-schema', 'unknown', 'identity_reserved', ?, ?)`,
		now, now,
	)
	requireExecRejected(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('identity-invalid-reason', 'gh-session', 'job-identity-schema-b',
		        'profile-identity-schema', 'reserved', 'contains-private@example.invalid', ?, ?)`,
		now, now,
	)
	requireExecRejected(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('identity-invalid-pair', 'gh-session', 'job-identity-schema-b',
		        'profile-identity-schema', 'consumed', 'identity_reserved', ?, ?)`,
		now, now,
	)
	mustExec(t, databaseHandle, `
		UPDATE identity_reservations
		SET state = 'consumed', reason_code = 'github_session_created', updated_at = ?
		WHERE identity_ref = 'identity-schema'`, now,
	)
	requireExecRejected(t, databaseHandle, `
		UPDATE identity_reservations
		SET state = 'rejected', reason_code = 'github_duplicate_email', updated_at = ?
		WHERE identity_ref = 'identity-schema'`, now,
	)
	requireExecRejected(t, databaseHandle, `
		UPDATE identity_reservations
		SET owner_job_id = 'job-identity-schema-b'
		WHERE identity_ref = 'identity-schema'`,
	)
	requireExecRejected(t, databaseHandle,
		"DELETE FROM identity_reservations WHERE identity_ref = 'identity-schema'",
	)
}

func TestJobAttemptEventAndRegistryConstraints(t *testing.T) {
	database := openTestDatabase(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)

	mustExec(t, database, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"profile-revision-1", "fixture", "v1", `{}`, strings.Repeat("a", 64), now,
	)
	mustExec(t, database, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"job-1", strings.Repeat("b", 64), "mail-register", "acquire",
		"profile-revision-1", "queued", `{}`, now, now,
	)
	requireExecRejected(t, database, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"job-duplicate", strings.Repeat("b", 64), "mail-register", "acquire",
		"profile-revision-1", "queued", `{}`, now, now,
	)
	requireExecRejected(t, database, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"job-invalid-state", strings.Repeat("c", 64), "mail-register", "acquire",
		"profile-revision-1", "unknown", `{}`, now, now,
	)

	mustExec(t, database, `
		INSERT INTO attempts (id, job_id, attempt_number, state, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		"attempt-1", "job-1", 1, "running", now,
	)
	requireExecRejected(t, database, `
		INSERT INTO attempts (id, job_id, attempt_number, state, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		"attempt-duplicate", "job-1", 1, "running", now,
	)
	mustExec(t, database, `
		INSERT INTO events
			(job_id, attempt_id, sequence, stage, timestamp, severity, message, payload_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		"job-1", "attempt-1", 1, "running", now, "info", "started", `{}`,
	)
	requireExecRejected(t, database, `
		INSERT INTO events
			(job_id, attempt_id, sequence, stage, timestamp, severity, message, payload_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		"job-1", "attempt-1", 1, "running", now, "info", "duplicate", `{}`,
	)

	mustExec(t, database, `
		INSERT INTO registry_proposals
			(id, subject_kind, subject_id, version, state, proposal_json,
			 verification_json, content_sha256, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"proposal-1", "connector", "mail-fixture", "1.0.0", "verified", `{}`, `{}`,
		strings.Repeat("d", 64), now,
	)
	requireExecRejected(t, database, `
		INSERT INTO registry_proposals
			(id, subject_kind, subject_id, version, state, proposal_json,
			 verification_json, content_sha256, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"proposal-duplicate", "connector", "mail-fixture", "1.0.0", "verified", `{}`, `{}`,
		strings.Repeat("e", 64), now,
	)
	mustExec(t, database, `
		INSERT INTO registry_installations
			(id, subject_kind, subject_id, version, proposal_id, is_current, installed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"installation-1", "connector", "mail-fixture", "1.0.0", "proposal-1", 1, now,
	)
	requireExecRejected(t, database, `
		INSERT INTO registry_installations
			(id, subject_kind, subject_id, version, proposal_id, is_current, installed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"installation-2", "connector", "mail-fixture", "1.0.0", "proposal-1", 1, now,
	)
	mustExec(t, database, "UPDATE registry_installations SET is_current = 0 WHERE id = ?", "installation-1")
	mustExec(t, database, `
		INSERT INTO registry_installations
			(id, subject_kind, subject_id, version, proposal_id, is_current, installed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"installation-2", "connector", "mail-fixture", "1.0.0", "proposal-1", 1, now,
	)
}

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func mustExec(t *testing.T, executor sqlExecutor, query string, args ...any) {
	t.Helper()
	if _, err := executor.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("exec fixture SQL: %v", err)
	}
}

func requireExecRejected(t *testing.T, executor sqlExecutor, query string, args ...any) {
	t.Helper()
	if _, err := executor.ExecContext(context.Background(), query, args...); err == nil {
		t.Fatal("constraint violation was accepted")
	}
}
