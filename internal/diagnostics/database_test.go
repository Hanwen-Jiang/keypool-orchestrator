package diagnostics

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

var databaseDiagnosticTestTime = time.Date(2026, 7, 12, 5, 0, 0, 0, time.UTC)

func TestDatabaseServiceBuildsBundleFromSafePersistedProjection(t *testing.T) {
	fixture := openDatabaseDiagnosticFixture(t, true)
	destination := filepath.Join(t.TempDir(), "diagnostics", "bundle.json")
	service, err := NewDatabaseService(fixture.database, DatabaseServiceOptions{
		Now: func() time.Time { return databaseDiagnosticTestTime },
	})
	if err != nil {
		t.Fatalf("create database diagnostic service: %v", err)
	}
	bundle, err := service.Build(context.Background(), DatabaseBuildInput{
		RunID: fixture.runID, AttemptID: fixture.attemptID, Destination: destination,
	})
	if err != nil {
		t.Fatalf("build database diagnostic bundle: %v", err)
	}
	if bundle.Job.ID != fixture.runID || bundle.Job.AttemptID != fixture.attemptID ||
		bundle.Job.ProfileRevisionID != fixture.profileRevisionID || bundle.Job.State != "failed" {
		t.Fatalf("diagnostic job metadata=%#v", bundle.Job)
	}
	if bundle.SchemaVersions["profileStored"] != "v1" ||
		bundle.SchemaVersions["profileEffective"] != "v2" ||
		bundle.SchemaVersions["workerProtocol"] != "keypool.worker/v1" {
		t.Fatalf("diagnostic schema versions=%#v", bundle.SchemaVersions)
	}
	if bundle.Worker.ID != "worker-diagnostic" || bundle.Worker.Version != "2.3.4" ||
		!reflect.DeepEqual(bundle.Worker.ProtocolVersions, []string{"keypool.worker/v1"}) ||
		len(bundle.Worker.Capabilities) != 0 {
		t.Fatalf("diagnostic worker metadata=%#v", bundle.Worker)
	}
	wantFields := []string{"mail.address", "mail.tokenRef", "nested.enabled"}
	if !reflect.DeepEqual(bundle.ConfigFields, wantFields) {
		t.Fatalf("diagnostic config fields=%#v want %#v", bundle.ConfigFields, wantFields)
	}
	if len(bundle.Events) != 2 || bundle.Events[0].Sequence != 1 ||
		bundle.Events[0].Stage != "mail.poll" || bundle.Events[1].Category != "fatal" {
		t.Fatalf("diagnostic event metadata=%#v", bundle.Events)
	}
	if len(bundle.Artifacts) != 1 || bundle.Artifacts[0].Kind != "trace" ||
		bundle.Artifacts[0].SHA256 != strings.Repeat("a", 64) ||
		bundle.Artifacts[0].PathSHA256 == "" {
		t.Fatalf("diagnostic artifact evidence=%#v", bundle.Artifacts)
	}
	info, err := os.Stat(destination)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("database diagnostic mode=%v error=%v", info.Mode(), err)
	}
	encoded, err := os.ReadFile(destination)
	if err != nil {
		t.Fatalf("read database diagnostic bundle: %v", err)
	}
	for _, forbidden := range []string{
		"FIXTURE_RESOLVED_CONFIG_SECRET",
		"private.config@recipient.invalid",
		"FIXTURE_EVENT_MESSAGE_SECRET",
		"FIXTURE_EVENT_PAYLOAD_SECRET",
		"FIXTURE_ATTEMPT_ERROR_SECRET",
		"FIXTURE_ARTIFACT_METADATA_SECRET",
		"FIXTURE_CREDENTIAL_PAYLOAD_SECRET",
		"identity-diagnostic-private",
		"safe/trace-private-name.json",
		"sensitive/private-mail.json",
	} {
		if bytes.Contains(encoded, []byte(forbidden)) {
			t.Fatalf("database diagnostic bundle contains forbidden persisted data")
		}
	}
	var persisted Bundle
	if err := json.Unmarshal(encoded, &persisted); err != nil {
		t.Fatalf("decode database diagnostic bundle: %v", err)
	}
	if persisted.ContentSHA256 != bundle.ContentSHA256 || persisted.GeneratedAt != bundle.GeneratedAt {
		t.Fatalf("persisted diagnostic summary does not match returned bundle")
	}
}

func TestDatabaseServiceRejectsMismatchAndBoundsWithoutOutput(t *testing.T) {
	tests := []struct {
		name      string
		options   DatabaseServiceOptions
		attemptID string
		wantError string
	}{
		{
			name:      "run attempt mismatch",
			attemptID: "attempt-diagnostic-other",
			wantError: "does not belong",
		},
		{
			name:      "config size",
			options:   DatabaseServiceOptions{MaxConfigBytes: 32},
			wantError: "config",
		},
		{
			name:      "event overflow",
			options:   DatabaseServiceOptions{MaxEvents: 1},
			wantError: "event",
		},
		{
			name:      "artifact overflow",
			options:   DatabaseServiceOptions{MaxArtifacts: 1},
			wantError: "artifact",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := openDatabaseDiagnosticFixture(t, true)
			test.options.Now = func() time.Time { return databaseDiagnosticTestTime }
			service, err := NewDatabaseService(fixture.database, test.options)
			if err != nil {
				t.Fatalf("create bounded diagnostic service: %v", err)
			}
			attemptID := test.attemptID
			if attemptID == "" {
				attemptID = fixture.attemptID
			}
			destination := filepath.Join(t.TempDir(), "must-not-exist", "bundle.json")
			_, err = service.Build(context.Background(), DatabaseBuildInput{
				RunID: fixture.runID, AttemptID: attemptID, Destination: destination,
			})
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), test.wantError) {
				t.Fatalf("bounded diagnostic error=%v want substring %q", err, test.wantError)
			}
			if _, statErr := os.Lstat(destination); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("failed diagnostic build created output: %v", statErr)
			}
		})
	}
}

func TestDatabaseServiceOmitsWorkerProtocolWithoutPersistedIdentity(t *testing.T) {
	fixture := openDatabaseDiagnosticFixture(t, false)
	destination := filepath.Join(t.TempDir(), "bundle.json")
	service, err := NewDatabaseService(fixture.database, DatabaseServiceOptions{
		Now: func() time.Time { return databaseDiagnosticTestTime },
	})
	if err != nil {
		t.Fatalf("create identity-free diagnostic service: %v", err)
	}
	bundle, err := service.Build(context.Background(), DatabaseBuildInput{
		RunID: fixture.runID, AttemptID: fixture.attemptID, Destination: destination,
	})
	if err != nil {
		t.Fatalf("build identity-free diagnostic bundle: %v", err)
	}
	if _, exists := bundle.SchemaVersions["workerProtocol"]; exists ||
		bundle.Worker.ID != "" || bundle.Worker.Version != "" ||
		len(bundle.Worker.ProtocolVersions) != 0 || len(bundle.Worker.Capabilities) != 0 {
		t.Fatalf("identity-free diagnostic worker metadata=%#v schemas=%#v", bundle.Worker, bundle.SchemaVersions)
	}
}

type databaseDiagnosticFixture struct {
	database          *sql.DB
	runID             string
	attemptID         string
	profileRevisionID string
}

func openDatabaseDiagnosticFixture(t *testing.T, workerIdentity bool) databaseDiagnosticFixture {
	t.Helper()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open database diagnostic fixture: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := databaseDiagnosticTestTime.Add(-time.Minute).Format(time.RFC3339Nano)
	profileRevisionID := "profile-diagnostic"
	runID := "run-diagnostic"
	attemptID := "attempt-diagnostic"
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, 'diagnostic', 'v1', '{}', ?, ?)`,
		profileRevisionID, strings.Repeat("1", 64), now,
	)
	resolvedConfig := `{"mail":{"address":"private.config@recipient.invalid","tokenRef":"env://FIXTURE_MAIL_TOKEN"},"nested":{"enabled":true},"requestBody":{"raw":"FIXTURE_RESOLVED_CONFIG_SECRET"}}`
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, effective_schema_version, effective_config_sha256,
			 created_at, updated_at, terminal_at)
		VALUES (?, ?, 'mail-register', 'site.register', ?, 'failed', ?, 'v2', ?, ?, ?, ?)`,
		runID, strings.Repeat("2", 64), profileRevisionID, resolvedConfig,
		strings.Repeat("3", 64), now, now, now,
	)
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO identity_reservations
			(identity_ref, protocol, owner_job_id, profile_revision_id, state,
			 reason_code, created_at, updated_at)
		VALUES ('identity-diagnostic-private', 'mail-register', ?, ?, 'reserved',
		        'identity_reserved', ?, ?)`,
		runID, profileRevisionID, now, now,
	)
	workerID, workerVersion := any(nil), any(nil)
	if workerIdentity {
		workerID, workerVersion = "worker-diagnostic", "2.3.4"
	}
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO attempts
			(id, job_id, attempt_number, state, worker_id, worker_version,
			 error_category, error_json, created_at, started_at, finished_at)
		VALUES (?, ?, 1, 'failed', ?, ?, 'fatal', ?, ?, ?, ?)`,
		attemptID, runID, workerID, workerVersion,
		`{"message":"FIXTURE_ATTEMPT_ERROR_SECRET"}`, now, now, now,
	)
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES ('run-diagnostic-other', ?, 'mail-register', 'site.register', ?, 'running', '{}', ?, ?)`,
		strings.Repeat("4", 64), profileRevisionID, now, now,
	)
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO attempts(id, job_id, attempt_number, state, created_at, started_at)
		VALUES ('attempt-diagnostic-other', 'run-diagnostic-other', 1, 'running', ?, ?)`, now, now)
	for sequence, event := range []struct {
		stage    string
		severity string
		category any
	}{
		{stage: "mail.poll", severity: "info"},
		{stage: "site.create-key", severity: "error", category: "fatal"},
	} {
		mustDatabaseDiagnosticExec(t, databaseHandle, `
			INSERT INTO events
				(job_id, attempt_id, sequence, stage, timestamp, severity, category,
				 message, progress_json, payload_json)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			runID, attemptID, sequence+1, event.stage, now, event.severity, event.category,
			"FIXTURE_EVENT_MESSAGE_SECRET", `{"current":1,"total":2}`,
			`{"private":"FIXTURE_EVENT_PAYLOAD_SECRET"}`,
		)
	}
	for _, artifact := range []struct {
		id        string
		kind      string
		path      string
		hash      string
		size      int64
		sensitive int
	}{
		{
			id: "artifact-safe", kind: "trace", path: "safe/trace-private-name.json",
			hash: strings.Repeat("a", 64), size: 100,
		},
		{
			id: "artifact-sensitive", kind: "mail", path: "sensitive/private-mail.json",
			hash: strings.Repeat("b", 64), size: 200, sensitive: 1,
		},
	} {
		mustDatabaseDiagnosticExec(t, databaseHandle, `
			INSERT INTO artifacts
				(id, job_id, attempt_id, kind, relative_path, content_sha256,
				 size_bytes, sensitive, metadata_json, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			artifact.id, runID, attemptID, artifact.kind, artifact.path, artifact.hash,
			artifact.size, artifact.sensitive,
			`{"private":"FIXTURE_ARTIFACT_METADATA_SECRET"}`, now,
		)
	}
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('site-diagnostic', '1.0.0', '{}', ?, ?)`, now, now)
	mustDatabaseDiagnosticExec(t, databaseHandle, `
		INSERT INTO credentials
			(id, dedupe_key, site_id, protocol, platform, api_base_url, secret_ref,
			 payload_json, source_identity_ref, created_at)
		VALUES ('credential-diagnostic', ?, 'site-diagnostic', 'mail-register', 'openai',
		        'https://api.site.invalid/v1', 'env://FIXTURE_DIAGNOSTIC_KEY', ?,
		        'identity-diagnostic', ?)`,
		strings.Repeat("c", 64), `{"private":"FIXTURE_CREDENTIAL_PAYLOAD_SECRET"}`, now,
	)
	return databaseDiagnosticFixture{
		database: databaseHandle, runID: runID, attemptID: attemptID,
		profileRevisionID: profileRevisionID,
	}
}

func mustDatabaseDiagnosticExec(
	t *testing.T,
	databaseHandle *sql.DB,
	query string,
	arguments ...any,
) {
	t.Helper()
	if _, err := databaseHandle.ExecContext(context.Background(), query, arguments...); err != nil {
		t.Fatalf("seed database diagnostic fixture: %v", err)
	}
}
