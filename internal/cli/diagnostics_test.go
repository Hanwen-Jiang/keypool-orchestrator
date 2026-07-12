package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

var diagnosticCLITestTime = time.Date(2026, 7, 12, 6, 0, 0, 0, time.UTC)

func TestDiagnosticsBuildWritesStableBundleAndSafeSummary(t *testing.T) {
	fixture := openDiagnosticCLIFixture(t)
	firstDestination := filepath.Join(t.TempDir(), "first", "bundle.json")
	firstStdout, firstStderr, err := executeDiagnosticCLI(t, fixture.databasePath,
		"diagnostics", "build",
		"--run-id", fixture.runID,
		"--attempt-id", fixture.attemptID,
		"--output", firstDestination,
	)
	if err != nil {
		t.Fatalf("execute diagnostic CLI build: %v stderr=%s", err, firstStderr.String())
	}
	first := decodeDiagnosticCLISummary(t, firstStdout.Bytes())
	if first.SchemaVersion != "v1" || first.GeneratedAt != diagnosticCLITestTime.Format(time.RFC3339Nano) ||
		first.ContentSHA256 == "" || first.EventCount != 1 || first.ArtifactCount != 1 {
		t.Fatalf("diagnostic CLI summary=%#v", first)
	}
	firstInfo, err := os.Stat(firstDestination)
	if err != nil || firstInfo.Mode().Perm() != 0o600 {
		t.Fatalf("diagnostic CLI output mode=%v error=%v", firstInfo.Mode(), err)
	}
	firstBundle, err := os.ReadFile(firstDestination)
	if err != nil {
		t.Fatalf("read diagnostic CLI bundle: %v", err)
	}
	assertDiagnosticCLIContentSafe(t, firstStdout.String()+firstStderr.String()+string(firstBundle), []string{
		"FIXTURE_DIAGNOSTIC_CLI_CONFIG_VALUE",
		"FIXTURE_DIAGNOSTIC_CLI_EVENT_MESSAGE",
		"FIXTURE_DIAGNOSTIC_CLI_EVENT_PAYLOAD",
		"FIXTURE_DIAGNOSTIC_CLI_ARTIFACT_METADATA",
		"safe/diagnostic-cli-trace.json",
		"sensitive/diagnostic-cli-mail.json",
	})
	assertDiagnosticCLIContentSafe(t, firstStdout.String()+firstStderr.String(), []string{firstDestination})

	secondDestination := filepath.Join(t.TempDir(), "second", "bundle.json")
	secondStdout, secondStderr, err := executeDiagnosticCLI(t, fixture.databasePath,
		"diagnostics", "build",
		"--run-id", fixture.runID,
		"--attempt-id", fixture.attemptID,
		"--output", secondDestination,
	)
	if err != nil {
		t.Fatalf("repeat diagnostic CLI build: %v stderr=%s", err, secondStderr.String())
	}
	second := decodeDiagnosticCLISummary(t, secondStdout.Bytes())
	secondBundle, err := os.ReadFile(secondDestination)
	if err != nil {
		t.Fatalf("read repeated diagnostic CLI bundle: %v", err)
	}
	if second.ContentSHA256 != first.ContentSHA256 || !bytes.Equal(secondBundle, firstBundle) {
		t.Fatalf("repeated diagnostic CLI bundle is not stable")
	}
}

func TestDiagnosticsBuildRejectsMismatchedAttemptWithoutOutput(t *testing.T) {
	fixture := openDiagnosticCLIFixture(t)
	destination := filepath.Join(t.TempDir(), "must-not-exist", "bundle.json")
	stdout, _, err := executeDiagnosticCLI(t, fixture.databasePath,
		"diagnostics", "build",
		"--run-id", fixture.runID,
		"--attempt-id", "attempt-diagnostic-cli-other",
		"--output", destination,
	)
	if err == nil || !strings.Contains(err.Error(), "does not belong") {
		t.Fatalf("mismatched diagnostic CLI error=%v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("mismatched diagnostic CLI wrote stdout: %s", stdout.String())
	}
	if _, statErr := os.Lstat(destination); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("mismatched diagnostic CLI created output: %v", statErr)
	}
}

func TestDiagnosticsBuildDoesNotCreateMissingDatabase(t *testing.T) {
	directory := t.TempDir()
	databasePath := filepath.Join(directory, "missing", "keypool.db")
	destination := filepath.Join(directory, "bundle.json")
	stdout, _, err := executeDiagnosticCLI(t, databasePath,
		"diagnostics", "build",
		"--run-id", "run-missing",
		"--attempt-id", "attempt-missing",
		"--output", destination,
	)
	if err == nil {
		t.Fatal("diagnostic CLI created a missing database")
	}
	if stdout.Len() != 0 {
		t.Fatalf("missing diagnostic database wrote stdout: %s", stdout.String())
	}
	for _, path := range []string{databasePath, destination} {
		if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("missing diagnostic database created %s: %v", path, statErr)
		}
	}
}

type diagnosticCLISummary struct {
	SchemaVersion string `json:"schemaVersion"`
	GeneratedAt   string `json:"generatedAt"`
	ContentSHA256 string `json:"contentSha256"`
	EventCount    int    `json:"eventCount"`
	ArtifactCount int    `json:"artifactCount"`
}

type diagnosticCLIFixture struct {
	databasePath string
	runID        string
	attemptID    string
}

func openDiagnosticCLIFixture(t *testing.T) diagnosticCLIFixture {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "keypool.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open diagnostic CLI database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := diagnosticCLITestTime.Add(-time.Minute).Format(time.RFC3339Nano)
	mustDiagnosticCLIExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-diagnostic-cli', 'diagnostic-cli', 'v1', '{}', ?, ?)`,
		strings.Repeat("1", 64), now,
	)
	resolvedConfig := `{"public":{"enabled":true,"value":"FIXTURE_DIAGNOSTIC_CLI_CONFIG_VALUE"}}`
	mustDiagnosticCLIExec(t, databaseHandle, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, effective_schema_version, created_at, updated_at)
		VALUES ('run-diagnostic-cli', ?, 'mail-register', 'site.register',
		        'profile-diagnostic-cli', 'failed', ?, 'v1', ?, ?)`,
		strings.Repeat("2", 64), resolvedConfig, now, now,
	)
	mustDiagnosticCLIExec(t, databaseHandle, `
		INSERT INTO attempts
			(id, job_id, attempt_number, state, worker_id, worker_version,
			 created_at, started_at, finished_at)
		VALUES ('attempt-diagnostic-cli', 'run-diagnostic-cli', 1, 'failed',
		        'worker-diagnostic-cli', '1.0.0', ?, ?, ?)`, now, now, now)
	mustDiagnosticCLIExec(t, databaseHandle, `
		INSERT INTO events
			(job_id, attempt_id, sequence, stage, timestamp, severity, message, payload_json)
		VALUES ('run-diagnostic-cli', 'attempt-diagnostic-cli', 1, 'fixture.stage', ?,
		        'error', 'FIXTURE_DIAGNOSTIC_CLI_EVENT_MESSAGE', ?)`,
		now, `{"private":"FIXTURE_DIAGNOSTIC_CLI_EVENT_PAYLOAD"}`,
	)
	for _, artifact := range []struct {
		id        string
		kind      string
		path      string
		hash      string
		sensitive int
	}{
		{
			id: "artifact-diagnostic-cli-safe", kind: "trace",
			path: "safe/diagnostic-cli-trace.json", hash: strings.Repeat("a", 64),
		},
		{
			id: "artifact-diagnostic-cli-sensitive", kind: "mail",
			path: "sensitive/diagnostic-cli-mail.json", hash: strings.Repeat("b", 64), sensitive: 1,
		},
	} {
		mustDiagnosticCLIExec(t, databaseHandle, `
			INSERT INTO artifacts
				(id, job_id, attempt_id, kind, relative_path, content_sha256,
				 size_bytes, sensitive, metadata_json, created_at)
			VALUES (?, 'run-diagnostic-cli', 'attempt-diagnostic-cli', ?, ?, ?, 10, ?, ?, ?)`,
			artifact.id, artifact.kind, artifact.path, artifact.hash, artifact.sensitive,
			`{"private":"FIXTURE_DIAGNOSTIC_CLI_ARTIFACT_METADATA"}`, now,
		)
	}
	mustDiagnosticCLIExec(t, databaseHandle, `
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES ('run-diagnostic-cli-other', ?, 'mail-register', 'site.register',
		        'profile-diagnostic-cli', 'running', '{}', ?, ?)`,
		strings.Repeat("3", 64), now, now,
	)
	mustDiagnosticCLIExec(t, databaseHandle, `
		INSERT INTO attempts(id, job_id, attempt_number, state, created_at, started_at)
		VALUES ('attempt-diagnostic-cli-other', 'run-diagnostic-cli-other', 1, 'running', ?, ?)`,
		now, now,
	)
	return diagnosticCLIFixture{
		databasePath: databasePath,
		runID:        "run-diagnostic-cli",
		attemptID:    "attempt-diagnostic-cli",
	}
}

func executeDiagnosticCLI(
	t *testing.T,
	databasePath string,
	args ...string,
) (*bytes.Buffer, *bytes.Buffer, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DatabasePath: databasePath,
		Stdout:       &stdout,
		Stderr:       &stderr,
		Now:          func() time.Time { return diagnosticCLITestTime },
	})
	root.SetArgs(args)
	err := root.ExecuteContext(context.Background())
	return &stdout, &stderr, err
}

func decodeDiagnosticCLISummary(t *testing.T, encoded []byte) diagnosticCLISummary {
	t.Helper()
	var result diagnosticCLISummary
	if err := json.Unmarshal(bytes.TrimSpace(encoded), &result); err != nil {
		t.Fatalf("decode diagnostic CLI summary: %v output=%s", err, encoded)
	}
	return result
}

func mustDiagnosticCLIExec(t *testing.T, databaseHandle *sql.DB, query string, arguments ...any) {
	t.Helper()
	if _, err := databaseHandle.ExecContext(context.Background(), query, arguments...); err != nil {
		t.Fatalf("seed diagnostic CLI fixture: %v", err)
	}
}

func assertDiagnosticCLIContentSafe(t *testing.T, content string, forbidden []string) {
	t.Helper()
	for _, value := range forbidden {
		if strings.Contains(content, value) {
			t.Fatalf("diagnostic CLI content contains forbidden value")
		}
	}
}
