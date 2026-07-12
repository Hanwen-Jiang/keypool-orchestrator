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
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/importer"
)

var legacyCLITestTime = time.Date(2026, 7, 12, 4, 0, 0, 0, time.UTC)

func TestLegacyImportRequiresConfirmationBeforeFilesystemOrDatabaseAccess(t *testing.T) {
	directory := t.TempDir()
	databasePath := filepath.Join(directory, "not-created", "keypool.db")
	secretDirectory := filepath.Join(directory, "not-created", "secrets")
	missingSource := filepath.Join(directory, "missing-source.json")
	stdout, _, err := executeLegacyCLI(t, databasePath,
		"legacy", "import",
		"--source", missingSource,
		"--profile-revision", "profile-not-read",
		"--site-version", "1.0.0",
		"--secret-directory", secretDirectory,
		"--sink-id", "sink-not-read",
		"--mapping-json", `{not-json`,
	)
	if err == nil || !strings.Contains(err.Error(), "--confirm-import") {
		t.Fatalf("unconfirmed legacy import error=%v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("unconfirmed legacy import wrote stdout: %s", stdout.String())
	}
	for _, path := range []string{databasePath, secretDirectory} {
		if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("unconfirmed legacy import created %s: %v", path, statErr)
		}
	}
}

func TestLegacyImportQueuesSafeResultAndReplaysPersistedSources(t *testing.T) {
	fixture := openLegacyCLIFixture(t)
	sourcePath := filepath.Join(t.TempDir(), "legacy.json")
	source := []byte(`{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_CLI_LEGACY_KEY","group_id":"default","email":"private.cli@recipient.invalid"}`)
	if err := os.WriteFile(sourcePath, source, 0o600); err != nil {
		t.Fatalf("write legacy CLI source: %v", err)
	}
	secretDirectory := filepath.Join(t.TempDir(), "legacy-secrets")
	args := []string{
		"legacy", "import",
		"--source", sourcePath,
		"--profile-revision", fixture.profileRevisionID,
		"--site-version", fixture.siteVersion,
		"--secret-directory", secretDirectory,
		"--sink-id", fixture.sinkID,
		"--mapping-json", `{"mode":"local","private":"FIXTURE_CLI_MAPPING_PRIVATE"}`,
		"--confirm-import",
	}
	stdout, stderr, err := executeLegacyCLI(t, fixture.databasePath, args...)
	if err != nil {
		t.Fatalf("execute confirmed legacy CLI import: %v stderr=%s", err, stderr.String())
	}
	var result struct {
		SchemaVersion         string          `json:"schemaVersion"`
		Report                importer.Report `json:"report"`
		QueuedCredentialCount int             `json:"queuedCredentialCount"`
		QueuedDeliveryCount   int             `json:"queuedDeliveryCount"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode legacy CLI result: %v output=%s", err, stdout.String())
	}
	if result.SchemaVersion != "v1" || result.Report.InputCount != 1 ||
		result.Report.ImportedCount != 1 || result.QueuedCredentialCount != 1 ||
		result.QueuedDeliveryCount != 1 {
		t.Fatalf("legacy CLI result=%#v", result)
	}
	if current, err := os.ReadFile(sourcePath); err != nil || !bytes.Equal(current, source) {
		t.Fatalf("legacy CLI source changed error=%v", err)
	}
	assertLegacyCLITableCount(t, fixture.database, "credentials", 1)
	assertLegacyCLITableCount(t, fixture.database, "sink_deliveries", 1)
	assertLegacyCLITableCount(t, fixture.database, "legacy_import_records", 1)
	assertLegacyCLISecretMode(t, fixture.database, secretDirectory)
	assertLegacyCLIOutputSafe(t, stdout.String()+stderr.String(), []string{
		"FIXTURE_CLI_LEGACY_KEY",
		"private.cli@recipient.invalid",
		"FIXTURE_CLI_MAPPING_PRIVATE",
		sourcePath,
		secretDirectory,
		"file://",
	})

	replayedStdout, replayedStderr, err := executeLegacyCLI(t, fixture.databasePath, args...)
	if err != nil {
		t.Fatalf("replay confirmed legacy CLI import: %v stderr=%s", err, replayedStderr.String())
	}
	var replayed struct {
		SchemaVersion         string          `json:"schemaVersion"`
		Report                importer.Report `json:"report"`
		QueuedCredentialCount int             `json:"queuedCredentialCount"`
		QueuedDeliveryCount   int             `json:"queuedDeliveryCount"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(replayedStdout.Bytes()), &replayed); err != nil {
		t.Fatalf("decode replayed legacy CLI result: %v", err)
	}
	if replayed.Report.DuplicateSourceCount != 1 || replayed.Report.ImportedCount != 0 ||
		replayed.QueuedCredentialCount != 0 || replayed.QueuedDeliveryCount != 0 {
		t.Fatalf("replayed legacy CLI result=%#v", replayed)
	}
	assertLegacyCLITableCount(t, fixture.database, "credentials", 1)
	assertLegacyCLITableCount(t, fixture.database, "sink_deliveries", 1)
	assertLegacyCLITableCount(t, fixture.database, "legacy_import_records", 1)
}

func TestLegacyImportRejectsTrailingMappingBeforeCreatingSecretDirectory(t *testing.T) {
	fixture := openLegacyCLIFixture(t)
	sourcePath := filepath.Join(t.TempDir(), "legacy.json")
	if err := os.WriteFile(sourcePath, []byte(`{}`), 0o600); err != nil {
		t.Fatalf("write mapping rejection source: %v", err)
	}
	secretDirectory := filepath.Join(t.TempDir(), "not-created-secrets")
	stdout, _, err := executeLegacyCLI(t, fixture.databasePath,
		"legacy", "import",
		"--source", sourcePath,
		"--profile-revision", fixture.profileRevisionID,
		"--site-version", fixture.siteVersion,
		"--secret-directory", secretDirectory,
		"--sink-id", fixture.sinkID,
		"--mapping-json", `{} {}`,
		"--confirm-import",
	)
	if err == nil || !strings.Contains(err.Error(), "trailing JSON") {
		t.Fatalf("trailing legacy mapping error=%v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("trailing legacy mapping wrote stdout: %s", stdout.String())
	}
	if _, statErr := os.Lstat(secretDirectory); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("trailing legacy mapping created secret directory: %v", statErr)
	}
	assertLegacyCLITableCount(t, fixture.database, "credentials", 0)
	assertLegacyCLITableCount(t, fixture.database, "sink_deliveries", 0)
	assertLegacyCLITableCount(t, fixture.database, "legacy_import_records", 0)
}

type legacyCLIFixture struct {
	database          *sql.DB
	databasePath      string
	profileRevisionID string
	siteVersion       string
	sinkID            string
}

func openLegacyCLIFixture(t *testing.T) legacyCLIFixture {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "keypool.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open legacy CLI database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	profileConfig := `{"protocol":"mail-register","sites":{"selected":["fixture-site"]},"sinks":{"selected":["sink-import"]}}`
	now := legacyCLITestTime.Format(time.RFC3339Nano)
	mustLegacyCLIExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-cli-import', 'cli-import', 'v1', ?, ?, ?)`,
		profileConfig, strings.Repeat("a", 64), now,
	)
	mustLegacyCLIExec(t, databaseHandle, `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('fixture-site', '1.2.3', '{}', ?, ?)`, now, now)
	mustLegacyCLIExec(t, databaseHandle, `
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES ('sink-import', 'sink', '1.0.0', '{}', ?, ?)`, now, now)
	return legacyCLIFixture{
		database:          databaseHandle,
		databasePath:      databasePath,
		profileRevisionID: "profile-cli-import",
		siteVersion:       "1.2.3",
		sinkID:            "sink-import",
	}
}

func executeLegacyCLI(t *testing.T, databasePath string, args ...string) (*bytes.Buffer, *bytes.Buffer, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DatabasePath: databasePath,
		Stdout:       &stdout,
		Stderr:       &stderr,
		Now:          func() time.Time { return legacyCLITestTime },
	})
	root.SetArgs(args)
	err := root.ExecuteContext(context.Background())
	return &stdout, &stderr, err
}

func mustLegacyCLIExec(t *testing.T, databaseHandle *sql.DB, query string, arguments ...any) {
	t.Helper()
	if _, err := databaseHandle.ExecContext(context.Background(), query, arguments...); err != nil {
		t.Fatalf("seed legacy CLI fixture: %v", err)
	}
}

func assertLegacyCLITableCount(t *testing.T, databaseHandle *sql.DB, table string, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
		t.Fatalf("count legacy CLI table %s: %v", table, err)
	}
	if count != want {
		t.Fatalf("legacy CLI table %s count=%d want %d", table, count, want)
	}
}

func assertLegacyCLISecretMode(t *testing.T, databaseHandle *sql.DB, directory string) {
	t.Helper()
	directoryInfo, err := os.Stat(directory)
	if err != nil || directoryInfo.Mode().Perm() != 0o700 {
		t.Fatalf("legacy CLI secret directory mode=%v error=%v", directoryInfo.Mode(), err)
	}
	var reference string
	if err := databaseHandle.QueryRow("SELECT secret_ref FROM credentials").Scan(&reference); err != nil {
		t.Fatalf("load legacy CLI secret reference: %v", err)
	}
	path := strings.TrimPrefix(reference, "file://")
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("legacy CLI secret file mode=%v error=%v", info.Mode(), err)
	}
}

func assertLegacyCLIOutputSafe(t *testing.T, output string, forbidden []string) {
	t.Helper()
	for _, value := range forbidden {
		if strings.Contains(output, value) {
			t.Fatalf("legacy CLI output contains forbidden value")
		}
	}
}
