package importer

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

var databaseImportTestTime = time.Date(2026, 7, 12, 3, 0, 0, 0, time.UTC)

func TestDatabaseServiceImportsAndReplaysWithoutSourceMutation(t *testing.T) {
	fixture := openDatabaseImportFixture(t, databaseImportFixtureOptions{})
	sourceDirectory := t.TempDir()
	jsonlPath := filepath.Join(sourceDirectory, "legacy.jsonl")
	jsonPath := filepath.Join(sourceDirectory, "legacy.json")
	csvPath := filepath.Join(sourceDirectory, "legacy.csv")
	writeImportFixture(t, jsonlPath, `{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_DATABASE_KEY_A","group_id":"primary","email":"private.fixture@recipient.invalid"}`+"\n")
	writeImportFixture(t, jsonPath, `{"accounts":[{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","api_key":"FIXTURE_DATABASE_KEY_A","group_id":"primary","note":"same credential from another source"}]}`)
	writeImportFixture(t, csvPath, strings.Join([]string{
		"site_id,api_base_url,key,group_id,platform",
		"fixture-site,https://api.fixture-site.invalid/v1,FIXTURE_DATABASE_KEY_B,backup,openai",
	}, "\n")+"\n")
	paths := []string{jsonlPath, jsonPath, csvPath}
	originals := make(map[string][]byte, len(paths))
	for _, path := range paths {
		originals[path] = mustReadImportFile(t, path)
	}
	secretDirectory := filepath.Join(t.TempDir(), "imported-secrets")

	service, err := NewDatabaseService(fixture.database, DatabaseServiceOptions{
		Now: func() time.Time { return databaseImportTestTime },
	})
	if err != nil {
		t.Fatalf("create database import service: %v", err)
	}
	input := DatabaseImportInput{
		SourcePaths:       paths,
		ProfileRevisionID: fixture.profileRevisionID,
		SiteVersion:       fixture.siteVersion,
		SecretDirectory:   secretDirectory,
		SinkID:            fixture.sinkID,
		Mapping:           map[string]any{"mode": "local", "groups": []any{"primary"}},
	}
	result, err := service.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("execute database import: %v", err)
	}
	if result.Report.InputCount != 3 || result.Report.ImportedCount != 2 ||
		result.Report.DuplicateCredentialCount != 1 || result.Report.DuplicateSourceCount != 0 ||
		result.QueuedCredentialCount != 2 || result.QueuedDeliveryCount != 2 {
		t.Fatalf("database import result=%#v", result)
	}
	assertImportTableCount(t, fixture.database, "credentials", 2)
	assertImportTableCount(t, fixture.database, "sink_deliveries", 2)
	assertImportTableCount(t, fixture.database, "legacy_import_records", 3)
	for _, path := range paths {
		if current := mustReadImportFile(t, path); string(current) != string(originals[path]) {
			t.Fatalf("database import modified source %s", path)
		}
	}
	assertImportedSecretsRestricted(t, fixture.database, secretDirectory, 2)
	assertDatabaseImportProjectionSafe(t, fixture.database, result, append(paths,
		"FIXTURE_DATABASE_KEY_A",
		"FIXTURE_DATABASE_KEY_B",
		"private.fixture@recipient.invalid",
		secretDirectory,
	), append(paths,
		"FIXTURE_DATABASE_KEY_A",
		"FIXTURE_DATABASE_KEY_B",
		"private.fixture@recipient.invalid",
	))

	restarted, err := NewDatabaseService(fixture.database, DatabaseServiceOptions{
		Now: func() time.Time { return databaseImportTestTime.Add(time.Minute) },
	})
	if err != nil {
		t.Fatalf("restart database import service: %v", err)
	}
	replayed, err := restarted.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("replay database import: %v", err)
	}
	if replayed.Report.InputCount != 3 || replayed.Report.DuplicateSourceCount != 3 ||
		replayed.Report.ImportedCount != 0 || replayed.QueuedCredentialCount != 0 ||
		replayed.QueuedDeliveryCount != 0 {
		t.Fatalf("replayed database import=%#v", replayed)
	}
	assertImportTableCount(t, fixture.database, "credentials", 2)
	assertImportTableCount(t, fixture.database, "sink_deliveries", 2)
	assertImportTableCount(t, fixture.database, "legacy_import_records", 3)

	persistedDuplicatePath := filepath.Join(sourceDirectory, "persisted-duplicate.json")
	writeImportFixture(t, persistedDuplicatePath, `{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_DATABASE_KEY_A","group_id":"primary","note":"new source after restart"}`)
	persistedDuplicate, err := restarted.Execute(context.Background(), DatabaseImportInput{
		SourcePaths:       []string{persistedDuplicatePath},
		ProfileRevisionID: fixture.profileRevisionID,
		SiteVersion:       fixture.siteVersion,
		SecretDirectory:   secretDirectory,
		SinkID:            fixture.sinkID,
		Mapping:           input.Mapping,
	})
	if err != nil {
		t.Fatalf("import persisted credential duplicate: %v", err)
	}
	if persistedDuplicate.Report.DuplicateCredentialCount != 1 ||
		persistedDuplicate.Report.ImportedCount != 0 ||
		persistedDuplicate.QueuedCredentialCount != 0 ||
		persistedDuplicate.QueuedDeliveryCount != 0 {
		t.Fatalf("persisted credential duplicate result=%#v", persistedDuplicate)
	}
	assertImportTableCount(t, fixture.database, "legacy_import_records", 4)
}

func TestDatabaseServiceRejectsProfileSiteVersionAndSinkMismatches(t *testing.T) {
	tests := []struct {
		name           string
		fixtureOptions databaseImportFixtureOptions
		sinkID         string
		wantError      string
	}{
		{
			name: "profile protocol",
			fixtureOptions: databaseImportFixtureOptions{
				profileProtocol: "gh-session",
			},
			wantError: "protocol",
		},
		{
			name: "site selection",
			fixtureOptions: databaseImportFixtureOptions{
				selectedSiteID: "other-site",
			},
			wantError: "selected",
		},
		{
			name: "site version",
			fixtureOptions: databaseImportFixtureOptions{
				installedSiteVersion: "9.9.9",
			},
			wantError: "version",
		},
		{
			name: "sink selection",
			fixtureOptions: databaseImportFixtureOptions{
				selectedSinkID: "sink-other",
			},
			wantError: "selected",
		},
		{
			name: "sink installation",
			fixtureOptions: databaseImportFixtureOptions{
				selectedSinkID: "sink-missing",
			},
			sinkID:    "sink-missing",
			wantError: "installed",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := openDatabaseImportFixture(t, test.fixtureOptions)
			path := filepath.Join(t.TempDir(), "legacy.json")
			writeImportFixture(t, path, `{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_MISMATCH_KEY","group_id":"default"}`)
			service, err := NewDatabaseService(fixture.database, DatabaseServiceOptions{
				Now: func() time.Time { return databaseImportTestTime },
			})
			if err != nil {
				t.Fatalf("create mismatch service: %v", err)
			}
			sinkID := test.sinkID
			if sinkID == "" {
				sinkID = fixture.sinkID
			}
			_, err = service.Execute(context.Background(), DatabaseImportInput{
				SourcePaths:       []string{path},
				ProfileRevisionID: fixture.profileRevisionID,
				SiteVersion:       fixture.siteVersion,
				SecretDirectory:   filepath.Join(t.TempDir(), "secrets"),
				SinkID:            sinkID,
				Mapping:           map[string]any{"mode": "local"},
			})
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), test.wantError) {
				t.Fatalf("mismatch error=%v want substring %q", err, test.wantError)
			}
			assertImportTableCount(t, fixture.database, "credentials", 0)
			assertImportTableCount(t, fixture.database, "sink_deliveries", 0)
			assertImportTableCount(t, fixture.database, "legacy_import_records", 0)
		})
	}
}

func TestDatabaseServiceRollsBackOutboxWhenSourceLedgerInsertFails(t *testing.T) {
	fixture := openDatabaseImportFixture(t, databaseImportFixtureOptions{})
	if _, err := fixture.database.Exec(`
		CREATE TRIGGER fail_fixture_legacy_import_record
		BEFORE INSERT ON legacy_import_records
		BEGIN
			SELECT RAISE(ABORT, 'fixture source ledger failure');
		END`); err != nil {
		t.Fatalf("create source ledger failure trigger: %v", err)
	}
	path := filepath.Join(t.TempDir(), "legacy.json")
	writeImportFixture(t, path, `{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_TRANSACTION_KEY","group_id":"default"}`)
	service, err := NewDatabaseService(fixture.database, DatabaseServiceOptions{
		Now: func() time.Time { return databaseImportTestTime },
	})
	if err != nil {
		t.Fatalf("create transaction service: %v", err)
	}
	_, err = service.Execute(context.Background(), DatabaseImportInput{
		SourcePaths:       []string{path},
		ProfileRevisionID: fixture.profileRevisionID,
		SiteVersion:       fixture.siteVersion,
		SecretDirectory:   filepath.Join(t.TempDir(), "secrets"),
		SinkID:            fixture.sinkID,
		Mapping:           map[string]any{"mode": "local"},
	})
	if err == nil || !strings.Contains(err.Error(), "fixture source ledger failure") {
		t.Fatalf("source ledger failure error=%v", err)
	}
	assertImportTableCount(t, fixture.database, "credentials", 0)
	assertImportTableCount(t, fixture.database, "sink_deliveries", 0)
	assertImportTableCount(t, fixture.database, "legacy_import_records", 0)
}

type databaseImportFixtureOptions struct {
	profileProtocol      string
	selectedSiteID       string
	selectedSinkID       string
	installedSiteVersion string
}

type databaseImportFixture struct {
	database          *sql.DB
	profileRevisionID string
	siteVersion       string
	sinkID            string
}

func openDatabaseImportFixture(t *testing.T, options databaseImportFixtureOptions) databaseImportFixture {
	t.Helper()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open database import fixture: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	profileProtocol := options.profileProtocol
	if profileProtocol == "" {
		profileProtocol = "mail-register"
	}
	selectedSiteID := options.selectedSiteID
	if selectedSiteID == "" {
		selectedSiteID = "fixture-site"
	}
	selectedSinkID := options.selectedSinkID
	if selectedSinkID == "" {
		selectedSinkID = "sink-import"
	}
	installedSiteVersion := options.installedSiteVersion
	if installedSiteVersion == "" {
		installedSiteVersion = "1.2.3"
	}
	config, err := json.Marshal(map[string]any{
		"protocol": profileProtocol,
		"sites":    map[string]any{"selected": []any{selectedSiteID}},
		"sinks":    map[string]any{"selected": []any{selectedSinkID}},
	})
	if err != nil {
		t.Fatalf("encode database import profile: %v", err)
	}
	now := databaseImportTestTime.Format(time.RFC3339Nano)
	mustDatabaseImportExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-import-fixture', 'import-fixture', 'v1', ?, ?, ?)`,
		string(config), strings.Repeat("a", 64), now,
	)
	for _, site := range []struct {
		id      string
		version string
	}{
		{id: "fixture-site", version: installedSiteVersion},
		{id: "other-site", version: "1.2.3"},
	} {
		manifest, err := json.Marshal(map[string]any{"siteId": site.id, "version": site.version})
		if err != nil {
			t.Fatalf("encode database import site: %v", err)
		}
		mustDatabaseImportExec(t, databaseHandle, `
			INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?)`, site.id, site.version, string(manifest), now, now)
	}
	for _, sinkID := range []string{"sink-import", "sink-other"} {
		manifest, err := json.Marshal(map[string]any{
			"connectorId": sinkID, "kind": "sink", "version": "1.0.0",
		})
		if err != nil {
			t.Fatalf("encode database import sink: %v", err)
		}
		mustDatabaseImportExec(t, databaseHandle, `
			INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
			VALUES (?, 'sink', '1.0.0', ?, ?, ?)`, sinkID, string(manifest), now, now)
	}
	return databaseImportFixture{
		database:          databaseHandle,
		profileRevisionID: "profile-import-fixture",
		siteVersion:       "1.2.3",
		sinkID:            "sink-import",
	}
}

func mustDatabaseImportExec(t *testing.T, databaseHandle *sql.DB, query string, arguments ...any) {
	t.Helper()
	if _, err := databaseHandle.ExecContext(context.Background(), query, arguments...); err != nil {
		t.Fatalf("seed database import fixture: %v", err)
	}
}

func assertImportTableCount(t *testing.T, databaseHandle *sql.DB, table string, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
		t.Fatalf("count import table %s: %v", table, err)
	}
	if count != want {
		t.Fatalf("import table %s count=%d want %d", table, count, want)
	}
}

func assertImportedSecretsRestricted(
	t *testing.T,
	databaseHandle *sql.DB,
	secretDirectory string,
	wantCount int,
) {
	t.Helper()
	directoryInfo, err := os.Stat(secretDirectory)
	if err != nil || directoryInfo.Mode().Perm() != 0o700 {
		t.Fatalf("import secret directory mode=%v error=%v", directoryInfo.Mode(), err)
	}
	rows, err := databaseHandle.Query("SELECT secret_ref FROM credentials ORDER BY id")
	if err != nil {
		t.Fatalf("query imported secret references: %v", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var reference string
		if err := rows.Scan(&reference); err != nil {
			t.Fatalf("scan imported secret reference: %v", err)
		}
		path := strings.TrimPrefix(reference, "file://")
		if path == reference || filepath.Dir(path) != secretDirectory {
			t.Fatalf("imported secret reference is outside directory")
		}
		info, err := os.Stat(path)
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("imported secret mode=%v error=%v", info.Mode(), err)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate imported secret references: %v", err)
	}
	if count != wantCount {
		t.Fatalf("imported secret count=%d want %d", count, wantCount)
	}
}

func assertDatabaseImportProjectionSafe(
	t *testing.T,
	databaseHandle *sql.DB,
	result DatabaseImportResult,
	resultForbidden []string,
	persistedForbidden []string,
) {
	t.Helper()
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("encode database import result: %v", err)
	}
	var persisted strings.Builder
	rows, err := databaseHandle.Query(`
		SELECT payload_json, source_identity_ref,
		       COALESCE(source_job_id, ''), COALESCE(source_attempt_id, '')
		FROM credentials ORDER BY id`)
	if err != nil {
		t.Fatalf("query imported credential projection: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var payload, identity, jobID, attemptID string
		if err := rows.Scan(&payload, &identity, &jobID, &attemptID); err != nil {
			t.Fatalf("scan imported credential projection: %v", err)
		}
		if jobID != "" || attemptID != "" {
			t.Fatalf("synthetic import foreign keys were persisted")
		}
		persisted.WriteString(payload)
		persisted.WriteString(identity)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate imported credential projection: %v", err)
	}
	for _, value := range resultForbidden {
		if strings.Contains(string(encoded), value) {
			t.Fatalf("database import result contains forbidden value")
		}
	}
	for _, value := range persistedForbidden {
		if strings.Contains(persisted.String(), value) {
			t.Fatalf("database credential projection contains forbidden value")
		}
	}
}
