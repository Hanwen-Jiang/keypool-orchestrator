package importer

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestLegacyImporterReadsFormatsRepeatablyAndProducesRedactedReport(t *testing.T) {
	directory := t.TempDir()
	jsonlPath := filepath.Join(directory, "legacy.jsonl")
	jsonPath := filepath.Join(directory, "legacy.json")
	csvPath := filepath.Join(directory, "legacy.csv")
	jsonl := strings.Join([]string{
		`{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_LEGACY_KEY_A","group_id":"group-main","group_name":"Main","platform":"openai","models":["fixture-model"],"email":"fixture.user@recipient.invalid","password":"FIXTURE_LEGACY_PASSWORD"}`,
		`{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_LEGACY_KEY_A","group_id":"group-main","group_name":"Main","platform":"openai","models":["fixture-model"],"email":"fixture.user@recipient.invalid","password":"FIXTURE_LEGACY_PASSWORD"}`,
	}, "\n") + "\n"
	jsonDocument := `{"accounts":[{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","api_key":"FIXTURE_LEGACY_KEY_A","group_id":"group-main","group_name":"Main","platform":"openai","models":["fixture-model"],"note":"different source record"}]}`
	csvDocument := strings.Join([]string{
		"site_id,api_base_url,key,group_id,group_name,platform,models,cookie",
		"fixture-site,https://api.fixture-site.invalid/v1,FIXTURE_LEGACY_KEY_B,group-backup,Backup,openai,fixture-model-b,FIXTURE_COOKIE_VALUE",
	}, "\n") + "\n"
	writeImportFixture(t, jsonlPath, jsonl)
	writeImportFixture(t, jsonPath, jsonDocument)
	writeImportFixture(t, csvPath, csvDocument)
	originals := map[string][]byte{}
	for _, path := range []string{jsonlPath, jsonPath, csvPath} {
		originals[path] = mustReadImportFile(t, path)
	}

	secretDirectory := filepath.Join(directory, "secrets")
	legacyImporter, err := New(Options{
		SecretDirectory:   secretDirectory,
		ProfileRevisionID: "profile-legacy-fixture",
		SiteVersion:       "legacy-v1",
		Now: func() time.Time {
			return time.Date(2026, 7, 11, 19, 0, 0, 0, time.UTC)
		},
	})
	if err != nil {
		t.Fatalf("create legacy importer: %v", err)
	}
	result, err := legacyImporter.Import(context.Background(), []string{jsonlPath, jsonPath, csvPath})
	if err != nil {
		t.Fatalf("import legacy fixtures: %v", err)
	}
	if result.Report.InputCount != 4 || result.Report.ImportedCount != 2 ||
		result.Report.DuplicateSourceCount != 1 || result.Report.DuplicateCredentialCount != 1 ||
		len(result.Credentials) != 2 {
		t.Fatalf("legacy import result=%#v", result)
	}
	wantRejectedFields := []string{"cookie", "email", "password"}
	if !reflect.DeepEqual(result.Report.RejectedFields, wantRejectedFields) {
		t.Fatalf("rejected fields=%#v want %#v", result.Report.RejectedFields, wantRejectedFields)
	}
	if len(result.Report.RecordHashes) != 4 || !sort.StringsAreSorted(result.Report.RecordHashes) {
		t.Fatalf("record hashes=%#v", result.Report.RecordHashes)
	}
	for _, normalized := range result.Credentials {
		if !strings.HasPrefix(normalized.Credential.SecretRef, "file://") {
			t.Fatalf("legacy secret reference=%q", normalized.Credential.SecretRef)
		}
		path := strings.TrimPrefix(normalized.Credential.SecretRef, "file://")
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat imported secret: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("imported secret mode=%#o", info.Mode().Perm())
		}
	}
	secretDirectoryInfo, err := os.Stat(secretDirectory)
	if err != nil || secretDirectoryInfo.Mode().Perm() != 0o700 {
		t.Fatalf("legacy secret directory mode=%v error=%v", secretDirectoryInfo.Mode(), err)
	}
	for path, original := range originals {
		if current := mustReadImportFile(t, path); !reflect.DeepEqual(current, original) {
			t.Fatalf("legacy source was modified: %s", path)
		}
	}
	reportJSON, err := json.Marshal(result.Report)
	if err != nil {
		t.Fatalf("encode legacy report: %v", err)
	}
	for _, forbidden := range []string{
		"FIXTURE_LEGACY_KEY_A",
		"FIXTURE_LEGACY_KEY_B",
		"fixture.user@recipient.invalid",
		"FIXTURE_LEGACY_PASSWORD",
		"FIXTURE_COOKIE_VALUE",
		secretDirectory,
	} {
		if strings.Contains(string(reportJSON), forbidden) {
			t.Fatalf("legacy report contains %q: %s", forbidden, reportJSON)
		}
	}

	repeated, err := legacyImporter.Import(context.Background(), []string{jsonlPath, jsonPath, csvPath})
	if err != nil {
		t.Fatalf("repeat legacy import: %v", err)
	}
	if repeated.Report.InputCount != 4 || repeated.Report.ImportedCount != 0 ||
		repeated.Report.DuplicateSourceCount != 4 || len(repeated.Credentials) != 0 {
		t.Fatalf("repeated legacy import=%#v", repeated)
	}
}

func TestLegacyImporterDoesNotCommitSeenStateWhenBatchParsingFails(t *testing.T) {
	directory := t.TempDir()
	validPath := filepath.Join(directory, "valid.json")
	brokenPath := filepath.Join(directory, "broken.json")
	writeImportFixture(t, validPath, `{"site_id":"fixture-site","api_base_url":"https://api.fixture-site.invalid/v1","key":"FIXTURE_BATCH_ROLLBACK_KEY","group_id":"default"}`)
	writeImportFixture(t, brokenPath, `{not-json`)
	legacyImporter, err := New(Options{
		SecretDirectory:   filepath.Join(directory, "secrets"),
		ProfileRevisionID: "profile-legacy-fixture",
		SiteVersion:       "legacy-v1",
		Now:               func() time.Time { return time.Date(2026, 7, 11, 19, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("create rollback importer: %v", err)
	}
	if _, err := legacyImporter.Import(context.Background(), []string{validPath, brokenPath}); err == nil {
		t.Fatal("malformed legacy batch was accepted")
	}
	writeImportFixture(t, brokenPath, `[]`)

	result, err := legacyImporter.Import(context.Background(), []string{validPath, brokenPath})
	if err != nil {
		t.Fatalf("retry repaired legacy batch: %v", err)
	}
	if result.Report.ImportedCount != 1 || result.Report.DuplicateSourceCount != 0 {
		t.Fatalf("failed batch committed seen state: %#v", result.Report)
	}
}

func writeImportFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write import fixture: %v", err)
	}
}

func mustReadImportFile(t *testing.T, path string) []byte {
	t.Helper()
	value, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read import fixture: %v", err)
	}
	return value
}
