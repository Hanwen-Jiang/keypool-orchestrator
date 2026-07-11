package database

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func openTestDatabase(t *testing.T) *sql.DB {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "keypool.db")
	database, err := Open(context.Background(), databasePath, Options{})
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database
}

func TestMigrateCreatesRequiredTablesAndIsIdempotent(t *testing.T) {
	database := openTestDatabase(t)
	if err := Migrate(context.Background(), database); err != nil {
		t.Fatalf("repeat migrations: %v", err)
	}

	requiredTables := []string{
		"artifacts",
		"attempts",
		"connectors",
		"credentials",
		"default_profile_pointer",
		"events",
		"jobs",
		"profile_revisions",
		"registry_installations",
		"registry_proposals",
		"resource_leases",
		"schema_migrations",
		"sink_deliveries",
		"sites",
	}
	for _, table := range requiredTables {
		var count int
		if err := database.QueryRowContext(
			context.Background(),
			"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
			table,
		).Scan(&count); err != nil {
			t.Fatalf("query table %s: %v", table, err)
		}
		if count != 1 {
			t.Errorf("required table %s count=%d", table, count)
		}
	}

	var migrationCount int
	var version int
	var name string
	var checksum string
	if err := database.QueryRowContext(
		context.Background(),
		"SELECT COUNT(*), version, name, checksum FROM schema_migrations",
	).Scan(&migrationCount, &version, &name, &checksum); err != nil {
		t.Fatalf("query migration record: %v", err)
	}
	if migrationCount != 1 || version != 1 || name != "initial" || len(checksum) != 64 {
		t.Fatalf("unexpected migration record: count=%d version=%d name=%q checksum=%q", migrationCount, version, name, checksum)
	}
}

func TestApplyMigrationRejectsChangedChecksum(t *testing.T) {
	database := openTestDatabase(t)
	err := applyMigration(context.Background(), database, migration{
		version:  1,
		name:     "initial",
		checksum: strings.Repeat("f", 64),
		SQL:      "SELECT 1",
	})
	if err == nil || !strings.Contains(err.Error(), "checksum changed") {
		t.Fatalf("changed migration checksum error=%v", err)
	}
}
