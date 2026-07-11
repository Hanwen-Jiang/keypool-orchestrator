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
		"resources",
		"schedule_events",
		"schema_migrations",
		"schedules",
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

	rows, err := database.QueryContext(
		context.Background(),
		"SELECT version, name, checksum FROM schema_migrations ORDER BY version",
	)
	if err != nil {
		t.Fatalf("query migration records: %v", err)
	}
	defer rows.Close()
	wantMigrations := []struct {
		version int
		name    string
	}{
		{version: 1, name: "initial"},
		{version: 2, name: "one-active-attempt"},
		{version: 3, name: "persistent-schedules"},
		{version: 4, name: "worker-resources"},
	}
	var migrationIndex int
	for rows.Next() {
		var version int
		var name, checksum string
		if err := rows.Scan(&version, &name, &checksum); err != nil {
			t.Fatalf("scan migration record: %v", err)
		}
		if migrationIndex >= len(wantMigrations) {
			t.Fatalf("unexpected extra migration version=%d name=%q", version, name)
		}
		want := wantMigrations[migrationIndex]
		if version != want.version || name != want.name || len(checksum) != 64 {
			t.Fatalf("migration[%d]=version %d name %q checksum %q", migrationIndex, version, name, checksum)
		}
		migrationIndex++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate migration records: %v", err)
	}
	if migrationIndex != len(wantMigrations) {
		t.Fatalf("migration record count=%d want %d", migrationIndex, len(wantMigrations))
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
