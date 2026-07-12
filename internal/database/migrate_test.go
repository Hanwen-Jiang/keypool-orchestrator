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
		"identity_reservations",
		"legacy_import_records",
		"profile_revisions",
		"proxy_inventory",
		"proxy_providers",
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
		{version: 5, name: "registry-installation-approval"},
		{version: 6, name: "legacy-import-records"},
		{version: 7, name: "identity-reservations"},
		{version: 8, name: "proxy-runtime"},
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

func TestProxyRuntimeMigrationAddsCapacitySlotsWithoutWeakeningGenericLeases(t *testing.T) {
	databaseHandle := openTestDatabase(t)
	rows, err := databaseHandle.QueryContext(context.Background(), `PRAGMA table_info(resource_leases)`)
	if err != nil {
		t.Fatalf("inspect resource lease columns: %v", err)
	}
	defer rows.Close()
	foundSlot := false
	for rows.Next() {
		var columnID, notNull, primaryKey int
		var name, columnType string
		var defaultValue sql.NullString
		if err := rows.Scan(&columnID, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			t.Fatalf("scan resource lease column: %v", err)
		}
		if name == "lease_slot" {
			foundSlot = columnType == "INTEGER" && notNull == 1 && defaultValue.String == "0"
		}
	}
	if !foundSlot {
		t.Fatal("proxy runtime lease_slot column is missing or not closed")
	}

	var slotIndex, ownerIndex int
	if err := databaseHandle.QueryRowContext(context.Background(), `
		SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'index' AND name = 'resource_leases_active_resource_slot_idx'`,
	).Scan(&slotIndex); err != nil {
		t.Fatalf("inspect proxy slot index: %v", err)
	}
	if err := databaseHandle.QueryRowContext(context.Background(), `
		SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'index' AND name = 'resource_leases_active_proxy_owner_idx'`,
	).Scan(&ownerIndex); err != nil {
		t.Fatalf("inspect proxy owner index: %v", err)
	}
	if slotIndex != 1 || ownerIndex != 1 {
		t.Fatalf("proxy lease indexes slot=%d owner=%d", slotIndex, ownerIndex)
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

func TestRegistryInstallationApprovalMigrationDefinesDefaultAndPersistsExplicitApproval(t *testing.T) {
	databaseHandle := openTestDatabase(t)
	rows, err := databaseHandle.QueryContext(context.Background(), `PRAGMA table_info(registry_installations)`)
	if err != nil {
		t.Fatalf("inspect registry installation columns: %v", err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var columnID, notNull, primaryKey int
		var name, columnType string
		var defaultValue sql.NullString
		if err := rows.Scan(&columnID, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			t.Fatalf("scan registry installation column: %v", err)
		}
		if name == "approval_id" {
			found = true
			if columnType != "TEXT" || notNull != 1 || !defaultValue.Valid || defaultValue.String != "'legacy-unrecorded'" {
				t.Fatalf("approval_id type=%q notNull=%d default=%#v", columnType, notNull, defaultValue)
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate registry installation columns: %v", err)
	}
	if !found {
		t.Fatal("registry installation approval_id column is missing")
	}

	ctx := context.Background()
	if _, err := databaseHandle.ExecContext(ctx, `
		INSERT INTO registry_proposals
			(id, subject_kind, subject_id, version, state, proposal_json,
			 verification_json, content_sha256, created_at)
		VALUES
			('proposal-approval-default', 'adapter', 'adapter-default', '1.0.0', 'verified',
			 '{}', '{}', ?, '2026-07-11T23:00:00Z'),
			('proposal-approval-explicit', 'adapter', 'adapter-explicit', '1.0.0', 'verified',
			 '{}', '{}', ?, '2026-07-11T23:00:00Z')`,
		strings.Repeat("a", 64), strings.Repeat("b", 64),
	); err != nil {
		t.Fatalf("seed approval migration proposals: %v", err)
	}
	if _, err := databaseHandle.ExecContext(ctx, `
		INSERT INTO registry_installations
			(id, subject_kind, subject_id, version, proposal_id, installed_at)
		VALUES
			('installation-approval-default', 'adapter', 'adapter-default', '1.0.0',
			 'proposal-approval-default', '2026-07-11T23:01:00Z')`); err != nil {
		t.Fatalf("insert default approval installation: %v", err)
	}
	if _, err := databaseHandle.ExecContext(ctx, `
		INSERT INTO registry_installations
			(id, subject_kind, subject_id, version, proposal_id, approval_id, installed_at)
		VALUES
			('installation-approval-explicit', 'adapter', 'adapter-explicit', '1.0.0',
			 'proposal-approval-explicit', 'approval-explicit', '2026-07-11T23:01:00Z')`); err != nil {
		t.Fatalf("insert explicit approval installation: %v", err)
	}
	for installationID, want := range map[string]string{
		"installation-approval-default":  "legacy-unrecorded",
		"installation-approval-explicit": "approval-explicit",
	} {
		var approvalID string
		if err := databaseHandle.QueryRowContext(ctx, `
			SELECT approval_id FROM registry_installations WHERE id = ?`, installationID,
		).Scan(&approvalID); err != nil {
			t.Fatalf("load %s approval: %v", installationID, err)
		}
		if approvalID != want {
			t.Fatalf("%s approval=%q want %q", installationID, approvalID, want)
		}
	}
}
