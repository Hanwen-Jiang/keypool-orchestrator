package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenReadOnlyQueriesExistingDatabaseAndRejectsWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keypool.db")
	writable, err := Open(context.Background(), path, Options{})
	if err != nil {
		t.Fatalf("open writable database fixture: %v", err)
	}
	if err := writable.Close(); err != nil {
		t.Fatalf("close writable database fixture: %v", err)
	}

	readOnly, err := OpenReadOnly(context.Background(), path, Options{})
	if err != nil {
		t.Fatalf("open read-only database: %v", err)
	}
	defer readOnly.Close()
	var migrationCount int
	if err := readOnly.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&migrationCount); err != nil {
		t.Fatalf("query read-only database: %v", err)
	}
	if migrationCount == 0 {
		t.Fatal("read-only database returned no migrations")
	}
	if _, err := readOnly.Exec(`
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('site-read-only', '1.0.0', '{}', 'fixture', 'fixture')`); err == nil {
		t.Fatal("read-only database accepted a write")
	}
}

func TestOpenReadOnlyDoesNotCreateMissingDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "keypool.db")
	if databaseHandle, err := OpenReadOnly(context.Background(), path, Options{}); err == nil {
		_ = databaseHandle.Close()
		t.Fatal("read-only open created a missing database")
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read-only open created missing database path: %v", err)
	}
}
