package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOpenSerializesTransactionsBeforeReadSnapshots(t *testing.T) {
	ctx := context.Background()
	databaseHandle, err := Open(ctx, filepath.Join(t.TempDir(), "keypool.db"), Options{
		BusyTimeout:        25 * time.Millisecond,
		MaxOpenConnections: 2,
	})
	if err != nil {
		t.Fatalf("open writable database: %v", err)
	}
	defer databaseHandle.Close()

	firstConnection, err := databaseHandle.Conn(ctx)
	if err != nil {
		t.Fatalf("open first connection: %v", err)
	}
	defer firstConnection.Close()
	secondConnection, err := databaseHandle.Conn(ctx)
	if err != nil {
		t.Fatalf("open second connection: %v", err)
	}
	defer secondConnection.Close()

	first, err := firstConnection.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin first transaction: %v", err)
	}
	if second, err := secondConnection.BeginTx(ctx, nil); err == nil {
		_ = second.Rollback()
		_ = first.Rollback()
		t.Fatal("second transaction began before the first transaction wrote")
	} else if !strings.Contains(err.Error(), "database is locked") {
		_ = first.Rollback()
		t.Fatalf("begin blocked transaction: %v", err)
	}
	if err := first.Rollback(); err != nil {
		t.Fatalf("rollback first transaction: %v", err)
	}

	retry, err := secondConnection.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction after lock release: %v", err)
	}
	if err := retry.Rollback(); err != nil {
		t.Fatalf("rollback retry transaction: %v", err)
	}
}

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
