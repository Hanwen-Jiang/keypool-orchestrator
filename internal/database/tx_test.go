package database

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWithTxRollsBackOnErrorAndCommitsOnSuccess(t *testing.T) {
	database := openTestDatabase(t)
	ctx := context.Background()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	sentinel := errors.New("rollback sentinel")

	err := WithTx(ctx, database, func(tx Tx) error {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO connectors
				(id, kind, current_version, manifest_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			"rolled-back", "sink", "1.0.0", `{}`, now, now,
		); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("rollback error=%v want sentinel", err)
	}
	var count int
	if err := database.QueryRowContext(ctx, "SELECT COUNT(*) FROM connectors WHERE id = ?", "rolled-back").Scan(&count); err != nil {
		t.Fatalf("query rolled-back connector: %v", err)
	}
	if count != 0 {
		t.Fatalf("rolled-back connector count=%d", count)
	}

	if err := WithTx(ctx, database, func(tx Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO connectors
				(id, kind, current_version, manifest_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			"committed", "sink", "1.0.0", `{}`, now, now,
		)
		return err
	}); err != nil {
		t.Fatalf("commit transaction: %v", err)
	}
	if err := database.QueryRowContext(ctx, "SELECT COUNT(*) FROM connectors WHERE id = ?", "committed").Scan(&count); err != nil {
		t.Fatalf("query committed connector: %v", err)
	}
	if count != 1 {
		t.Fatalf("committed connector count=%d", count)
	}
}
