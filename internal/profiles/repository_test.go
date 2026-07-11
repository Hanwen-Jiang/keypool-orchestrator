package profiles

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

var profileTestTime = time.Date(2026, 7, 11, 14, 30, 0, 123, time.UTC)

func TestServiceCreatesDeduplicatedImmutableRevisionHistory(t *testing.T) {
	repository, databaseHandle, _ := openProfileTestRepository(t)
	service := NewService(repository, ServiceOptions{Now: func() time.Time { return profileTestTime }})
	ctx := context.Background()
	config := map[string]any{
		"sink": map[string]any{
			"adminKeyRef": "env://EXAMPLE_PANEL_ADMIN_KEY",
		},
		"protocol": "mail-register",
	}

	first, err := service.CreateRevision(ctx, "fixture", "v1", config)
	if err != nil {
		t.Fatalf("create first revision: %v", err)
	}
	duplicate, err := service.CreateRevision(ctx, "fixture", "v1", map[string]any{
		"protocol": "mail-register",
		"sink": map[string]any{
			"adminKeyRef": "env://EXAMPLE_PANEL_ADMIN_KEY",
		},
	})
	if err != nil {
		t.Fatalf("create duplicate revision: %v", err)
	}
	if duplicate != first {
		t.Fatalf("duplicate revision mismatch:\n first=%#v\n duplicate=%#v", first, duplicate)
	}
	if len(first.ContentSHA256) != 64 || first.CreatedAt != profileTestTime.Format(time.RFC3339Nano) {
		t.Fatalf("unexpected revision metadata: %#v", first)
	}

	changed, err := service.CreateRevision(ctx, "fixture", "v1", map[string]any{
		"protocol": "gh-session",
		"sink": map[string]any{
			"adminKeyRef": "env://EXAMPLE_PANEL_ADMIN_KEY",
		},
	})
	if err != nil {
		t.Fatalf("create changed revision: %v", err)
	}
	if changed.ID == first.ID || changed.ContentSHA256 == first.ContentSHA256 {
		t.Fatalf("changed config reused revision identity: first=%#v changed=%#v", first, changed)
	}

	history, err := repository.ListRevisions(ctx, "fixture")
	if err != nil {
		t.Fatalf("list revision history: %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("revision history length=%d want 2", len(history))
	}
	if _, err := databaseHandle.ExecContext(ctx,
		"UPDATE profile_revisions SET config_json = ? WHERE id = ?",
		`{"protocol":"mutated"}`, first.ID,
	); err == nil || !strings.Contains(strings.ToLower(err.Error()), "immutable") {
		t.Fatalf("stored revision mutation error=%v", err)
	}
}

func TestDefaultPointerMovesWithoutChangingExactRevisionReplay(t *testing.T) {
	repository, _, _ := openProfileTestRepository(t)
	service := NewService(repository, ServiceOptions{Now: func() time.Time { return profileTestTime }})
	ctx := context.Background()

	first, err := service.CreateRevision(ctx, "fixture", "v1", map[string]any{
		"protocol": "mail-register",
		"keyCount": 1,
	})
	if err != nil {
		t.Fatalf("create first revision: %v", err)
	}
	second, err := service.CreateRevision(ctx, "fixture", "v1", map[string]any{
		"protocol": "mail-register",
		"keyCount": 2,
	})
	if err != nil {
		t.Fatalf("create second revision: %v", err)
	}
	if _, err := service.SetDefault(ctx, "fixture", first.ID); err != nil {
		t.Fatalf("set first default: %v", err)
	}
	pointer, err := service.SetDefault(ctx, "fixture", second.ID)
	if err != nil {
		t.Fatalf("replace default: %v", err)
	}
	if pointer.ProfileName != "fixture" || pointer.RevisionID != second.ID {
		t.Fatalf("default pointer=%#v", pointer)
	}
	loadedPointer, err := service.Default(ctx)
	if err != nil {
		t.Fatalf("load default: %v", err)
	}
	if loadedPointer != pointer {
		t.Fatalf("loaded pointer=%#v want %#v", loadedPointer, pointer)
	}

	snapshot, err := service.Replay(ctx, first.ID, "v1")
	if err != nil {
		t.Fatalf("replay first revision: %v", err)
	}
	if snapshot.RevisionID != first.ID || snapshot.EffectiveSchemaVersion != "v1" || snapshot.EffectiveContentSHA256 != first.ContentSHA256 {
		t.Fatalf("unexpected replay snapshot: %#v", snapshot)
	}
	var replayed map[string]any
	if err := json.Unmarshal([]byte(snapshot.ConfigJSON), &replayed); err != nil {
		t.Fatalf("decode replayed config: %v", err)
	}
	if replayed["keyCount"] != float64(1) {
		t.Fatalf("replayed config=%#v want first revision", replayed)
	}
	if _, err := service.SetDefault(ctx, "other-profile", first.ID); err == nil {
		t.Fatal("revision was assigned to a different profile name")
	}
}

func openProfileTestRepository(t *testing.T) (*Repository, *sql.DB, string) {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "profiles.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open profile test database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	return NewRepository(databaseHandle), databaseHandle, databasePath
}
