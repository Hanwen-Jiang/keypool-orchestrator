package wizard

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestDeletedSinkGroupRepairsOnlyCheckpointForOverrideOrNewRevision(t *testing.T) {
	ctx := context.Background()
	databaseHandle, err := database.Open(ctx, filepath.Join(t.TempDir(), "wizard.db"), database.Options{})
	if err != nil {
		t.Fatalf("open wizard database: %v", err)
	}
	defer databaseHandle.Close()
	profileService := profiles.NewService(
		profiles.NewRepository(databaseHandle),
		profiles.ServiceOptions{Now: func() time.Time { return time.Date(2026, 7, 11, 21, 0, 0, 0, time.UTC) }},
	)
	initial := repairProfileFixture()
	revision, err := profileService.CreateRevision(ctx, "fixture", "v1", initial)
	if err != nil {
		t.Fatalf("create repair profile: %v", err)
	}
	question := keyconfig.Question{
		ID:           "sinks.panel_a.destination_group",
		Required:     true,
		OptionSource: "sinks.panel_a.groups",
	}
	refreshed := keyconfig.OptionSnapshot{
		Source:         question.OptionSource,
		RevisionSHA256: strings.Repeat("b", 64),
		FetchedAt:      time.Date(2026, 7, 11, 21, 5, 0, 0, time.UTC),
		Options: []keyconfig.Option{
			{ID: "group-new", Name: "Replacement Group"},
		},
	}
	failure := DetectStaleRemoteOption(initial, question, refreshed)
	var typedFailure *workflow.TypedError
	if !errors.As(failure, &typedFailure) {
		t.Fatalf("deleted group error=%T %v", failure, failure)
	}
	if typedFailure.Category != workflow.ErrorStaleRemoteConfig ||
		typedFailure.Checkpoint != "sinks.panel_a.destination_group" ||
		typedFailure.Field != "sinks.panel_a.destination_group" {
		t.Fatalf("deleted group failure=%#v", typedFailure)
	}
	checkpoint := Checkpoint{
		Category:          typedFailure.Category,
		NodeID:            typedFailure.Checkpoint,
		Question:          question,
		ProfileName:       "fixture",
		ProfileRevisionID: revision.ID,
		SchemaVersion:     "v1",
		ProfileValues:     initial,
		RunValues:         initial,
		OptionSnapshot:    refreshed,
	}

	overrideIO := &scriptedIO{
		answers:   map[string]any{question.ID: "group-new"},
		confirmed: true,
	}
	overrideRefresher := &recordingRefresher{snapshot: refreshed}
	override, err := (Repairer{
		IO:        overrideIO,
		Refresher: overrideRefresher,
		Profiles:  profileService,
	}).Repair(ctx, checkpoint, RepairRunOnly)
	if err != nil {
		t.Fatalf("repair run-only override: %v", err)
	}
	assertQuestionOrder(t, overrideIO.asked, question.ID)
	if choices := overrideIO.snapshots[question.ID].Options; len(choices) != 1 || choices[0].ID != "group-new" {
		t.Fatalf("repair IO did not receive refreshed choices: %#v", choices)
	}
	if overrideRefresher.source != question.OptionSource || override.Mode != RepairRunOnly || override.ProfileRevisionID != revision.ID {
		t.Fatalf("run-only repair=%#v refresh=%q", override, overrideRefresher.source)
	}
	if group, exists := keyconfig.Lookup(override.RunValues, question.ID); !exists || group != "group-new" {
		t.Fatalf("run-only values=%#v", override.RunValues)
	}
	assertUnrelatedRepairValues(t, initial, override.RunValues)
	assertRevisionCount(t, databaseHandle, 1)

	revisionIO := &scriptedIO{
		answers:   map[string]any{question.ID: "group-new"},
		confirmed: true,
	}
	revised, err := (Repairer{
		IO:        revisionIO,
		Refresher: &recordingRefresher{snapshot: refreshed},
		Profiles:  profileService,
	}).Repair(ctx, checkpoint, RepairNewRevision)
	if err != nil {
		t.Fatalf("repair with new revision: %v", err)
	}
	assertQuestionOrder(t, revisionIO.asked, question.ID)
	if revised.Mode != RepairNewRevision || revised.ProfileRevisionID == revision.ID {
		t.Fatalf("new-revision repair=%#v", revised)
	}
	assertRevisionCount(t, databaseHandle, 2)
	originalSnapshot, err := profileService.Replay(ctx, revision.ID, "v1")
	if err != nil {
		t.Fatalf("replay original revision: %v", err)
	}
	revisedSnapshot, err := profileService.Replay(ctx, revised.ProfileRevisionID, "v1")
	if err != nil {
		t.Fatalf("replay repaired revision: %v", err)
	}
	assertSnapshotGroup(t, originalSnapshot.ConfigJSON, question.ID, "group-old")
	assertSnapshotGroup(t, revisedSnapshot.ConfigJSON, question.ID, "group-new")
}

func TestRepairRejectsReplacementOutsideRefreshedSnapshot(t *testing.T) {
	question := keyconfig.Question{
		ID:           "sinks.panel_a.destination_group",
		Required:     true,
		OptionSource: "sinks.panel_a.groups",
	}
	refreshed := keyconfig.OptionSnapshot{
		Source:         question.OptionSource,
		RevisionSHA256: strings.Repeat("d", 64),
		FetchedAt:      time.Date(2026, 7, 11, 21, 30, 0, 0, time.UTC),
		Options:        []keyconfig.Option{{ID: "group-current", Name: "Current Group"}},
	}
	checkpoint := Checkpoint{
		Category:          workflow.ErrorStaleRemoteConfig,
		NodeID:            question.ID,
		Question:          question,
		ProfileName:       "fixture",
		ProfileRevisionID: "profile-revision-fixture",
		SchemaVersion:     "v1",
		ProfileValues:     repairProfileFixture(),
		RunValues:         repairProfileFixture(),
		OptionSnapshot:    refreshed,
	}
	input := &scriptedIO{
		answers:   map[string]any{question.ID: "group-still-missing"},
		confirmed: true,
	}
	_, err := (Repairer{
		IO:        input,
		Refresher: &recordingRefresher{snapshot: refreshed},
	}).Repair(context.Background(), checkpoint, RepairRunOnly)
	if err == nil {
		t.Fatal("repair accepted a replacement outside refreshed choices")
	}
	if input.confirmCalls != 0 {
		t.Fatalf("invalid replacement reached confirmation %d times", input.confirmCalls)
	}
}

func TestDecodeCheckpointRequiresValidatedStaleOptionSnapshot(t *testing.T) {
	question := keyconfig.Question{
		ID:           "sinks.panel_a.destination_group",
		Type:         "string",
		Required:     true,
		OptionSource: "sinks.panel_a.groups",
	}
	checkpoint := Checkpoint{
		Category:          workflow.ErrorStaleRemoteConfig,
		NodeID:            question.ID,
		Question:          question,
		ProfileName:       "fixture",
		ProfileRevisionID: "profile-revision-fixture",
		SchemaVersion:     "v1",
		ProfileValues:     repairProfileFixture(),
		RunValues:         repairProfileFixture(),
		OptionSnapshot: keyconfig.OptionSnapshot{
			Source: question.OptionSource, RevisionSHA256: strings.Repeat("9", 64),
			FetchedAt: time.Date(2026, 7, 12, 10, 0, 0, 0, time.UTC),
			Options:   []keyconfig.Option{{ID: "group-new", Name: "Replacement Group"}},
		},
	}
	encoded, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatalf("encode checkpoint fixture: %v", err)
	}

	decoded, err := DecodeCheckpoint(string(encoded))
	if err != nil {
		t.Fatalf("decode persisted checkpoint: %v", err)
	}
	if decoded.NodeID != question.ID || decoded.OptionSnapshot.RevisionSHA256 != strings.Repeat("9", 64) {
		t.Fatalf("decoded checkpoint=%#v", decoded)
	}
	if _, err := DecodeCheckpoint(string(encoded) + `{}`); err == nil {
		t.Fatal("checkpoint decoder accepted trailing JSON")
	}
	checkpoint.OptionSnapshot.Source = "sinks.other.groups"
	invalid, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatalf("encode invalid checkpoint: %v", err)
	}
	if _, err := DecodeCheckpoint(string(invalid)); err == nil {
		t.Fatal("checkpoint decoder accepted a mismatched option snapshot")
	}
}

type recordingRefresher struct {
	source   string
	snapshot keyconfig.OptionSnapshot
}

func (refresher *recordingRefresher) Refresh(_ context.Context, source string) (keyconfig.OptionSnapshot, error) {
	refresher.source = source
	return refresher.snapshot, nil
}

func repairProfileFixture() map[string]any {
	return map[string]any{
		"protocol": "mail-register",
		"mail": map[string]any{
			"message": map[string]any{"source": "mail-api", "poll_ms": 1000},
		},
		"sites": map[string]any{
			"fixture": map[string]any{"name": "fixture-key", "unlimited": true},
		},
		"sinks": map[string]any{
			"panel_a": map[string]any{"destination_group": "group-old", "priority": 10},
		},
		"triggers": map[string]any{"mode": "immediate"},
	}
}

func assertUnrelatedRepairValues(t *testing.T, before, after map[string]any) {
	t.Helper()
	for _, path := range []string{
		"protocol",
		"mail.message.source",
		"mail.message.poll_ms",
		"sites.fixture.name",
		"sites.fixture.unlimited",
		"sinks.panel_a.priority",
		"triggers.mode",
	} {
		beforeValue, beforeExists := keyconfig.Lookup(before, path)
		afterValue, afterExists := keyconfig.Lookup(after, path)
		if beforeExists != afterExists || !reflect.DeepEqual(beforeValue, afterValue) {
			t.Errorf("repair changed %s: before=%#v after=%#v", path, beforeValue, afterValue)
		}
	}
}

func assertRevisionCount(t *testing.T, databaseHandle interface {
	QueryRow(query string, args ...any) *sql.Row
}, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM profile_revisions").Scan(&count); err != nil {
		t.Fatalf("count profile revisions: %v", err)
	}
	if count != want {
		t.Fatalf("profile revision count=%d want %d", count, want)
	}
}

func assertSnapshotGroup(t *testing.T, raw, path string, want any) {
	t.Helper()
	var values map[string]any
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
		t.Fatalf("decode profile snapshot: %v", err)
	}
	got, exists := keyconfig.Lookup(values, path)
	if !exists || got != want {
		t.Fatalf("snapshot %s=%#v want %#v", path, got, want)
	}
}
