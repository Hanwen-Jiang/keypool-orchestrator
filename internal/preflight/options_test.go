package preflight

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
)

func TestValidatorBuildsStaleCheckpointFromInstalledManifestAndRunSnapshot(t *testing.T) {
	ctx := context.Background()
	databaseHandle, err := database.Open(
		ctx, filepath.Join(t.TempDir(), "preflight.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open preflight database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	manifest, err := catalogdata.Connector("sink-sub2api")
	if err != nil {
		t.Fatalf("load Sub2API manifest: %v", err)
	}
	manifest["connectorId"] = "sink.panel"
	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode installed sink manifest: %v", err)
	}
	now := time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)
	if _, err := databaseHandle.ExecContext(ctx, `
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES ('sink.panel', 'sink', '1.0.0', ?, ?, ?)`,
		string(manifestJSON), now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("install preflight sink: %v", err)
	}
	instance := keyconfig.ProfileInstanceKey("sink.panel")
	profileValues := map[string]any{
		"protocol": "mail-register",
		"sinks": map[string]any{
			"selected": []any{"sink.panel"},
			instance: map[string]any{
				"admin_key_ref":     "env://FIXTURE_PREFLIGHT_PANEL_ADMIN",
				"base_url":          "https://panel.example.invalid",
				"destination_group": "group-old",
				"name_template":     "preflight-{site}",
				"upload_mode":       "openai",
			},
		},
	}
	profileService := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{Now: func() time.Time { return now }},
	)
	revision, err := profileService.CreateRevision(ctx, "preflight", "v1", profileValues)
	if err != nil {
		t.Fatalf("create preflight profile: %v", err)
	}
	job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: func() time.Time { return now }}).CreateJob(
		ctx,
		jobs.CreateJobInput{
			IdempotencyKey: strings.Repeat("1", 64), Protocol: "mail-register",
			JobType: "site.register", ProfileRevisionID: revision.ID,
			ResolvedConfig: map[string]any{
				"targetId": "site-fixture", "config": profileValues,
				"trigger": map[string]any{"source": "manual-cli"},
			},
		},
	)
	if err != nil {
		t.Fatalf("create preflight job: %v", err)
	}
	source := "sinks." + instance + ".groups"
	discoverer := &fixtureDiscoverer{snapshots: []keyconfig.OptionSnapshot{{
		Source: source, RevisionSHA256: strings.Repeat("2", 64), FetchedAt: now,
		Options: []keyconfig.Option{{ID: "group-new", Name: "Replacement Group"}},
	}}}
	validator, err := NewOptionValidator(databaseHandle, discoverer)
	if err != nil {
		t.Fatalf("create preflight validator: %v", err)
	}

	checkpoint, err := validator.Check(ctx, job)
	if err != nil {
		t.Fatalf("check stale preflight options: %v", err)
	}
	if checkpoint == nil || checkpoint.NodeID != "sinks."+instance+".destination_group" ||
		checkpoint.Question.OptionSource != source || checkpoint.ProfileRevisionID != revision.ID {
		t.Fatalf("preflight checkpoint=%#v", checkpoint)
	}
	if discoverer.calls != 1 || discoverer.configJSON == "" {
		t.Fatalf("preflight discovery calls=%d config=%q", discoverer.calls, discoverer.configJSON)
	}
	if err := checkpoint.Validate(); err != nil {
		t.Fatalf("validate generated preflight checkpoint: %v", err)
	}
	if group, exists := keyconfig.Lookup(checkpoint.RunValues, checkpoint.NodeID); !exists || group != "group-old" {
		t.Fatalf("checkpoint stale group=%#v exists=%t", group, exists)
	}
	discoverer.snapshots[0].Options = []keyconfig.Option{{ID: "group-old", Name: "Current Group"}}
	checkpoint, err = validator.Check(ctx, job)
	if err != nil {
		t.Fatalf("check current preflight options: %v", err)
	}
	if checkpoint != nil || discoverer.calls != 2 {
		t.Fatalf("current option checkpoint=%#v discovery calls=%d", checkpoint, discoverer.calls)
	}
	job.ResolvedConfigJSON = `{"config":{"protocol":"mail-register"}}`
	checkpoint, err = validator.Check(ctx, job)
	if err != nil {
		t.Fatalf("check profile without remote selections: %v", err)
	}
	if checkpoint != nil || discoverer.calls != 2 {
		t.Fatalf("selection-free checkpoint=%#v discovery calls=%d", checkpoint, discoverer.calls)
	}
}

type fixtureDiscoverer struct {
	snapshots  []keyconfig.OptionSnapshot
	calls      int
	configJSON string
}

func (discoverer *fixtureDiscoverer) Discover(
	_ context.Context,
	snapshot profiles.Snapshot,
) ([]keyconfig.OptionSnapshot, error) {
	discoverer.calls++
	discoverer.configJSON = snapshot.ConfigJSON
	return append([]keyconfig.OptionSnapshot(nil), discoverer.snapshots...), nil
}

var _ OptionDiscoverer = (*fixtureDiscoverer)(nil)
