package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestProfileOperationsReturnOnlyValidatedHashesAndLiveOptions(t *testing.T) {
	replayer := &fixtureProfileReplayer{snapshot: profiles.Snapshot{
		RevisionID: "profile-revision-fixture", ProfileName: "fixture-profile",
		StoredSchemaVersion: "v1", StoredContentSHA256: strings.Repeat("a", 64),
		EffectiveSchemaVersion: "v2", EffectiveContentSHA256: strings.Repeat("b", 64),
		ConfigJSON:     `{"adminKeyRef":"env://MUST_NOT_APPEAR"}`,
		MigrationSteps: []profiles.MigrationStep{{FromVersion: "v1", ToVersion: "v2"}},
	}}
	discoverer := &fixtureOptionDiscoverer{snapshots: []keyconfig.OptionSnapshot{{
		Source: "sinks.fixture.groups", RevisionSHA256: strings.Repeat("c", 64),
		FetchedAt: time.Date(2026, 7, 11, 23, 30, 0, 0, time.UTC),
		Options:   []keyconfig.Option{{ID: "group-primary", Name: "Primary Group"}},
	}}}
	server, err := NewServer(ServerOptions{Profiles: replayer, Options: discoverer})
	if err != nil {
		t.Fatalf("create profile MCP server: %v", err)
	}

	validated := callMCPTool(t, server, "profile.validate", map[string]any{
		"profileRevisionId": "profile-revision-fixture", "targetSchemaVersion": "v2",
	})
	if validated.IsError || validated.StructuredContent.Hashes["stored"] != strings.Repeat("a", 64) ||
		validated.StructuredContent.Hashes["effective"] != strings.Repeat("b", 64) {
		t.Fatalf("profile.validate result=%#v", validated)
	}
	encodedValidation, _ := json.Marshal(validated)
	for _, forbidden := range []string{"MUST_NOT_APPEAR", "adminKeyRef", "env://"} {
		if strings.Contains(string(encodedValidation), forbidden) {
			t.Fatalf("profile validation leaked %q: %s", forbidden, encodedValidation)
		}
	}

	discovered := callMCPTool(t, server, "profile.discover_options", map[string]any{
		"profileRevisionId": "profile-revision-fixture",
	})
	if discovered.IsError || discovered.StructuredContent.Hashes["sinks.fixture.groups"] != strings.Repeat("c", 64) ||
		replayer.calls != 2 || discoverer.calls != 1 {
		t.Fatalf("profile.discover_options result=%#v replayCalls=%d discoverCalls=%d", discovered, replayer.calls, discoverer.calls)
	}
	encodedOptions, _ := json.Marshal(discovered)
	if !strings.Contains(string(encodedOptions), "group-primary") || strings.Contains(string(encodedOptions), "MUST_NOT_APPEAR") {
		t.Fatalf("profile options projection=%s", encodedOptions)
	}
}

func TestRunOperationsUseFixedRedactedProjection(t *testing.T) {
	runs := &fixtureRunOperator{projection: RunProjection{
		ID: "job-fixture", State: workflow.StatePaused, Protocol: "mail-register",
		JobType: "acquire", ProfileRevisionID: "profile-revision-fixture",
		CreatedAt: "2026-07-11T23:00:00Z", UpdatedAt: "2026-07-11T23:01:00Z",
	}}
	server, err := NewServer(ServerOptions{Runs: runs})
	if err != nil {
		t.Fatalf("create run MCP server: %v", err)
	}
	inspected := callMCPTool(t, server, "run.inspect", map[string]any{"runId": "job-fixture"})
	if inspected.IsError || runs.inspectCalls != 1 || inspected.StructuredContent.VerificationState != "not-applicable" {
		t.Fatalf("run.inspect result=%#v calls=%d", inspected, runs.inspectCalls)
	}
	resumed := callMCPTool(t, server, "run.resume", map[string]any{"runId": "job-fixture"})
	if resumed.IsError || runs.resumeCalls != 1 {
		t.Fatalf("run.resume result=%#v calls=%d", resumed, runs.resumeCalls)
	}
	data := outputDataMap(t, resumed.StructuredContent)
	if data["id"] != "job-fixture" || data["profileRevisionId"] != "profile-revision-fixture" {
		t.Fatalf("run projection data=%#v", data)
	}
	encoded, _ := json.Marshal(resumed)
	for _, forbidden := range []string{"resolvedConfig", "transientSecrets", "errorJson"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("run projection exposed %q: %s", forbidden, encoded)
		}
	}
}

func TestDatabaseRunOperatorResumesThroughJobStateMachine(t *testing.T) {
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "run-operator.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open run operator database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := time.Date(2026, 7, 11, 23, 45, 0, 0, time.UTC)
	profileHash := sha256.Sum256([]byte("run-operator-profile"))
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-run-operator', 'run-operator', 'v1', '{}', ?, ?)`,
		fmt.Sprintf("%x", profileHash), now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("insert run operator profile: %v", err)
	}
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: func() time.Time { return now }})
	idempotency := sha256.Sum256([]byte("run-operator-job"))
	job, err := jobService.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey: fmt.Sprintf("%x", idempotency), Protocol: "mail-register",
		JobType: "site.register", ProfileRevisionID: "profile-run-operator",
		ResolvedConfig: map[string]any{},
	})
	if err != nil {
		t.Fatalf("create run operator job: %v", err)
	}
	attempt, err := jobService.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start run operator attempt: %v", err)
	}
	for _, transition := range []struct {
		expected workflow.State
		target   workflow.State
	}{
		{workflow.StateQueued, workflow.StatePreflight},
		{workflow.StatePreflight, workflow.StatePaused},
	} {
		if _, _, err := jobService.Transition(context.Background(), jobs.TransitionInput{
			JobID: job.ID, AttemptID: attempt.ID,
			Expected: transition.expected, Target: transition.target,
			Stage: "fixture.transition", Severity: jobs.EventSeverityInfo,
			Message: "fixture transition", Payload: map[string]any{},
		}); err != nil {
			t.Fatalf("transition %s -> %s: %v", transition.expected, transition.target, err)
		}
	}
	operator := NewDatabaseRunOperator(databaseHandle, func() time.Time { return now.Add(time.Second) })
	inspected, err := operator.Inspect(context.Background(), job.ID)
	if err != nil || inspected.State != workflow.StatePaused {
		t.Fatalf("inspect paused run=%#v error=%v", inspected, err)
	}
	resumed, err := operator.Resume(context.Background(), job.ID)
	if err != nil || resumed.State != workflow.StatePreflight {
		t.Fatalf("resume run=%#v error=%v", resumed, err)
	}
	var stage string
	if err := databaseHandle.QueryRowContext(context.Background(), `
		SELECT stage FROM events WHERE job_id = ? ORDER BY id DESC LIMIT 1`, job.ID,
	).Scan(&stage); err != nil || stage != "mcp.resume" {
		t.Fatalf("resume event stage=%q error=%v", stage, err)
	}
}

func TestDatabaseRunOperatorRefusesCheckpointResume(t *testing.T) {
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "mcp-checkpoint-run.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open MCP checkpoint run database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := time.Date(2026, 7, 12, 11, 0, 0, 0, time.UTC)
	profileHash := sha256.Sum256([]byte("mcp-checkpoint-profile"))
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-checkpoint-run', 'fixture', 'v1', '{}', ?, ?)`,
		fmt.Sprintf("%x", profileHash), now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("seed MCP checkpoint profile: %v", err)
	}
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: func() time.Time { return now }})
	idempotency := sha256.Sum256([]byte("mcp-checkpoint-run"))
	job, err := jobService.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey: fmt.Sprintf("%x", idempotency), Protocol: "mail-register",
		JobType: "acquire", ProfileRevisionID: "profile-checkpoint-run",
		ResolvedConfig: map[string]any{},
	})
	if err != nil {
		t.Fatalf("create MCP checkpoint run: %v", err)
	}
	attempt, err := jobService.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start MCP checkpoint attempt: %v", err)
	}
	job, _, err = jobService.Transition(context.Background(), jobs.TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StateQueued, Target: workflow.StatePreflight,
		Stage: "fixture.preflight", Severity: jobs.EventSeverityInfo,
		Message: "fixture preflight", Payload: map[string]any{},
	})
	if err != nil {
		t.Fatalf("enter MCP checkpoint preflight: %v", err)
	}
	envelope := mcpWizardCheckpointEnvelope(t, job.ProfileRevisionID, now)
	job, _, err = jobService.PauseWithCheckpoint(context.Background(), jobs.TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StatePreflight, Target: workflow.StatePaused,
		Stage: "fixture.stale_option", Severity: jobs.EventSeverityWarn,
		Category: workflow.ErrorStaleRemoteConfig,
		Message:  "fixture stale option", Payload: map[string]any{},
	}, envelope.Document())
	if err != nil {
		t.Fatalf("pause MCP checkpoint run: %v", err)
	}
	operator := NewDatabaseRunOperator(databaseHandle, func() time.Time { return now })

	if _, err := operator.Resume(context.Background(), job.ID); err == nil ||
		!strings.Contains(err.Error(), "interactive repair") {
		t.Fatalf("MCP checkpoint resume error=%v", err)
	}
	reloaded, err := jobService.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("reload MCP checkpoint run: %v", err)
	}
	if reloaded.State != workflow.StatePaused || reloaded.CheckpointJSON == "" {
		t.Fatalf("MCP bypass changed checkpoint run=%#v", reloaded)
	}
	manualEnvelope, err := jobs.NewWorkerManualCheckpoint(
		"github.challenge", "registration", "github_challenge",
	)
	if err != nil {
		t.Fatalf("create MCP worker manual checkpoint: %v", err)
	}
	manualJSON, err := json.Marshal(manualEnvelope.Document())
	if err != nil {
		t.Fatalf("encode MCP worker manual checkpoint: %v", err)
	}
	if _, err := databaseHandle.Exec(
		`UPDATE jobs SET checkpoint_json = ? WHERE id = ?`, string(manualJSON), job.ID,
	); err != nil {
		t.Fatalf("replace MCP checkpoint kind: %v", err)
	}
	if _, err := operator.Resume(context.Background(), job.ID); err == nil ||
		!strings.Contains(err.Error(), "worker manual action") {
		t.Fatalf("MCP worker checkpoint resume error=%v", err)
	}

	malformedWizard := `{"kind":"wizard.stale-option","version":"v1","payload":{"category":"stale_remote_config"}}`
	if _, err := databaseHandle.Exec(
		`UPDATE jobs SET checkpoint_json = ? WHERE id = ?`, malformedWizard, job.ID,
	); err != nil {
		t.Fatalf("replace MCP checkpoint with malformed wizard payload: %v", err)
	}
	if _, err := operator.Resume(context.Background(), job.ID); err == nil ||
		!strings.Contains(err.Error(), "invalid checkpoint") {
		t.Fatalf("MCP malformed wizard checkpoint error=%v", err)
	}
	reloaded, err = jobService.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("reload malformed wizard MCP job: %v", err)
	}
	if reloaded.State != workflow.StatePaused || reloaded.CheckpointJSON != malformedWizard {
		t.Fatalf("malformed wizard MCP resume changed job=%#v", reloaded)
	}
}

func mcpWizardCheckpointEnvelope(
	t *testing.T,
	revisionID string,
	now time.Time,
) jobs.CheckpointEnvelope {
	t.Helper()
	values := map[string]any{
		"protocol": "mail-register",
		"sinks": map[string]any{
			"panel": map[string]any{"destination_group": "group-old"},
		},
	}
	question := keyconfig.Question{
		ID: "sinks.panel.destination_group", SourceID: "sink-fixture",
		Type: "string", Label: "Destination group", Help: "Select a live group.",
		Required: true, OptionSource: "sinks.panel.groups",
	}
	checkpoint := wizard.Checkpoint{
		Category: workflow.ErrorStaleRemoteConfig, NodeID: question.ID, Question: question,
		ProfileName: "fixture", ProfileRevisionID: revisionID, SchemaVersion: "v1",
		ProfileValues: values, RunValues: values,
		OptionSnapshot: keyconfig.OptionSnapshot{
			Source: question.OptionSource, RevisionSHA256: strings.Repeat("9", 64),
			FetchedAt: now, Options: []keyconfig.Option{{ID: "group-new", Name: "New Group"}},
		},
	}
	envelope, err := checkpoint.Envelope()
	if err != nil {
		t.Fatalf("create MCP wizard checkpoint envelope: %v", err)
	}
	return envelope
}

type fixtureProfileReplayer struct {
	snapshot profiles.Snapshot
	calls    int
}

func (replayer *fixtureProfileReplayer) Replay(
	context.Context,
	string,
	string,
) (profiles.Snapshot, error) {
	replayer.calls++
	return replayer.snapshot, nil
}

type fixtureOptionDiscoverer struct {
	snapshots []keyconfig.OptionSnapshot
	calls     int
}

func (discoverer *fixtureOptionDiscoverer) Discover(
	context.Context,
	profiles.Snapshot,
) ([]keyconfig.OptionSnapshot, error) {
	discoverer.calls++
	return append([]keyconfig.OptionSnapshot(nil), discoverer.snapshots...), nil
}

type fixtureRunOperator struct {
	projection   RunProjection
	inspectCalls int
	resumeCalls  int
}

func (operator *fixtureRunOperator) Inspect(context.Context, string) (RunProjection, error) {
	operator.inspectCalls++
	return operator.projection, nil
}

func (operator *fixtureRunOperator) Resume(context.Context, string) (RunProjection, error) {
	operator.resumeCalls++
	projection := operator.projection
	projection.State = workflow.StatePreflight
	return projection, nil
}
