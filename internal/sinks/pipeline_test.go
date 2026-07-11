package sinks

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/credentials"
)

func TestBothProtocolsNormalizeAndDeliverThroughOneLocalSink(t *testing.T) {
	outbox, databaseHandle, _ := openOutboxTest(t)
	now := outboxTestTime.Format("2006-01-02T15:04:05Z07:00")
	mustOutboxExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-normalized', 'normalized', 'v1', '{}', ?, ?)`,
		strings.Repeat("f", 64),
		now,
	)
	for _, fixture := range []struct {
		jobID    string
		attempt  string
		protocol credentials.Protocol
		jobKey   string
	}{
		{jobID: "job-node-normalized", attempt: "attempt-node-normalized", protocol: credentials.ProtocolGHSession, jobKey: strings.Repeat("d", 64)},
		{jobID: "job-python-normalized", attempt: "attempt-python-normalized", protocol: credentials.ProtocolMailRegister, jobKey: strings.Repeat("e", 64)},
	} {
		mustOutboxExec(t, databaseHandle, `
			INSERT INTO jobs
				(id, idempotency_key, protocol, job_type, profile_revision_id, state,
				 resolved_config_json, created_at, updated_at)
			VALUES (?, ?, ?, 'fixture-normalize', 'profile-normalized',
			        'delivery_pending', '{}', ?, ?)`,
			fixture.jobID,
			fixture.jobKey,
			fixture.protocol,
			now,
			now,
		)
		mustOutboxExec(t, databaseHandle, `
			INSERT INTO attempts
				(id, job_id, attempt_number, state, created_at, started_at, finished_at)
			VALUES (?, ?, 1, 'succeeded', ?, ?, ?)`,
			fixture.attempt,
			fixture.jobID,
			now,
			now,
			now,
		)
	}
	secretDirectory := t.TempDir()
	nodeSecretRef := writePipelineSecret(t, secretDirectory, "node.secret", "FIXTURE_PIPELINE_NODE_KEY")
	pythonSecretRef := writePipelineSecret(t, secretDirectory, "python.secret", "FIXTURE_PIPELINE_PYTHON_KEY")
	nodeResult := map[string]any{
		"status": "succeeded",
		"outputs": []any{map[string]any{
			"kind": "upstream-key-candidates",
			"candidates": []any{map[string]any{
				"siteId":     "site-fixture",
				"groupId":    "group-node",
				"groupName":  "Node Group",
				"platform":   "openai",
				"apiBaseURL": "https://api.site.invalid/v1",
				"secretRef":  nodeSecretRef,
			}},
		}},
	}
	pythonResult := map[string]any{
		"status": "succeeded",
		"outputs": []any{map[string]any{
			"kind":      "site-key-candidate",
			"siteId":    "site-fixture",
			"groupId":   "group-python",
			"secretRef": pythonSecretRef,
			"models":    []any{"fixture-model"},
		}},
	}
	inputs := []struct {
		result   map[string]any
		options  credentials.NormalizeOptions
		delivery DeliveryInput
	}{
		{
			result: nodeResult,
			options: credentials.NormalizeOptions{
				Protocol:          credentials.ProtocolGHSession,
				JobID:             "job-node-normalized",
				AttemptID:         "attempt-node-normalized",
				ProfileRevisionID: "profile-normalized",
				SourceIdentityRef: "identity-node-fixture",
				SiteVersion:       "1.0.0",
				ConnectorVersions: map[string]string{"github-node": "0.2.0"},
				Models:            []string{"fixture-model"},
				AcquiredAt:        outboxTestTime,
			},
			delivery: DeliveryInput{ID: "delivery-node-normalized", SinkID: "sink-primary", Mapping: map[string]any{"mode": "local"}, IdempotencyKey: strings.Repeat("1", 64)},
		},
		{
			result: pythonResult,
			options: credentials.NormalizeOptions{
				Protocol:          credentials.ProtocolMailRegister,
				JobID:             "job-python-normalized",
				AttemptID:         "attempt-python-normalized",
				ProfileRevisionID: "profile-normalized",
				SourceIdentityRef: "identity-python-fixture",
				SiteVersion:       "1.0.0",
				ConnectorVersions: map[string]string{"compatibility-python": "0.3.0"},
				APIBaseURL:        "https://api.site.invalid/v1",
				Platform:          "openai",
				GroupNames:        map[string]string{"group-python": "Python Group"},
				AcquiredAt:        outboxTestTime,
			},
			delivery: DeliveryInput{ID: "delivery-python-normalized", SinkID: "sink-primary", Mapping: map[string]any{"mode": "local"}, IdempotencyKey: strings.Repeat("2", 64)},
		},
	}
	localSink, err := NewLocalSink(LocalOptions{Directory: filepath.Join(t.TempDir(), "shared-local")})
	if err != nil {
		t.Fatalf("create shared local sink: %v", err)
	}
	for _, input := range inputs {
		normalized, err := credentials.NormalizeWorkerResult(input.result, input.options)
		if err != nil || len(normalized) != 1 {
			t.Fatalf("normalize protocol %s count=%d error=%v", input.options.Protocol, len(normalized), err)
		}
		record, err := CredentialRecordFromNormalized(normalized[0])
		if err != nil {
			t.Fatalf("convert protocol %s credential: %v", input.options.Protocol, err)
		}
		_, deliveries, err := outbox.Enqueue(context.Background(), record, []DeliveryInput{input.delivery})
		if err != nil {
			t.Fatalf("enqueue protocol %s credential: %v", input.options.Protocol, err)
		}
		if _, err := outbox.Deliver(context.Background(), deliveries[0].ID, localSink); err != nil {
			t.Fatalf("deliver protocol %s credential: %v", input.options.Protocol, err)
		}
	}
	assertTableCount(t, databaseHandle, "credentials", 2)
	assertTableCount(t, databaseHandle, "sink_deliveries", 2)
	records, err := os.ReadDir(filepath.Join(localSink.directory, "records"))
	if err != nil || len(records) != 2 {
		t.Fatalf("shared local records=%d error=%v", len(records), err)
	}
}

func writePipelineSecret(t *testing.T, directory, name, value string) string {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.WriteFile(path, []byte(value+"\n"), 0o600); err != nil {
		t.Fatalf("write pipeline secret: %v", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("chmod pipeline secret: %v", err)
	}
	return "file://" + path
}
