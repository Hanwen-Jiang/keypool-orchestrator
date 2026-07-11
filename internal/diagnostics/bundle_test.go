package diagnostics

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestBuilderWritesPermissionRestrictedSanitizedBundle(t *testing.T) {
	resolvedValue := "fixture-bundle-sensitive-value"
	privateIdentity := "private-identity-at-site.invalid"
	redactor := secrets.NewRedactor()
	redactor.AddSecret([]byte(resolvedValue))
	builder := NewBuilder(BuilderOptions{
		Now:      func() time.Time { return time.Date(2026, 7, 11, 17, 30, 0, 0, time.UTC) },
		Redactor: redactor,
	})
	destination := filepath.Join(t.TempDir(), "diagnostics", "bundle.json")
	bundle, err := builder.Build(destination, Input{
		SchemaVersions: map[string]string{
			"workerProtocol": "keypool.worker/v1",
			"profile":        "v1",
		},
		JobID:             "job-fixture",
		AttemptID:         "attempt-fixture",
		ProfileRevisionID: "profile-revision-fixture",
		JobState:          "failed",
		Manifest: contracts.WorkerManifest{
			SchemaVersion:    "v1",
			WorkerID:         "worker-fixture",
			WorkerVersion:    "1.0.0",
			ProtocolVersions: []string{"keypool.worker/v1"},
			Capabilities: []contracts.WorkerCapability{
				{Name: "fixture.execute", Version: "v1"},
			},
			TaskSchemas: map[string]contracts.TaskSchema{},
		},
		Config: map[string]any{
			"mail": map[string]any{
				"address":  privateIdentity,
				"tokenRef": "env://EXAMPLE_MAIL_TOKEN",
			},
			"requestBody": map[string]any{"raw": resolvedValue},
		},
		Events: []contracts.JobEvent{{
			SchemaVersion: "v1",
			JobID:         "job-fixture",
			AttemptID:     "attempt-fixture",
			Sequence:      1,
			Stage:         "mail.poll",
			Timestamp:     time.Date(2026, 7, 11, 17, 29, 0, 0, time.UTC),
			Severity:      "error",
			Message:       "mailbox " + privateIdentity + " failed with " + resolvedValue,
			Artifacts:     []contracts.ArtifactRef{},
		}},
		Artifacts: []ArtifactMetadata{
			{Path: "safe/trace.json", Kind: "trace", SHA256: strings.Repeat("a", 64), SizeBytes: 100},
			{Path: "mail/" + privateIdentity + ".json", Kind: "mail", SHA256: strings.Repeat("b", 64), SizeBytes: 200, Sensitive: true},
		},
	})
	if err != nil {
		t.Fatalf("build diagnostic bundle: %v", err)
	}
	if bundle.Job.ID != "job-fixture" || len(bundle.Events) != 1 || len(bundle.Artifacts) != 1 {
		t.Fatalf("bundle metadata=%#v", bundle)
	}
	info, err := os.Stat(destination)
	if err != nil {
		t.Fatalf("stat diagnostic bundle: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("bundle permissions=%04o want 0600", info.Mode().Perm())
	}
	data, err := os.ReadFile(destination)
	if err != nil {
		t.Fatalf("read diagnostic bundle: %v", err)
	}
	for _, forbidden := range []string{resolvedValue, privateIdentity, "requestBody", "raw", "Message", "mail/"} {
		if bytes.Contains(data, []byte(forbidden)) {
			t.Fatalf("bundle contains forbidden value %q: %s", forbidden, data)
		}
	}
	if !bytes.Contains(data, []byte("mail.tokenRef")) || !bytes.Contains(data, []byte("fixture.execute")) {
		t.Fatalf("bundle omitted safe field/capability metadata: %s", data)
	}
	var decoded Bundle
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("decode written bundle: %v", err)
	}
	if decoded.ContentSHA256 == "" || decoded.ContentSHA256 != bundle.ContentSHA256 {
		t.Fatalf("bundle content hash=%q returned=%q", decoded.ContentSHA256, bundle.ContentSHA256)
	}
}

func TestBuilderRejectsInvalidHashesAndDestinationSymlink(t *testing.T) {
	builder := NewBuilder(BuilderOptions{})
	if _, err := builder.Build(filepath.Join(t.TempDir(), "bundle.json"), Input{
		JobID:     "job-fixture",
		AttemptID: "attempt-fixture",
		Artifacts: []ArtifactMetadata{{Path: "trace.json", Kind: "trace", SHA256: "invalid"}},
	}); err == nil {
		t.Fatal("invalid artifact hash was accepted")
	}

	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.json")
	if err := os.WriteFile(outside, []byte("fixture outside"), 0o600); err != nil {
		t.Fatalf("write outside fixture: %v", err)
	}
	destination := filepath.Join(root, "bundle.json")
	if err := os.Symlink(outside, destination); err != nil {
		t.Fatalf("create destination symlink: %v", err)
	}
	if _, err := builder.Build(destination, Input{JobID: "job-fixture", AttemptID: "attempt-fixture"}); err == nil {
		t.Fatal("diagnostic destination symlink was accepted")
	}
}
