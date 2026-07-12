package workers

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestWorkerProtocolDocumentCoversV1Semantics(t *testing.T) {
	_, currentFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve protocol test path")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(currentFile), "..", ".."))
	path := filepath.Join(root, "contracts", "protocol", "v1", "worker-protocol.md")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read worker protocol: %v", err)
	}
	document := string(data)
	required := []string{
		"keypool.worker/v1",
		"## Framing",
		"## Initialization",
		"`initialize`",
		"`health`",
		"`capabilities`",
		"`execute`",
		"`JobRequest.config.mode`",
		"pre-accept failure",
		"never falls back",
		"`cancel`",
		"`event`",
		"`result`",
		"## Deadlines and Cancellation",
		"## Artifact Containment",
		"## Transient Secrets and Redaction",
		"transient_network",
		"stale_remote_config",
		"invalid_config",
		"unsupported_capability",
		"manual_required",
		"fatal",
	}
	for _, fragment := range required {
		if !strings.Contains(document, fragment) {
			t.Errorf("worker protocol is missing %q", fragment)
		}
	}
}
