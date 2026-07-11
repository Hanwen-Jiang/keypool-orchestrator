package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunHelpAndRecoverOnly(t *testing.T) {
	t.Run("help", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if exitCode := run([]string{"--help"}, &stdout, &stderr); exitCode != 0 {
			t.Fatalf("help exit=%d stderr=%s", exitCode, stderr.String())
		}
		if !strings.Contains(stdout.String(), "poold") || !strings.Contains(stdout.String(), "--database") {
			t.Fatalf("help output=%q", stdout.String())
		}
	})

	t.Run("recover only", func(t *testing.T) {
		databasePath := filepath.Join(t.TempDir(), "data", "pool.db")
		var stdout, stderr bytes.Buffer
		if exitCode := run([]string{"--database", databasePath, "--recover-only"}, &stdout, &stderr); exitCode != 0 {
			t.Fatalf("recover exit=%d stderr=%s", exitCode, stderr.String())
		}
		var output map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &output); err != nil {
			t.Fatalf("decode recovery output: %v output=%q", err, stdout.String())
		}
		if output["status"] != "recovered" {
			t.Fatalf("recovery output=%#v", output)
		}
		info, err := os.Stat(databasePath)
		if err != nil {
			t.Fatalf("stat recovered database: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("database permissions=%04o want 0600", info.Mode().Perm())
		}
	})
}

func TestRunRequiresDatabasePath(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if exitCode := run([]string{"--recover-only"}, &stdout, &stderr); exitCode != 2 {
		t.Fatalf("missing database exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "database") {
		t.Fatalf("missing database error=%q", stderr.String())
	}
}
