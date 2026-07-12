package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"
)

func TestRunExecutesPoolctlAndSeparatesJSONFromProgress(t *testing.T) {
	var stdout, stderr bytes.Buffer
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	if code := run([]string{"--data-dir", dataDirectory, "init"}, &stdout, &stderr); code != 0 {
		t.Fatalf("poolctl init exit=%d stderr=%s", code, stderr.String())
	}
	var result map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode poolctl result: %v output=%s", err, stdout.String())
	}
	if result["dataDirectory"] != dataDirectory {
		t.Fatalf("poolctl result=%#v", result)
	}
	if stderr.Len() == 0 {
		t.Fatal("poolctl init wrote no progress to stderr")
	}
}

func TestRunReturnsFailureWithoutWritingSuccessJSON(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"unknown-command"}, &stdout, &stderr); code == 0 {
		t.Fatal("unknown command returned success")
	}
	if stdout.Len() != 0 {
		t.Fatalf("unknown command wrote stdout: %s", stdout.String())
	}
	if stderr.Len() == 0 {
		t.Fatal("unknown command wrote no diagnostic")
	}
}

func TestRunExposesManagedProposalCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"proposal", "managed", "--help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("managed proposal help exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !bytes.Contains(stderr.Bytes(), []byte("--profile-revision")) ||
		!bytes.Contains(stderr.Bytes(), []byte("--request-file")) ||
		!bytes.Contains(stderr.Bytes(), []byte("--repository-root")) {
		t.Fatalf("managed proposal help missing production flags: %s", stderr.String())
	}
}

func TestRunExposesLegacyImportCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"legacy", "import", "--help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("legacy import help exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	for _, flag := range []string{
		"--source",
		"--profile-revision",
		"--site-version",
		"--secret-directory",
		"--sink-id",
		"--mapping-json",
		"--confirm-import",
	} {
		if !bytes.Contains(stderr.Bytes(), []byte(flag)) {
			t.Fatalf("legacy import help missing %s: %s", flag, stderr.String())
		}
	}
}

func TestRunExposesDiagnosticsBuildCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"diagnostics", "build", "--help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("diagnostics build help exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	for _, flag := range []string{"--run-id", "--attempt-id", "--output"} {
		if !bytes.Contains(stderr.Bytes(), []byte(flag)) {
			t.Fatalf("diagnostics build help missing %s: %s", flag, stderr.String())
		}
	}
}
