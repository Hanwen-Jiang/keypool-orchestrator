package main

import (
	"bytes"
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunValidatesGoReferenceWorker(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "worker-hello-go")
	build := exec.Command("go", "build", "-o", binary, "../worker-hello-go")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Go reference worker: %v\n%s", err, output)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	exitCode := run(ctx, []string{"--worker", binary}, &stdout, &stderr)
	if exitCode != 0 {
		t.Fatalf("contract runner exit=%d stderr=%s", exitCode, stderr.String())
	}
	want := "PASS worker=hello-go protocol=keypool.worker/v1 cases=initialize,health,capabilities,execute,cancel,redaction"
	if strings.TrimSpace(stdout.String()) != want {
		t.Fatalf("unexpected summary:\n got: %q\nwant: %q", strings.TrimSpace(stdout.String()), want)
	}
}
