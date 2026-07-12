package distribution_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPublicationGateRequiresOwnerSelectedLicenseAndModule(t *testing.T) {
	root := repositoryRoot(t)
	script := filepath.Join(root, "scripts", "publication-gate.sh")
	if output, err := exec.Command("sh", "-n", script).CombinedOutput(); err != nil {
		t.Fatalf("publication gate syntax: %v output=%s", err, output)
	}

	tests := []struct {
		name        string
		license     *string
		goMod       string
		wantFailure string
	}{
		{
			name: "missing license", goMod: "module github.com/acme/keypool-orchestrator\n",
			wantFailure: "LICENSE",
		},
		{
			name: "empty license", license: publicationText(""),
			goMod: "module github.com/acme/keypool-orchestrator\n", wantFailure: "LICENSE",
		},
		{
			name: "missing go mod", license: publicationText("owner selected license\n"),
			wantFailure: "go.mod",
		},
		{
			name: "placeholder module", license: publicationText("owner selected license\n"),
			goMod:       "module github.com/keypool-orchestrator/keypool-orchestrator\n",
			wantFailure: "placeholder",
		},
		{
			name: "wrong module host", license: publicationText("owner selected license\n"),
			goMod:       "module example.invalid/acme/keypool-orchestrator\n",
			wantFailure: "github.com/<organization>/keypool-orchestrator",
		},
		{
			name: "nested module owner", license: publicationText("owner selected license\n"),
			goMod:       "module github.com/acme/nested/keypool-orchestrator\n",
			wantFailure: "github.com/<organization>/keypool-orchestrator",
		},
		{
			name: "selected publication identity", license: publicationText("owner selected license\n"),
			goMod: "module github.com/acme-labs/keypool-orchestrator\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := t.TempDir()
			if test.license != nil {
				if err := os.WriteFile(filepath.Join(fixture, "LICENSE"), []byte(*test.license), 0o600); err != nil {
					t.Fatalf("write fixture license: %v", err)
				}
			}
			if test.goMod != "" {
				if err := os.WriteFile(filepath.Join(fixture, "go.mod"), []byte(test.goMod), 0o600); err != nil {
					t.Fatalf("write fixture go.mod: %v", err)
				}
			}

			output, err := exec.Command("sh", script, fixture).CombinedOutput()
			if test.wantFailure == "" {
				if err != nil {
					t.Fatalf("valid publication identity rejected: %v output=%s", err, output)
				}
				return
			}
			if err == nil || !strings.Contains(string(output), test.wantFailure) {
				t.Fatalf("publication failure=%v output=%s want %q", err, output, test.wantFailure)
			}
		})
	}

	workflow := readFile(t, filepath.Join(root, ".github", "workflows", "release.yml"))
	if !strings.Contains(workflow, "scripts/publication-gate.sh") {
		t.Fatal("release workflow bypasses the publication decision gate")
	}
}

func publicationText(value string) *string {
	return &value
}
