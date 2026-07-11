package main

import (
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

func TestScanFindsUnsafeContentWithoutEchoingValues(t *testing.T) {
	root := filepath.Join(repositoryRoot(t), "testdata", "secret-scan", "unsafe")
	findings, err := Scan(root, ScanOptions{UseIgnoreFile: false})
	if err != nil {
		t.Fatalf("scan unsafe fixtures: %v", err)
	}
	wantRules := []string{
		"assignment-secret",
		"cookie-material",
		"credentialed-proxy",
		"mailbox-identity",
		"private-key",
		"raw-upstream-key",
	}
	gotRules := make([]string, 0, len(findings))
	for _, finding := range findings {
		gotRules = append(gotRules, finding.RuleID)
		formatted := finding.String()
		if strings.Contains(formatted, "DETECTION_SENTINEL") || strings.Contains(formatted, "sk-detection") {
			t.Fatalf("finding echoed matched material: %q", formatted)
		}
	}
	sort.Strings(gotRules)
	gotRules = uniqueStrings(gotRules)
	if strings.Join(gotRules, ",") != strings.Join(wantRules, ",") {
		t.Fatalf("unexpected rules: got %v want %v", gotRules, wantRules)
	}
}

func TestScanAllowsInertSecretReferences(t *testing.T) {
	root := filepath.Join(repositoryRoot(t), "testdata", "secret-scan", "safe")
	findings, err := Scan(root, ScanOptions{UseIgnoreFile: false})
	if err != nil {
		t.Fatalf("scan safe fixtures: %v", err)
	}
	if len(findings) != 0 {
		t.Fatalf("safe fixtures produced findings: %#v", findings)
	}
}

func TestScanAllowsSourceExpressionsButRejectsQuotedSecretLiterals(t *testing.T) {
	root := t.TempDir()
	safeSource := `package fixture

const SchemeDockerSecret = "docker-secret"
const defaultDockerSecretsDirectory = "/run/secrets"

func configure(options resolverOptions, resolvedValue string) {
	dockerSecretsDirectory := options.DockerSecretsDirectory
	maxSecretBytes := options.MaxSecretBytes
	config := map[string]any{"adminKeyRef": resolvedValue}
	_, _, _ = dockerSecretsDirectory, maxSecretBytes, config
}
`
	if err := os.WriteFile(filepath.Join(root, "safe.go"), []byte(safeSource), 0o600); err != nil {
		t.Fatalf("write safe source fixture: %v", err)
	}
	unsafeSource := "package fixture\n\nvar apiToken = \"DETECTION_SENTINEL_SOURCE_TOKEN_1234567890\"\n"
	if err := os.WriteFile(filepath.Join(root, "unsafe.go"), []byte(unsafeSource), 0o600); err != nil {
		t.Fatalf("write unsafe source fixture: %v", err)
	}

	findings, err := Scan(root, ScanOptions{UseIgnoreFile: false})
	if err != nil {
		t.Fatalf("scan source fixtures: %v", err)
	}
	if len(findings) != 1 || findings[0].Path != "unsafe.go" || findings[0].RuleID != "assignment-secret" {
		t.Fatalf("source-expression findings=%#v", findings)
	}
}

func TestScanRepositoryHasNoUnignoredFindings(t *testing.T) {
	findings, err := Scan(repositoryRoot(t), ScanOptions{UseIgnoreFile: true})
	if err != nil {
		t.Fatalf("scan repository: %v", err)
	}
	if len(findings) != 0 {
		t.Fatalf("repository produced findings: %#v", findings)
	}
}

func TestRootSecretIgnoreDoesNotHideSecuritySourcePackage(t *testing.T) {
	root := repositoryRoot(t)
	gitIgnore, err := os.ReadFile(filepath.Join(root, ".gitignore"))
	if err != nil {
		t.Fatalf("read .gitignore: %v", err)
	}
	if !hasIgnoreLine(gitIgnore, "/secrets/") || hasIgnoreLine(gitIgnore, "secrets/") {
		t.Fatal("Git secret directory ignore must be anchored to the repository root")
	}

	dockerIgnore, err := os.ReadFile(filepath.Join(root, ".dockerignore"))
	if err != nil {
		t.Fatalf("read .dockerignore: %v", err)
	}
	if !hasIgnoreLine(dockerIgnore, "secrets/**") || hasIgnoreLine(dockerIgnore, "secrets") {
		t.Fatal("Docker secret directory ignore must target only the repository root path")
	}
}

func TestScanDetectsForbiddenRuntimePath(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "logs", "worker.log")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create runtime directory: %v", err)
	}
	if err := os.WriteFile(path, []byte("safe fixture log\n"), 0o600); err != nil {
		t.Fatalf("write runtime file: %v", err)
	}
	findings, err := Scan(root, ScanOptions{UseIgnoreFile: false})
	if err != nil {
		t.Fatalf("scan runtime path: %v", err)
	}
	if !hasRule(findings, "forbidden-runtime-path") {
		t.Fatalf("runtime path was not rejected: %#v", findings)
	}
}

func TestScanReportsSymlinkEscape(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink permissions vary on Windows")
	}
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("safe outside fixture\n"), 0o600); err != nil {
		t.Fatalf("write outside fixture: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	findings, err := Scan(root, ScanOptions{UseIgnoreFile: false})
	if err != nil {
		t.Fatalf("scan symlink: %v", err)
	}
	if !hasRule(findings, "symlink-escape") {
		t.Fatalf("symlink escape was not rejected: %#v", findings)
	}
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	_, currentFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve scanner test path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(currentFile), "..", ".."))
}

func hasRule(findings []Finding, ruleID string) bool {
	for _, finding := range findings {
		if finding.RuleID == ruleID {
			return true
		}
	}
	return false
}

func hasIgnoreLine(content []byte, target string) bool {
	for _, line := range strings.Split(string(content), "\n") {
		if strings.TrimSpace(line) == target {
			return true
		}
	}
	return false
}

func uniqueStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	result := []string{values[0]}
	for _, value := range values[1:] {
		if value != result[len(result)-1] {
			result = append(result, value)
		}
	}
	return result
}
