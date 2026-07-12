package main

import (
	"bytes"
	"os"
	"os/exec"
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

func TestScanRejectsRootSecretDirectoryWithoutRejectingSourcePackage(t *testing.T) {
	root := t.TempDir()
	secretPath := filepath.Join(root, "secrets", "safe-name.txt")
	if err := os.MkdirAll(filepath.Dir(secretPath), 0o700); err != nil {
		t.Fatalf("create root secret directory: %v", err)
	}
	if err := os.WriteFile(secretPath, []byte("inert content\n"), 0o600); err != nil {
		t.Fatalf("write root secret fixture: %v", err)
	}
	sourcePath := filepath.Join(root, "internal", "secrets", "reference.go")
	if err := os.MkdirAll(filepath.Dir(sourcePath), 0o700); err != nil {
		t.Fatalf("create source package fixture: %v", err)
	}
	if err := os.WriteFile(sourcePath, []byte("package secrets\n"), 0o600); err != nil {
		t.Fatalf("write source package fixture: %v", err)
	}
	findings, err := Scan(root, ScanOptions{UseIgnoreFile: false})
	if err != nil {
		t.Fatalf("scan root secret directory: %v", err)
	}
	if len(findings) != 1 || findings[0].Path != "secrets" || findings[0].RuleID != "forbidden-runtime-path" {
		t.Fatalf("root secret findings=%#v", findings)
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

func TestCLIIncludeUntrackedControlsWorkingTreeScope(t *testing.T) {
	root := newGitRepository(t)
	writeGitFixture(t, root, "tracked.txt", "safe tracked fixture\n")
	gitCommand(t, root, "add", "tracked.txt")
	gitCommand(t, root, "commit", "-m", "add safe tracked fixture")
	unsafeValue := "DETECTION_SENTINEL_UNTRACKED_TOKEN_1234567890"
	writeGitFixture(t, root, "untracked.env", "api_token="+unsafeValue+"\n")

	var trackedStdout, trackedStderr bytes.Buffer
	if exitCode := run([]string{"--path", root, "--include-untracked=false"}, &trackedStdout, &trackedStderr); exitCode != 0 {
		t.Fatalf("tracked-only scan exit=%d stdout=%s stderr=%s", exitCode, trackedStdout.String(), trackedStderr.String())
	}
	if !strings.Contains(trackedStdout.String(), "findings=0") {
		t.Fatalf("tracked-only output=%q", trackedStdout.String())
	}

	var allStdout, allStderr bytes.Buffer
	if exitCode := run([]string{"--path", root, "--include-untracked=true"}, &allStdout, &allStderr); exitCode != 1 {
		t.Fatalf("untracked scan exit=%d stdout=%s stderr=%s", exitCode, allStdout.String(), allStderr.String())
	}
	if !strings.Contains(allStdout.String(), "untracked.env:1 assignment-secret") ||
		strings.Contains(allStdout.String(), unsafeValue) {
		t.Fatalf("untracked finding output=%q", allStdout.String())
	}
}

func TestScanGitHistoryFindsRemovedSecretWithoutEchoingValue(t *testing.T) {
	root := newGitRepository(t)
	unsafeValue := "DETECTION_SENTINEL_HISTORY_TOKEN_1234567890"
	writeGitFixture(t, root, "removed.env", "api_token="+unsafeValue+"\n")
	gitCommand(t, root, "add", "removed.env")
	gitCommand(t, root, "commit", "-m", "add historical fixture")
	if err := os.Remove(filepath.Join(root, "removed.env")); err != nil {
		t.Fatalf("remove historical fixture: %v", err)
	}
	writeGitFixture(t, root, "current.txt", "safe current fixture\n")
	gitCommand(t, root, "add", "-A")
	gitCommand(t, root, "commit", "-m", "remove historical fixture")

	current, err := Scan(root, ScanOptions{UseIgnoreFile: true})
	if err != nil || len(current) != 0 {
		t.Fatalf("current tree findings=%#v error=%v", current, err)
	}
	history, err := ScanGitHistory(root, ScanOptions{UseIgnoreFile: true})
	if err != nil {
		t.Fatalf("scan Git history: %v", err)
	}
	if len(history) != 1 || history[0].RuleID != "assignment-secret" ||
		!strings.Contains(history[0].Path, "removed.env") {
		t.Fatalf("history findings=%#v", history)
	}
	if strings.Contains(history[0].String(), unsafeValue) {
		t.Fatalf("history finding echoed secret: %s", history[0].String())
	}

	var stdout, stderr bytes.Buffer
	if exitCode := run([]string{"--path", root, "--git-history"}, &stdout, &stderr); exitCode != 1 {
		t.Fatalf("history CLI exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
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

func newGitRepository(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	gitCommand(t, root, "init", "--quiet")
	gitCommand(t, root, "config", "user.email", "fixture@example.invalid")
	gitCommand(t, root, "config", "user.name", "Fixture Test")
	return root
}

func writeGitFixture(t *testing.T, root, relative, content string) {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("create Git fixture directory: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write Git fixture: %v", err)
	}
}

func gitCommand(t *testing.T, root string, arguments ...string) {
	t.Helper()
	command := exec.Command("git", append([]string{"-C", root}, arguments...)...)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v output=%s", arguments, err, output)
	}
}
