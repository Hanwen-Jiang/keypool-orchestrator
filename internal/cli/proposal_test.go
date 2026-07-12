package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/managedai"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

const (
	managedCLISecret           = "managed-cli-api-secret-fixture"
	managedCLICompletionMarker = "managed-completion-only-marker"
)

func TestManagedProposalCommandVerifiesWithSafeOutputAndNoSecretPersistence(t *testing.T) {
	fixture := newManagedCLIEnvironment(t, false)
	stdout, stderr, err := fixture.execute(t)
	if err != nil {
		t.Fatalf("execute managed proposal command: %v stderr=%s", err, stderr)
	}
	var result struct {
		SchemaVersion string `json:"schemaVersion"`
		Proposal      struct {
			ID            string                 `json:"id"`
			State         registry.ProposalState `json:"state"`
			ContentSHA256 string                 `json:"contentSha256"`
		} `json:"proposal"`
		Diff         registry.ProposalDiff  `json:"diff"`
		Installation *registry.Installation `json:"installation,omitempty"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout), &result); err != nil {
		t.Fatalf("decode managed CLI result: %v output=%s", err, stdout)
	}
	if result.SchemaVersion != "v1" || result.Proposal.ID != "proposal-cli-managed" ||
		result.Proposal.State != registry.StateVerified || result.Proposal.ContentSHA256 == "" ||
		result.Diff.ProposedSHA256 != result.Proposal.ContentSHA256 || result.Installation != nil {
		t.Fatalf("managed CLI result=%#v", result)
	}
	wantCommands := [][]string{
		{"make", "test-python"},
		{"make", "test-contract"},
		{"go", "run", "./cmd/secretscan", "--path", "."},
	}
	if !reflect.DeepEqual(fixture.commandRunner.commands, wantCommands) ||
		!reflect.DeepEqual(fixture.secretResolver.calls, []string{"env://MANAGED_CLI_KEY"}) ||
		fixture.llmCalls.Load() != 1 {
		t.Fatalf(
			"managed CLI commands=%#v secret calls=%#v LLM calls=%d",
			fixture.commandRunner.commands, fixture.secretResolver.calls, fixture.llmCalls.Load(),
		)
	}
	for name, output := range map[string][]byte{"stdout": stdout, "stderr": stderr} {
		for _, forbidden := range []string{
			managedCLISecret, managedCLICompletionMarker, "api_key_ref", `"artifacts"`,
		} {
			if bytes.Contains(output, []byte(forbidden)) {
				t.Fatalf("managed CLI %s exposed %q: %s", name, forbidden, output)
			}
		}
	}
	assertManagedCLIWorkspaceExcludes(t, fixture, managedCLISecret)
	databaseHandle := openManagedCLIDatabase(t, fixture.databasePath)
	defer databaseHandle.Close()
	if countCLIRegistryRows(t, databaseHandle, "registry_proposals") != 1 ||
		countCLIRegistryRows(t, databaseHandle, "registry_installations") != 0 {
		t.Fatal("default managed CLI run persisted an unexpected registry lifecycle")
	}
}

func TestManagedProposalCommandInstallsOnlyWithExplicitTriple(t *testing.T) {
	fixture := newManagedCLIEnvironment(t, false)
	stdout, stderr, err := fixture.execute(
		t, "--install", "--confirm-install", "--approval-id", "approval-cli-managed",
	)
	if err != nil {
		t.Fatalf("execute installed managed proposal: %v stderr=%s", err, stderr)
	}
	var result struct {
		Proposal struct {
			State registry.ProposalState `json:"state"`
		} `json:"proposal"`
		Installation *registry.Installation `json:"installation"`
	}
	if err := json.Unmarshal(stdout, &result); err != nil {
		t.Fatalf("decode installed managed result: %v output=%s", err, stdout)
	}
	if result.Proposal.State != registry.StateInstalled || result.Installation == nil ||
		result.Installation.ApprovalID != "approval-cli-managed" {
		t.Fatalf("installed managed result=%#v", result)
	}
	databaseHandle := openManagedCLIDatabase(t, fixture.databasePath)
	defer databaseHandle.Close()
	if countCLIRegistryRows(t, databaseHandle, "registry_installations") != 1 {
		t.Fatal("explicit managed install did not persist one installation")
	}
}

func TestManagedProposalCommandRejectsIncompleteInstallBeforeLLM(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "missing confirmation", args: []string{"--install", "--approval-id", "approval-cli-managed"}},
		{name: "missing approval", args: []string{"--install", "--confirm-install"}},
		{name: "confirmation without install", args: []string{"--confirm-install", "--approval-id", "approval-cli-managed"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newManagedCLIEnvironment(t, false)
			stdout, stderr, err := fixture.execute(t, test.args...)
			if err == nil || len(stdout) != 0 || fixture.llmCalls.Load() != 0 ||
				len(fixture.secretResolver.calls) != 0 || len(fixture.commandRunner.commands) != 0 {
				t.Fatalf(
					"incomplete install error=%v stdout=%s stderr=%s LLM=%d secrets=%#v commands=%#v",
					err, stdout, stderr, fixture.llmCalls.Load(),
					fixture.secretResolver.calls, fixture.commandRunner.commands,
				)
			}
			databaseHandle := openManagedCLIDatabase(t, fixture.databasePath)
			defer databaseHandle.Close()
			if countCLIRegistryRows(t, databaseHandle, "registry_proposals") != 0 ||
				countCLIRegistryRows(t, databaseHandle, "registry_installations") != 0 {
				t.Fatal("incomplete managed install mutated registry state")
			}
		})
	}
}

func TestManagedProposalCommandDoesNotFollowCredentialedRedirect(t *testing.T) {
	fixture := newManagedCLIEnvironment(t, true)
	stdout, stderr, err := fixture.execute(t)
	if err == nil || len(stdout) != 0 || fixture.llmCalls.Load() != 1 ||
		fixture.redirectCalls.Load() != 0 ||
		!reflect.DeepEqual(fixture.secretResolver.calls, []string{"env://MANAGED_CLI_KEY"}) {
		t.Fatalf(
			"redirect error=%v stdout=%s stderr=%s LLM=%d target=%d secrets=%#v",
			err, stdout, stderr, fixture.llmCalls.Load(), fixture.redirectCalls.Load(),
			fixture.secretResolver.calls,
		)
	}
	if bytes.Contains(stderr, []byte(managedCLISecret)) {
		t.Fatalf("redirect diagnostic exposed secret: %s", stderr)
	}
	databaseHandle := openManagedCLIDatabase(t, fixture.databasePath)
	defer databaseHandle.Close()
	if countCLIRegistryRows(t, databaseHandle, "registry_proposals") != 0 {
		t.Fatal("redirected managed completion created a proposal")
	}
}

func TestManagedProposalCommandRejectsRequestFileSymlinkBeforeLLM(t *testing.T) {
	fixture := newManagedCLIEnvironment(t, false)
	symlink := filepath.Join(fixture.repositoryRoot, "managed-request-link.json")
	if err := os.Symlink(fixture.requestPath, symlink); err != nil {
		t.Fatalf("create managed request symlink: %v", err)
	}
	fixture.requestPath = symlink
	stdout, _, err := fixture.execute(t)
	if err == nil || len(stdout) != 0 || fixture.llmCalls.Load() != 0 ||
		len(fixture.secretResolver.calls) != 0 {
		t.Fatalf("request symlink error=%v stdout=%s LLM=%d", err, stdout, fixture.llmCalls.Load())
	}
}

type managedCLIEnvironment struct {
	dataDirectory  string
	databasePath   string
	repositoryRoot string
	requestPath    string
	revisionID     string
	httpClient     *http.Client
	secretResolver *managedCLISecretResolver
	commandRunner  *managedCLICommandRunner
	llmCalls       atomic.Int32
	redirectCalls  atomic.Int32
}

func newManagedCLIEnvironment(t *testing.T, redirect bool) *managedCLIEnvironment {
	t.Helper()
	fixture := &managedCLIEnvironment{
		dataDirectory: filepath.Join(t.TempDir(), "controller"),
		secretResolver: &managedCLISecretResolver{values: map[string]string{
			"env://MANAGED_CLI_KEY": managedCLISecret,
		}},
		commandRunner: &managedCLICommandRunner{},
	}
	if err := os.MkdirAll(fixture.dataDirectory, 0o700); err != nil {
		t.Fatalf("create managed CLI data directory: %v", err)
	}
	fixture.databasePath = filepath.Join(fixture.dataDirectory, "keypool.db")
	repositoryRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve managed CLI repository root: %v", err)
	}
	fixture.repositoryRoot = repositoryRoot
	fixture.commandRunner.wantDirectory = repositoryRoot
	fixturePath := filepath.Join(repositoryRoot, "testdata", "fixtures", "sites", "new-api.json")
	if err := os.MkdirAll(filepath.Dir(fixturePath), 0o700); err != nil {
		t.Fatalf("create managed CLI fixture directory: %v", err)
	}
	if err := os.WriteFile(fixturePath, []byte(`{"fixture":true}`), 0o600); err != nil {
		t.Fatalf("write managed CLI fixture: %v", err)
	}
	requestDocument := managedCLIRequestDocument(t)
	fixture.requestPath = filepath.Join(repositoryRoot, "managed-request.json")
	if err := os.WriteFile(fixture.requestPath, requestDocument, 0o600); err != nil {
		t.Fatalf("write managed CLI request: %v", err)
	}
	specification, err := managedai.ParseRequestDocument(requestDocument)
	if err != nil {
		t.Fatalf("parse managed CLI request fixture: %v", err)
	}
	completion := managedCLICompletion(t, specification)

	var redirectServer *httptest.Server
	if redirect {
		redirectServer = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			fixture.redirectCalls.Add(1)
			_, _ = io.WriteString(writer, "redirect target must not receive credentials")
		}))
		t.Cleanup(redirectServer.Close)
	}
	llmServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		fixture.llmCalls.Add(1)
		if request.URL.Path != "/v1/chat/completions" ||
			request.Header.Get("Authorization") != "Bearer "+managedCLISecret {
			t.Errorf("managed CLI LLM request path=%q headers=%v", request.URL.Path, request.Header)
		}
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Errorf("read managed CLI LLM request: %v", err)
		}
		if !bytes.Contains(body, []byte(`"response_format"`)) ||
			!bytes.Contains(body, []byte(`proposal-draft.schema.json`)) {
			t.Errorf("managed CLI request omitted proposal schema boundary: %s", body)
		}
		if redirect {
			writer.Header().Set("Location", redirectServer.URL+"/capture")
			writer.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"model": "managed-cli-model",
			"choices": []any{map[string]any{
				"message":       map[string]any{"content": string(completion)},
				"finish_reason": "stop",
			}},
		})
	}))
	t.Cleanup(llmServer.Close)
	fixture.httpClient = llmServer.Client()

	databaseHandle, err := database.Open(context.Background(), fixture.databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open managed CLI setup database: %v", err)
	}
	installManagedCLILLMConnector(t, databaseHandle)
	profileService := profiles.NewService(profiles.NewRepository(databaseHandle), profiles.ServiceOptions{
		Now: func() time.Time { return time.Date(2026, 7, 12, 3, 0, 0, 0, time.UTC) },
	})
	revision, err := profileService.CreateRevision(
		context.Background(), "managed-cli-profile", "v1", map[string]any{
			"connectors": map[string]any{"llm": "llm-embedded"},
			"llm": map[string]any{
				"protocol": "openai-compatible", "base_url": llmServer.URL + "/v1",
				"model": "managed-cli-model", "api_key_ref": "env://MANAGED_CLI_KEY",
				"timeout_ms": 5000, "max_request_bytes": 1048576, "max_response_bytes": 1048576,
			},
		},
	)
	if err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("create managed CLI profile revision: %v", err)
	}
	fixture.revisionID = revision.ID
	if err := databaseHandle.Close(); err != nil {
		t.Fatalf("close managed CLI setup database: %v", err)
	}
	return fixture
}

func (fixture *managedCLIEnvironment) execute(t *testing.T, extra ...string) ([]byte, []byte, error) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: fixture.dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
		Now: func() time.Time {
			return time.Date(2026, 7, 12, 3, 5, 0, 0, time.UTC)
		},
		ManagedHTTPClient:           fixture.httpClient,
		ManagedSecretResolver:       fixture.secretResolver,
		ManagedVerificationCommands: fixture.commandRunner,
	})
	args := []string{
		"proposal", "managed",
		"--profile-revision", fixture.revisionID,
		"--request-file", fixture.requestPath,
		"--repository-root", fixture.repositoryRoot,
		"--max-output-tokens", "1024",
	}
	args = append(args, extra...)
	root.SetArgs(args)
	err := root.ExecuteContext(context.Background())
	return stdout.Bytes(), stderr.Bytes(), err
}

type managedCLISecretResolver struct {
	values map[string]string
	calls  []string
}

func (resolver *managedCLISecretResolver) Resolve(
	_ context.Context,
	reference secrets.Reference,
) ([]byte, error) {
	key := reference.String()
	resolver.calls = append(resolver.calls, key)
	value, exists := resolver.values[key]
	if !exists {
		return nil, fmt.Errorf("managed CLI fixture reference %s is unavailable", key)
	}
	return []byte(value), nil
}

type managedCLICommandRunner struct {
	wantDirectory string
	commands      [][]string
}

func (runner *managedCLICommandRunner) Run(
	_ context.Context,
	directory string,
	command []string,
	_ int64,
) ([]byte, error) {
	if directory != runner.wantDirectory {
		return nil, fmt.Errorf("verification directory %q does not match %q", directory, runner.wantDirectory)
	}
	runner.commands = append(runner.commands, append([]string(nil), command...))
	return []byte("managed CLI fixed verification output"), nil
}

func managedCLIRequestDocument(t *testing.T) []byte {
	t.Helper()
	document := map[string]any{
		"schemaVersion": "v1",
		"proposalId":    "proposal-cli-managed",
		"subjectKind":   "site",
		"version":       "1.0.0",
		"request": map[string]any{
			"schemaVersion": "v1", "requestId": "request-cli-managed",
			"task": "new-site", "subjectId": "fixture-cli-managed",
			"targetUrl": "https://site.invalid",
			"evidence": []any{map[string]any{
				"id": "fixture-evidence", "source": "testdata/fixtures/sites/new-api.json",
				"mediaType": "application/json", "content": `{"fixture":true}`,
			}},
			"fixturePaths": []any{"testdata/fixtures/sites/new-api.json"},
		},
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatalf("encode managed CLI request document: %v", err)
	}
	return encoded
}

func managedCLICompletion(
	t *testing.T,
	specification managedai.ProposalSpecification,
) []byte {
	t.Helper()
	pack, err := promptpack.NewBuilder().Build(specification.Request)
	if err != nil {
		t.Fatalf("build managed CLI Prompt Pack: %v", err)
	}
	manifestContent, err := os.ReadFile(filepath.Join(
		"..", "..", "contracts", "examples", "v1", "valid", "site-manifest.json",
	))
	if err != nil {
		t.Fatalf("read managed CLI site manifest: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(manifestContent, &manifest); err != nil {
		t.Fatalf("decode managed CLI site manifest: %v", err)
	}
	manifest["siteId"] = specification.Request.SubjectID
	manifest["origins"].(map[string]any)["site"] = "https://" + managedCLICompletionMarker + ".invalid"
	manifestContent, err = json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode managed CLI site manifest: %v", err)
	}
	digest := sha256.Sum256(manifestContent)
	draft := promptpack.ProposalDraft{
		SchemaVersion: "v1", RequestID: specification.Request.RequestID,
		Task: specification.Request.Task, SubjectID: specification.Request.SubjectID,
		Evidence: pack.EvidenceIndex,
		Artifacts: []promptpack.ProposalArtifact{{
			Kind:    "site-manifest",
			Path:    specification.Request.AllowedArtifactRoots[0] + "/site-manifest.json",
			Content: string(manifestContent), SHA256: hex.EncodeToString(digest[:]),
		}},
		Unknowns: []string{}, TestCommands: pack.TestCommands, Acceptance: pack.AcceptanceCriteria,
	}
	encoded, err := json.Marshal(draft)
	if err != nil {
		t.Fatalf("encode managed CLI completion: %v", err)
	}
	return encoded
}

func installManagedCLILLMConnector(t *testing.T, databaseHandle *sql.DB) {
	t.Helper()
	manifest, err := catalogdata.Connector("llm")
	if err != nil {
		t.Fatalf("load managed CLI LLM connector: %v", err)
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode managed CLI LLM connector: %v", err)
	}
	now := time.Date(2026, 7, 12, 2, 55, 0, 0, time.UTC).Format(time.RFC3339Nano)
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES ('llm-embedded', 'llm', '1.0.0', ?, ?, ?)`, string(encoded), now, now,
	); err != nil {
		t.Fatalf("install managed CLI LLM connector: %v", err)
	}
}

func openManagedCLIDatabase(t *testing.T, path string) *sql.DB {
	t.Helper()
	databaseHandle, err := database.Open(context.Background(), path, database.Options{})
	if err != nil {
		t.Fatalf("open managed CLI assertion database: %v", err)
	}
	return databaseHandle
}

func countCLIRegistryRows(t *testing.T, databaseHandle *sql.DB, table string) int {
	t.Helper()
	if table != "registry_proposals" && table != "registry_installations" {
		t.Fatalf("unsupported managed CLI registry table %q", table)
	}
	var count int
	if err := databaseHandle.QueryRowContext(
		context.Background(), "SELECT COUNT(*) FROM "+table,
	).Scan(&count); err != nil {
		t.Fatalf("count managed CLI %s: %v", table, err)
	}
	return count
}

func assertManagedCLIWorkspaceExcludes(
	t *testing.T,
	fixture *managedCLIEnvironment,
	forbidden string,
) {
	t.Helper()
	for _, root := range []string{fixture.dataDirectory, fixture.repositoryRoot} {
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if !entry.Type().IsRegular() {
				return nil
			}
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if bytes.Contains(content, []byte(forbidden)) {
				return fmt.Errorf("file %s contains forbidden managed CLI value", path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scan managed CLI workspace: %v", err)
		}
	}
}
