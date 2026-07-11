package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

func TestLocalVerificationExecutorUsesNativeSchemasFixturesAndFixedCommands(t *testing.T) {
	server, registryService, _ := openMCPRegistryServer(t)
	request := proposalRequestFixture(
		"new-site", "fixture-new-api", "registry/sites/fixture-new-api/1.0.0",
	)
	if result := callMCPTool(t, server, "site.draft_manifest", map[string]any{
		"proposalId": "proposal-local-verifier", "version": "1.0.0",
		"request": request, "manifest": readManifestFixture(t, "site-manifest.json"),
	}); result.IsError {
		t.Fatalf("create local verifier proposal=%#v", result)
	}
	proposal, err := registryService.GetProposal(context.Background(), "proposal-local-verifier")
	if err != nil {
		t.Fatalf("load local verifier proposal: %v", err)
	}

	root := canonicalVerificationRoot(t)
	fixturePath := filepath.Join(root, filepath.FromSlash(request.FixturePaths[0]))
	if err := os.MkdirAll(filepath.Dir(fixturePath), 0o700); err != nil {
		t.Fatalf("create fixture directory: %v", err)
	}
	fixtureContent := []byte(`{"fixture":"local-replay"}`)
	if err := os.WriteFile(fixturePath, fixtureContent, 0o600); err != nil {
		t.Fatalf("write verification fixture: %v", err)
	}
	runner := &recordingFixedCommandRunner{
		outputs: map[string][]byte{
			"make test-python":                 []byte("fixture replay output remains hash-only"),
			"make test-contract":               []byte("contract output remains hash-only"),
			"go run ./cmd/secretscan --path .": []byte("PASS secret-scan findings=0"),
		},
	}
	live := &recordingLiveProbeRunner{output: []byte("live result remains hash-only")}
	executor, err := NewLocalVerificationExecutor(LocalVerificationOptions{
		RepositoryRoot: root, Commands: runner, LiveProbe: live,
	})
	if err != nil {
		t.Fatalf("create local verification executor: %v", err)
	}

	schema, err := executor.Execute(context.Background(), registry.CheckSchema, proposal, nil)
	if err != nil || !schema.Passed || len(schema.Evidence) < 2 {
		t.Fatalf("schema execution=%#v error=%v", schema, err)
	}
	fixtures, err := executor.Execute(context.Background(), registry.CheckFixtures, proposal, nil)
	if err != nil || !fixtures.Passed || len(fixtures.Evidence) != 2 {
		t.Fatalf("fixture execution=%#v error=%v", fixtures, err)
	}
	fixtureDigest := sha256.Sum256(fixtureContent)
	if fixtures.Evidence[0].Name != request.FixturePaths[0] ||
		fixtures.Evidence[0].SHA256 != hex.EncodeToString(fixtureDigest[:]) {
		t.Fatalf("fixture evidence=%#v", fixtures.Evidence)
	}
	contracts, err := executor.Execute(context.Background(), registry.CheckContracts, proposal, nil)
	if err != nil || !contracts.Passed {
		t.Fatalf("contract execution=%#v error=%v", contracts, err)
	}
	scan, err := executor.Execute(context.Background(), registry.CheckSecretScan, proposal, nil)
	if err != nil || !scan.Passed {
		t.Fatalf("secret scan execution=%#v error=%v", scan, err)
	}
	if !reflect.DeepEqual(runner.commands, [][]string{
		{"make", "test-python"},
		{"make", "test-contract"},
		{"go", "run", "./cmd/secretscan", "--path", "."},
	}) {
		t.Fatalf("fixed verification commands=%#v", runner.commands)
	}
	allExecutionEvidence := append([]registry.EvidenceRef(nil), fixtures.Evidence...)
	allExecutionEvidence = append(allExecutionEvidence, contracts.Evidence...)
	allExecutionEvidence = append(allExecutionEvidence, scan.Evidence...)
	encodedEvidence := fmtVerificationEvidence(t, allExecutionEvidence)
	for _, raw := range []string{
		"fixture replay output remains hash-only",
		"contract output remains hash-only",
		"PASS secret-scan findings=0",
	} {
		if strings.Contains(encodedEvidence, raw) {
			t.Fatalf("verification evidence leaked command output %q: %s", raw, encodedEvidence)
		}
	}

	authorization := &registry.LiveAuthorization{Approved: true, ApprovalID: "approval-local-fixture"}
	liveResult, err := executor.Execute(context.Background(), registry.CheckLiveProbe, proposal, authorization)
	if err != nil || !liveResult.Passed || live.calls != 1 || live.approvalID != authorization.ApprovalID {
		t.Fatalf("live execution=%#v calls=%d approval=%q error=%v", liveResult, live.calls, live.approvalID, err)
	}
}

func TestLocalVerificationExecutorRejectsFixtureSymlinkEscape(t *testing.T) {
	server, registryService, _ := openMCPRegistryServer(t)
	request := proposalRequestFixture(
		"new-site", "fixture-new-api", "registry/sites/fixture-new-api/1.0.0",
	)
	if result := callMCPTool(t, server, "site.draft_manifest", map[string]any{
		"proposalId": "proposal-symlink-fixture", "version": "1.0.0",
		"request": request, "manifest": readManifestFixture(t, "site-manifest.json"),
	}); result.IsError {
		t.Fatalf("create symlink proposal fixture=%#v", result)
	}
	proposal, _ := registryService.GetProposal(context.Background(), "proposal-symlink-fixture")
	root := canonicalVerificationRoot(t)
	outside := filepath.Join(filepath.Dir(root), "outside-fixture.json")
	if err := os.WriteFile(outside, []byte("outside"), 0o600); err != nil {
		t.Fatalf("write outside fixture: %v", err)
	}
	fixturePath := filepath.Join(root, filepath.FromSlash(request.FixturePaths[0]))
	if err := os.MkdirAll(filepath.Dir(fixturePath), 0o700); err != nil {
		t.Fatalf("create symlink fixture directory: %v", err)
	}
	if err := os.Symlink(outside, fixturePath); err != nil {
		t.Fatalf("create fixture symlink: %v", err)
	}
	executor, err := NewLocalVerificationExecutor(LocalVerificationOptions{RepositoryRoot: root})
	if err != nil {
		t.Fatalf("create local verifier: %v", err)
	}
	if _, err := executor.Execute(context.Background(), registry.CheckFixtures, proposal, nil); err == nil ||
		!strings.Contains(err.Error(), "symlink") {
		t.Fatalf("fixture symlink error=%v", err)
	}
}

func TestLocalVerificationExecutorTreatsRunnerOutputOverflowAsHardError(t *testing.T) {
	server, registryService, _ := openMCPRegistryServer(t)
	request := proposalRequestFixture(
		"new-site", "fixture-new-api", "registry/sites/fixture-new-api/1.0.0",
	)
	if result := callMCPTool(t, server, "site.draft_manifest", map[string]any{
		"proposalId": "proposal-output-overflow", "version": "1.0.0",
		"request": request, "manifest": readManifestFixture(t, "site-manifest.json"),
	}); result.IsError {
		t.Fatalf("create output-overflow proposal=%#v", result)
	}
	proposal, err := registryService.GetProposal(context.Background(), "proposal-output-overflow")
	if err != nil {
		t.Fatalf("load output-overflow proposal: %v", err)
	}

	root := canonicalVerificationRoot(t)
	fixturePath := filepath.Join(root, filepath.FromSlash(request.FixturePaths[0]))
	if err := os.MkdirAll(filepath.Dir(fixturePath), 0o700); err != nil {
		t.Fatalf("create overflow fixture directory: %v", err)
	}
	if err := os.WriteFile(fixturePath, []byte(`{"fixture":true}`), 0o600); err != nil {
		t.Fatalf("write overflow fixture: %v", err)
	}
	runner := &recordingFixedCommandRunner{
		outputs: map[string][]byte{
			"make test-python":                 []byte("bounded fixture output"),
			"make test-contract":               []byte("bounded contract output"),
			"go run ./cmd/secretscan --path .": []byte("bounded scan output"),
		},
		errors: map[string]error{
			"make test-python":                 ErrVerificationOutputTooLarge,
			"make test-contract":               ErrVerificationOutputTooLarge,
			"go run ./cmd/secretscan --path .": ErrVerificationOutputTooLarge,
		},
	}
	live := &recordingLiveProbeRunner{
		output: []byte("bounded live output"), err: ErrVerificationOutputTooLarge,
	}
	executor, err := NewLocalVerificationExecutor(LocalVerificationOptions{
		RepositoryRoot: root, Commands: runner, LiveProbe: live,
	})
	if err != nil {
		t.Fatalf("create output-overflow verifier: %v", err)
	}

	tests := []struct {
		kind          registry.CheckKind
		authorization *registry.LiveAuthorization
	}{
		{kind: registry.CheckFixtures},
		{kind: registry.CheckContracts},
		{kind: registry.CheckSecretScan},
		{
			kind: registry.CheckLiveProbe,
			authorization: &registry.LiveAuthorization{
				Approved: true, ApprovalID: "approval-output-overflow",
			},
		},
	}
	for _, test := range tests {
		t.Run(string(test.kind), func(t *testing.T) {
			if _, err := executor.Execute(
				context.Background(), test.kind, proposal, test.authorization,
			); !errors.Is(err, ErrVerificationOutputTooLarge) {
				t.Fatalf("overflow error=%v want %v", err, ErrVerificationOutputTooLarge)
			}
		})
	}
}

func TestLocalVerificationExecutorRejectsFixtureSymlinkAncestorInsideRoot(t *testing.T) {
	server, registryService, _ := openMCPRegistryServer(t)
	request := proposalRequestFixture(
		"new-site", "fixture-new-api", "registry/sites/fixture-new-api/1.0.0",
	)
	if result := callMCPTool(t, server, "site.draft_manifest", map[string]any{
		"proposalId": "proposal-internal-symlink-fixture", "version": "1.0.0",
		"request": request, "manifest": readManifestFixture(t, "site-manifest.json"),
	}); result.IsError {
		t.Fatalf("create internal-symlink proposal=%#v", result)
	}
	proposal, err := registryService.GetProposal(context.Background(), "proposal-internal-symlink-fixture")
	if err != nil {
		t.Fatalf("load internal-symlink proposal: %v", err)
	}

	root := canonicalVerificationRoot(t)
	realFixture := filepath.Join(root, "actual-fixtures", "sites", "new-api.json")
	if err := os.MkdirAll(filepath.Dir(realFixture), 0o700); err != nil {
		t.Fatalf("create real fixture directory: %v", err)
	}
	if err := os.WriteFile(realFixture, []byte(`{"fixture":true}`), 0o600); err != nil {
		t.Fatalf("write real fixture: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "testdata"), 0o700); err != nil {
		t.Fatalf("create fixture symlink parent: %v", err)
	}
	if err := os.Symlink(
		filepath.Join(root, "actual-fixtures"),
		filepath.Join(root, "testdata", "fixtures"),
	); err != nil {
		t.Fatalf("create internal fixture ancestor symlink: %v", err)
	}
	executor, err := NewLocalVerificationExecutor(LocalVerificationOptions{
		RepositoryRoot: root,
		Commands: &recordingFixedCommandRunner{outputs: map[string][]byte{
			"make test-python": []byte("must not run"),
		}},
	})
	if err != nil {
		t.Fatalf("create internal-symlink verifier: %v", err)
	}
	if _, err := executor.Execute(
		context.Background(), registry.CheckFixtures, proposal, nil,
	); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("internal fixture ancestor symlink error=%v", err)
	}
}

func TestLocalVerificationExecutorRunsAdapterArtifactsInIsolatedStageBeforeRepositoryContracts(t *testing.T) {
	server, registryService, _ := openMCPRegistryServer(t)
	request := proposalRequestFixture(
		"mail-api", "custom-mail-adapter", "registry/adapters/custom-mail-adapter/1.0.0",
	)
	result := callMCPTool(t, server, "adapter.scaffold_minimal", map[string]any{
		"proposalId": "proposal-adapter-verification", "version": "1.0.0",
		"request": request, "language": "go",
		"interfaceMethods": []string{"Allocate"}, "implementedMethods": []string{},
		"methodDrafts": []map[string]any{{
			"name":           "Allocate",
			"implementation": "package adapter\n\nfunc Allocate() error { return nil }\n",
			"test":           "package adapter\n\nimport \"testing\"\n\nfunc TestAllocate(t *testing.T) { if err := Allocate(); err != nil { t.Fatal(err) } }\n",
		}},
	})
	if result.IsError {
		t.Fatalf("create adapter verification proposal=%#v", result)
	}
	proposal, err := registryService.GetProposal(context.Background(), "proposal-adapter-verification")
	if err != nil {
		t.Fatalf("load adapter verification proposal: %v", err)
	}

	root := canonicalVerificationRoot(t)
	runner := &recordingFixedCommandRunner{
		outputs: map[string][]byte{
			"go test ./... -race -count=1": []byte("proposal adapter tests passed"),
			"make test-contract":           []byte("repository contracts passed"),
		},
		inspect: func(directory string, command []string) error {
			if strings.Join(command, " ") != "go test ./... -race -count=1" {
				return nil
			}
			if directory == root {
				return fmt.Errorf("adapter tests ran in repository root")
			}
			for _, artifact := range proposal.Document.Draft.Artifacts {
				content, err := os.ReadFile(filepath.Join(directory, filepath.FromSlash(artifact.Path)))
				if err != nil {
					return fmt.Errorf("read staged artifact %q: %w", artifact.Path, err)
				}
				if string(content) != artifact.Content {
					return fmt.Errorf("staged artifact %q changed", artifact.Path)
				}
			}
			return nil
		},
	}
	executor, err := NewLocalVerificationExecutor(LocalVerificationOptions{
		RepositoryRoot: root, Commands: runner,
	})
	if err != nil {
		t.Fatalf("create adapter verification executor: %v", err)
	}
	execution, err := executor.Execute(context.Background(), registry.CheckContracts, proposal, nil)
	if err != nil || !execution.Passed {
		t.Fatalf("adapter contract execution=%#v error=%v", execution, err)
	}
	if !reflect.DeepEqual(runner.commands, [][]string{
		{"go", "test", "./...", "-race", "-count=1"},
		{"make", "test-contract"},
	}) || !reflect.DeepEqual(runner.directories, []string{runner.directories[0], root}) ||
		runner.directories[0] == root || len(execution.Evidence) != 2 {
		t.Fatalf("adapter verification directories=%#v commands=%#v evidence=%#v", runner.directories, runner.commands, execution.Evidence)
	}
}

func TestLocalVerificationExecutorExecutesStagedGoAdapterTests(t *testing.T) {
	t.Setenv("KEYPOOL_VERIFICATION_SECRET", "MUST_NOT_REACH_ADAPTER_TEST")
	server, registryService, _ := openMCPRegistryServer(t)
	repositoryRoot, err := filepath.EvalSymlinks(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root for adapter execution: %v", err)
	}
	executor, err := NewLocalVerificationExecutor(LocalVerificationOptions{RepositoryRoot: repositoryRoot})
	if err != nil {
		t.Fatalf("create real adapter verification executor: %v", err)
	}
	tests := []struct {
		name     string
		version  string
		proposal string
		testBody string
		wantPass bool
	}{
		{
			name: "passing generated test", version: "1.0.0", proposal: "proposal-adapter-real-pass",
			testBody: "package adapter\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\nfunc TestValue(t *testing.T) {\n\tif Value() != 7 { t.Fatal(\"wrong value\") }\n\tif os.Getenv(\"KEYPOOL_VERIFICATION_SECRET\") != \"\" { t.Fatal(\"inherited controller environment\") }\n}\n",
			wantPass: true,
		},
		{
			name: "failing generated test", version: "2.0.0", proposal: "proposal-adapter-real-fail",
			testBody: "package adapter\n\nimport \"testing\"\n\nfunc TestValue(t *testing.T) { if Value() != 8 { t.Fatal(\"wrong value\") } }\n",
			wantPass: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := proposalRequestFixture(
				"mail-api", "custom-mail-adapter",
				"registry/adapters/custom-mail-adapter/"+test.version,
			)
			result := callMCPTool(t, server, "adapter.scaffold_minimal", map[string]any{
				"proposalId": test.proposal, "version": test.version,
				"request": request, "language": "go",
				"interfaceMethods": []string{"Value"}, "implementedMethods": []string{},
				"methodDrafts": []map[string]any{{
					"name":           "Value",
					"implementation": "package adapter\n\nfunc Value() int { return 7 }\n",
					"test":           test.testBody,
				}},
			})
			if result.IsError {
				t.Fatalf("create real adapter proposal=%#v", result)
			}
			proposal, err := registryService.GetProposal(context.Background(), test.proposal)
			if err != nil {
				t.Fatalf("load real adapter proposal: %v", err)
			}
			execution, err := executor.runAdapterTests(context.Background(), proposal)
			if err != nil || execution.Passed != test.wantPass || len(execution.Evidence) != 1 {
				t.Fatalf("real adapter execution=%#v wantPass=%t error=%v", execution, test.wantPass, err)
			}
		})
	}
}

func TestFixedCommandRunnerExecutesRepositoryContractsWithSanitizedEnvironment(t *testing.T) {
	t.Setenv("KEYPOOL_VERIFICATION_SECRET", "MUST_NOT_BE_REQUIRED_BY_CONTRACTS")
	repositoryRoot, err := filepath.EvalSymlinks(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root for fixed contract runner: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	output, err := (execFixedCommandRunner{}).Run(
		ctx, repositoryRoot, []string{"make", "test-contract"}, defaultVerificationOutputBytes,
	)
	if err != nil {
		t.Fatalf("sanitized repository contract command failed: %v output=%s", err, output)
	}
	if len(output) == 0 || len(output) > defaultVerificationOutputBytes {
		t.Fatalf("sanitized repository contract output bytes=%d", len(output))
	}
}

type recordingFixedCommandRunner struct {
	commands    [][]string
	directories []string
	outputs     map[string][]byte
	errors      map[string]error
	inspect     func(string, []string) error
}

func (runner *recordingFixedCommandRunner) Run(
	_ context.Context,
	directory string,
	command []string,
	_ int64,
) ([]byte, error) {
	runner.commands = append(runner.commands, append([]string(nil), command...))
	runner.directories = append(runner.directories, directory)
	if runner.inspect != nil {
		if err := runner.inspect(directory, command); err != nil {
			return nil, err
		}
	}
	output, exists := runner.outputs[strings.Join(command, " ")]
	if !exists {
		return nil, errors.New("unexpected command")
	}
	return append([]byte(nil), output...), runner.errors[strings.Join(command, " ")]
}

type recordingLiveProbeRunner struct {
	output     []byte
	err        error
	calls      int
	approvalID string
}

func (runner *recordingLiveProbeRunner) Run(
	_ context.Context,
	_ registry.Proposal,
	authorization registry.LiveAuthorization,
	_ int64,
) ([]byte, error) {
	runner.calls++
	runner.approvalID = authorization.ApprovalID
	return append([]byte(nil), runner.output...), runner.err
}

func canonicalVerificationRoot(t *testing.T) string {
	t.Helper()
	real, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve verification root: %v", err)
	}
	return real
}

func fmtVerificationEvidence(t *testing.T, evidence []registry.EvidenceRef) string {
	t.Helper()
	encoded, err := json.Marshal(evidence)
	if err != nil {
		t.Fatalf("encode verification evidence: %v", err)
	}
	return string(encoded)
}
