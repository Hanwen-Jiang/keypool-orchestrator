package mcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	defaultVerificationOutputBytes = 1 << 20
	maxVerificationFixtureBytes    = 4 << 20
	defaultVerificationTimeout     = 2 * time.Minute
)

var ErrVerificationOutputTooLarge = errors.New("verification output exceeds size limit")

type FixedCommandRunner interface {
	Run(context.Context, string, []string, int64) ([]byte, error)
}

type LiveProbeRunner interface {
	Run(context.Context, registry.Proposal, registry.LiveAuthorization, int64) ([]byte, error)
}

type LocalVerificationOptions struct {
	RepositoryRoot string
	Commands       FixedCommandRunner
	LiveProbe      LiveProbeRunner
	MaxOutputBytes int64
	Timeout        time.Duration
}

type LocalVerificationExecutor struct {
	root           string
	commands       FixedCommandRunner
	liveProbe      LiveProbeRunner
	maxOutputBytes int64
	timeout        time.Duration
}

func NewLocalVerificationExecutor(options LocalVerificationOptions) (*LocalVerificationExecutor, error) {
	if options.RepositoryRoot == "" {
		return nil, fmt.Errorf("verification repository root is required")
	}
	absolute, err := filepath.Abs(options.RepositoryRoot)
	if err != nil {
		return nil, fmt.Errorf("resolve verification repository root: %w", err)
	}
	info, err := os.Lstat(absolute)
	if err != nil {
		return nil, fmt.Errorf("inspect verification repository root: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("verification repository root must be a non-symlink directory")
	}
	real, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return nil, fmt.Errorf("resolve verification repository root symlinks: %w", err)
	}
	commands := options.Commands
	if commands == nil {
		commands = execFixedCommandRunner{}
	}
	maxOutputBytes := options.MaxOutputBytes
	if maxOutputBytes <= 0 {
		maxOutputBytes = defaultVerificationOutputBytes
	}
	timeout := options.Timeout
	if timeout <= 0 {
		timeout = defaultVerificationTimeout
	}
	return &LocalVerificationExecutor{
		root: real, commands: commands, liveProbe: options.LiveProbe,
		maxOutputBytes: maxOutputBytes, timeout: timeout,
	}, nil
}

func (executor *LocalVerificationExecutor) Execute(
	ctx context.Context,
	kind registry.CheckKind,
	proposal registry.Proposal,
	authorization *registry.LiveAuthorization,
) (VerificationExecution, error) {
	checkContext, cancel := context.WithTimeout(ctx, executor.timeout)
	defer cancel()
	switch kind {
	case registry.CheckSchema:
		return executor.validateSchemas(proposal)
	case registry.CheckFixtures:
		return executor.replayFixtures(checkContext, proposal)
	case registry.CheckContracts:
		return executor.runContracts(checkContext, proposal)
	case registry.CheckSecretScan:
		return executor.runCommand(checkContext, kind, []string{"go", "run", "./cmd/secretscan", "--path", "."})
	case registry.CheckLiveProbe:
		if authorization == nil || !authorization.Approved || authorization.ApprovalID == "" {
			return VerificationExecution{}, fmt.Errorf("live verification requires explicit authorization")
		}
		if executor.liveProbe == nil {
			return VerificationExecution{}, fmt.Errorf("live probe runner is not configured")
		}
		output, err := executor.liveProbe.Run(checkContext, proposal, *authorization, executor.maxOutputBytes)
		if errors.Is(err, ErrVerificationOutputTooLarge) {
			return VerificationExecution{}, ErrVerificationOutputTooLarge
		}
		if int64(len(output)) > executor.maxOutputBytes {
			return VerificationExecution{}, ErrVerificationOutputTooLarge
		}
		if checkContext.Err() != nil {
			return VerificationExecution{}, checkContext.Err()
		}
		return outputExecution(kind, "explicit-live-probe", output, err == nil), nil
	default:
		return VerificationExecution{}, fmt.Errorf("unsupported local verification kind %q", kind)
	}
}

func (executor *LocalVerificationExecutor) validateSchemas(proposal registry.Proposal) (VerificationExecution, error) {
	documentJSON, err := json.Marshal(proposal.Document)
	if err != nil {
		return VerificationExecution{}, fmt.Errorf("encode proposal document: %w", err)
	}
	documentDigest := sha256.Sum256(documentJSON)
	if hex.EncodeToString(documentDigest[:]) != proposal.ContentSHA256 {
		return VerificationExecution{}, fmt.Errorf("proposal document content hash does not match")
	}
	draftJSON, err := json.Marshal(proposal.Document.Draft)
	if err != nil {
		return VerificationExecution{}, fmt.Errorf("encode proposal draft: %w", err)
	}
	var draftDocument any
	if err := json.Unmarshal(draftJSON, &draftDocument); err != nil {
		return VerificationExecution{}, fmt.Errorf("decode proposal draft schema input: %w", err)
	}
	schemaDocument := promptpack.ProposalDraftSchema()
	location, _ := schemaDocument["$id"].(string)
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(location, schemaDocument); err != nil {
		return VerificationExecution{}, fmt.Errorf("load proposal draft schema: %w", err)
	}
	schema, err := compiler.Compile(location)
	if err != nil {
		return VerificationExecution{}, fmt.Errorf("compile proposal draft schema: %w", err)
	}
	if err := schema.Validate(draftDocument); err != nil {
		return VerificationExecution{}, fmt.Errorf("validate proposal draft schema: %w", err)
	}
	schemaJSON, _ := json.Marshal(schemaDocument)
	evidence := []registry.EvidenceRef{
		newRegistryEvidence("schema", "proposal-draft.schema.json", schemaJSON),
		newRegistryEvidence("proposal", proposal.ID, documentJSON),
	}
	for _, artifact := range proposal.Document.Draft.Artifacts {
		digest := sha256.Sum256([]byte(artifact.Content))
		if artifact.SHA256 != hex.EncodeToString(digest[:]) {
			return VerificationExecution{}, fmt.Errorf("proposal artifact %q hash does not match", artifact.Path)
		}
		schemaName := ""
		switch artifact.Kind {
		case "site-manifest":
			schemaName = "site-manifest"
		case "connector-manifest":
			schemaName = "connector-manifest"
		}
		if schemaName != "" {
			var manifest any
			if err := json.Unmarshal([]byte(artifact.Content), &manifest); err != nil {
				return VerificationExecution{}, fmt.Errorf("decode %s artifact: %w", artifact.Kind, err)
			}
			if err := contracts.ValidateV1(schemaName, manifest); err != nil {
				return VerificationExecution{}, err
			}
		}
		evidence = append(evidence, registry.EvidenceRef{
			Kind: artifact.Kind, Name: artifact.Path, SHA256: artifact.SHA256,
		})
	}
	return VerificationExecution{Passed: true, Evidence: evidence}, nil
}

func (executor *LocalVerificationExecutor) replayFixtures(
	ctx context.Context,
	proposal registry.Proposal,
) (VerificationExecution, error) {
	if len(proposal.Document.FixturePaths) == 0 {
		return VerificationExecution{}, fmt.Errorf("proposal has no fixture paths")
	}
	evidence := make([]registry.EvidenceRef, 0, len(proposal.Document.FixturePaths))
	for _, relative := range proposal.Document.FixturePaths {
		if relative == "" || strings.Contains(relative, "\\") || path.Clean(relative) != relative ||
			path.IsAbs(relative) || relative == "." || relative == ".." || strings.HasPrefix(relative, "../") {
			return VerificationExecution{}, fmt.Errorf("fixture path %q is not canonical and relative", relative)
		}
		if err := rejectFixtureSymlinkAncestors(executor.root, relative); err != nil {
			return VerificationExecution{}, err
		}
		candidate := filepath.Join(executor.root, filepath.FromSlash(relative))
		info, err := os.Lstat(candidate)
		if err != nil {
			return VerificationExecution{}, fmt.Errorf("inspect fixture %q: %w", relative, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return VerificationExecution{}, fmt.Errorf("fixture %q cannot be a symlink", relative)
		}
		if !info.Mode().IsRegular() || info.Size() > maxVerificationFixtureBytes {
			return VerificationExecution{}, fmt.Errorf("fixture %q must be one bounded regular file", relative)
		}
		real, err := filepath.EvalSymlinks(candidate)
		if err != nil {
			return VerificationExecution{}, fmt.Errorf("resolve fixture %q: %w", relative, err)
		}
		contained, err := filepath.Rel(executor.root, real)
		if err != nil || contained == ".." || strings.HasPrefix(contained, ".."+string(filepath.Separator)) || filepath.IsAbs(contained) {
			return VerificationExecution{}, fmt.Errorf("fixture %q escapes repository root", relative)
		}
		content, err := os.ReadFile(real)
		if err != nil {
			return VerificationExecution{}, fmt.Errorf("read fixture %q: %w", relative, err)
		}
		evidence = append(evidence, newRegistryEvidence("fixture", relative, content))
	}
	command := fixtureReplayCommand(proposal.Document.Task)
	output, commandErr := executor.commands.Run(ctx, executor.root, command, executor.maxOutputBytes)
	if errors.Is(commandErr, ErrVerificationOutputTooLarge) {
		return VerificationExecution{}, ErrVerificationOutputTooLarge
	}
	if int64(len(output)) > executor.maxOutputBytes {
		return VerificationExecution{}, ErrVerificationOutputTooLarge
	}
	if ctx.Err() != nil {
		return VerificationExecution{}, ctx.Err()
	}
	execution := outputExecution(registry.CheckFixtures, strings.Join(command, " "), output, commandErr == nil)
	evidence = append(evidence, execution.Evidence...)
	return VerificationExecution{Passed: execution.Passed, Evidence: evidence}, nil
}

func rejectFixtureSymlinkAncestors(root, relative string) error {
	current := root
	for _, segment := range strings.Split(relative, "/") {
		current = filepath.Join(current, segment)
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("inspect fixture path component %q: %w", relative, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("fixture %q contains symlink ancestor", relative)
		}
	}
	return nil
}

func fixtureReplayCommand(task promptpack.TaskKind) []string {
	if task == promptpack.TaskCustomSink {
		return []string{"go", "test", "./internal/sinks", "-race", "-count=1"}
	}
	return []string{"make", "test-python"}
}

func (executor *LocalVerificationExecutor) runContracts(
	ctx context.Context,
	proposal registry.Proposal,
) (VerificationExecution, error) {
	var evidence []registry.EvidenceRef
	if proposal.SubjectKind == registry.SubjectKindAdapter {
		adapter, err := executor.runAdapterTests(ctx, proposal)
		if err != nil {
			return VerificationExecution{}, err
		}
		evidence = append(evidence, adapter.Evidence...)
		if !adapter.Passed {
			return VerificationExecution{Passed: false, Evidence: evidence}, nil
		}
	}
	repository, err := executor.runCommand(
		ctx, registry.CheckContracts, []string{"make", "test-contract"},
	)
	if err != nil {
		return VerificationExecution{}, err
	}
	evidence = append(evidence, repository.Evidence...)
	return VerificationExecution{Passed: repository.Passed, Evidence: evidence}, nil
}

func (executor *LocalVerificationExecutor) runAdapterTests(
	ctx context.Context,
	proposal registry.Proposal,
) (VerificationExecution, error) {
	files := make(map[string]string, len(proposal.Document.Draft.Artifacts)+1)
	language := ""
	sourceCount := 0
	testCount := 0
	for _, artifact := range proposal.Document.Draft.Artifacts {
		artifactLanguage, ok := adapterArtifactLanguage(artifact.Path)
		if !ok || (artifact.Kind != "adapter-source" && artifact.Kind != "adapter-test") {
			return VerificationExecution{}, fmt.Errorf("adapter proposal contains unsupported artifact %q", artifact.Path)
		}
		if language != "" && language != artifactLanguage {
			return VerificationExecution{}, fmt.Errorf("adapter proposal mixes implementation languages")
		}
		language = artifactLanguage
		files[artifact.Path] = artifact.Content
		if artifact.Kind == "adapter-source" {
			sourceCount++
		} else {
			testCount++
		}
	}
	if language == "" || sourceCount == 0 || testCount == 0 || sourceCount != testCount {
		return VerificationExecution{}, fmt.Errorf("adapter proposal requires matching source and test artifacts")
	}
	if language == "go" {
		files["go.mod"] = strings.Join([]string{
			"module github.com/keypool-orchestrator/keypool-orchestrator/proposalverify",
			"",
			"go 1.26.0",
			"",
			"require github.com/keypool-orchestrator/keypool-orchestrator v0.0.0",
			"replace github.com/keypool-orchestrator/keypool-orchestrator => " + strconv.Quote(executor.root),
			"",
		}, "\n")
	}
	parent, err := os.MkdirTemp("", ".keypool-adapter-verification-*")
	if err != nil {
		return VerificationExecution{}, fmt.Errorf("create adapter verification parent: %w", err)
	}
	defer os.RemoveAll(parent)
	parent, err = filepath.EvalSymlinks(parent)
	if err != nil {
		return VerificationExecution{}, fmt.Errorf("resolve adapter verification parent: %w", err)
	}
	if err := os.Chmod(parent, 0o700); err != nil {
		return VerificationExecution{}, fmt.Errorf("restrict adapter verification parent: %w", err)
	}
	stage := filepath.Join(parent, "proposal")
	if err := promptpack.WriteBundle(stage, promptpack.PromptPack{Files: files}); err != nil {
		return VerificationExecution{}, fmt.Errorf("stage adapter verification artifacts: %w", err)
	}
	command, err := executor.adapterTestCommand(language)
	if err != nil {
		return VerificationExecution{}, err
	}
	output, commandErr := executor.commands.Run(ctx, stage, command, executor.maxOutputBytes)
	if errors.Is(commandErr, ErrVerificationOutputTooLarge) {
		return VerificationExecution{}, ErrVerificationOutputTooLarge
	}
	if int64(len(output)) > executor.maxOutputBytes {
		return VerificationExecution{}, ErrVerificationOutputTooLarge
	}
	if ctx.Err() != nil {
		return VerificationExecution{}, ctx.Err()
	}
	return outputExecution(
		registry.CheckContracts, strings.Join(adapterCommandLabel(language), " "), output, commandErr == nil,
	), nil
}

func adapterArtifactLanguage(artifactPath string) (string, bool) {
	switch path.Ext(artifactPath) {
	case ".go":
		return "go", true
	case ".js":
		return "javascript", true
	case ".py":
		return "python", true
	default:
		return "", false
	}
}

func (executor *LocalVerificationExecutor) adapterTestCommand(language string) ([]string, error) {
	switch language {
	case "go":
		return []string{"go", "test", "./...", "-race", "-count=1"}, nil
	case "javascript":
		return []string{"node", "--test"}, nil
	case "python":
		python := filepath.Join(executor.root, ".venv", "bin", "python")
		if info, err := os.Stat(python); err == nil && info.Mode().IsRegular() {
			return []string{python, "-m", "pytest", ".", "-q"}, nil
		}
		return []string{"python3", "-m", "unittest", "discover", "-s", ".", "-p", "test_*.py"}, nil
	default:
		return nil, fmt.Errorf("unsupported adapter verification language %q", language)
	}
}

func adapterCommandLabel(language string) []string {
	switch language {
	case "go":
		return []string{"go", "test", "./...", "-race", "-count=1"}
	case "javascript":
		return []string{"node", "--test"}
	case "python":
		return []string{"python", "-m", "adapter-tests"}
	default:
		return []string{"adapter-tests"}
	}
}

func (executor *LocalVerificationExecutor) runCommand(
	ctx context.Context,
	kind registry.CheckKind,
	command []string,
) (VerificationExecution, error) {
	output, err := executor.commands.Run(ctx, executor.root, append([]string(nil), command...), executor.maxOutputBytes)
	if errors.Is(err, ErrVerificationOutputTooLarge) {
		return VerificationExecution{}, ErrVerificationOutputTooLarge
	}
	if int64(len(output)) > executor.maxOutputBytes {
		return VerificationExecution{}, ErrVerificationOutputTooLarge
	}
	if ctx.Err() != nil {
		return VerificationExecution{}, ctx.Err()
	}
	return outputExecution(kind, strings.Join(command, " "), output, err == nil), nil
}

func outputExecution(
	kind registry.CheckKind,
	name string,
	output []byte,
	passed bool,
) VerificationExecution {
	return VerificationExecution{
		Passed:   passed,
		Evidence: []registry.EvidenceRef{newRegistryEvidence(string(kind), name, output)},
	}
}

func newRegistryEvidence(kind, name string, content []byte) registry.EvidenceRef {
	digest := sha256.Sum256(content)
	return registry.EvidenceRef{Kind: kind, Name: name, SHA256: hex.EncodeToString(digest[:])}
}

type execFixedCommandRunner struct{}

func (execFixedCommandRunner) Run(
	ctx context.Context,
	directory string,
	command []string,
	maxOutputBytes int64,
) ([]byte, error) {
	if len(command) == 0 {
		return nil, fmt.Errorf("verification command is empty")
	}
	process := exec.CommandContext(ctx, command[0], command[1:]...)
	process.Dir = directory
	runtimeRoot, environment, err := verificationCommandEnvironment()
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(runtimeRoot)
	process.Env = environment
	output := &boundedOutput{limit: maxOutputBytes}
	process.Stdout = output
	process.Stderr = output
	err = process.Run()
	if output.overflow {
		return output.Bytes(), ErrVerificationOutputTooLarge
	}
	return output.Bytes(), err
}

func verificationCommandEnvironment() (string, []string, error) {
	runtimeRoot, err := os.MkdirTemp("", ".keypool-verification-command-*")
	if err != nil {
		return "", nil, fmt.Errorf("create verification command runtime: %w", err)
	}
	cleanup := func(err error) (string, []string, error) {
		_ = os.RemoveAll(runtimeRoot)
		return "", nil, err
	}
	if err := os.Chmod(runtimeRoot, 0o700); err != nil {
		return cleanup(fmt.Errorf("restrict verification command runtime: %w", err))
	}
	home := filepath.Join(runtimeRoot, "home")
	temporary := filepath.Join(runtimeRoot, "tmp")
	goCache := filepath.Join(runtimeRoot, "go-build")
	for _, directory := range []string{home, temporary, goCache} {
		if err := os.Mkdir(directory, 0o700); err != nil {
			return cleanup(fmt.Errorf("create verification command directory: %w", err))
		}
	}
	moduleCache := os.Getenv("GOMODCACHE")
	if moduleCache == "" {
		goPath := os.Getenv("GOPATH")
		if goPath == "" {
			userHome, err := os.UserHomeDir()
			if err != nil {
				return cleanup(fmt.Errorf("locate Go module cache: %w", err))
			}
			goPath = filepath.Join(userHome, "go")
		}
		goPath = strings.Split(goPath, string(os.PathListSeparator))[0]
		moduleCache = filepath.Join(goPath, "pkg", "mod")
	}
	environment := []string{
		"GOCACHE=" + goCache,
		"GOENV=off",
		"GOMODCACHE=" + moduleCache,
		"GONOSUMDB=*",
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOTOOLCHAIN=local",
		"GOWORK=off",
		"HOME=" + home,
		"LANG=C.UTF-8",
		"NO_COLOR=1",
		"PATH=" + os.Getenv("PATH"),
		"PYTHONDONTWRITEBYTECODE=1",
		"PYTHONNOUSERSITE=1",
		"TMPDIR=" + temporary,
	}
	return runtimeRoot, environment, nil
}

type boundedOutput struct {
	bytes.Buffer
	limit    int64
	overflow bool
}

func (output *boundedOutput) Write(value []byte) (int, error) {
	remaining := output.limit - int64(output.Len())
	if remaining <= 0 {
		output.overflow = true
		return 0, ErrVerificationOutputTooLarge
	}
	if int64(len(value)) > remaining {
		written, _ := output.Buffer.Write(value[:remaining])
		output.overflow = true
		return written, ErrVerificationOutputTooLarge
	}
	return output.Buffer.Write(value)
}

var _ io.Writer = (*boundedOutput)(nil)
