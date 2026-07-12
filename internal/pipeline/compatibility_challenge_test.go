package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/solver"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestConfiguredChallengeProviderLeavesUnselectedProfilesManualAndRejectsProxyFallback(t *testing.T) {
	provider := newTestConfiguredChallengeProvider(t, nil, nil)
	input := challengePrepareFixture(t, challengeProfileJSON(t, map[string]any{}))
	attempt, err := provider.Prepare(context.Background(), input)
	if err != nil || attempt != nil {
		t.Fatalf("unselected provider attempt=%#v error=%v", attempt, err)
	}

	input.ResolvedConfigJSON = challengeProfileJSON(t, remoteSolverProfile())
	input.BrowserProxy = BrowserProxyBinding{
		Policy: "required",
		Lease: &contracts.ResourceLease{
			LeaseID: "lease-proxy", ResourceType: "proxy", ResourceID: "proxy-live",
			ExpiresAt: time.Now().Add(time.Minute),
		},
		SecretReference: challengeSecretReference(t, "env://FIXTURE_PROXY"),
	}
	if _, err := provider.Prepare(context.Background(), input); err == nil {
		t.Fatal("providerless remote solver silently accepted a proxied browser")
	} else {
		var typed *workflow.TypedError
		if !errors.As(err, &typed) || typed.Category != workflow.ErrorInvalidConfig {
			t.Fatalf("proxy mismatch error=%T %v", err, err)
		}
	}
}

func TestConfiguredRemoteChallengeProviderConsumesOneOwnerOnlyArtifact(t *testing.T) {
	const solutionValue = "FIXTURE.REMOTE.CHALLENGE.TOKEN"
	var dispatchCalls int
	var captured workers.DispatchInput
	provider := newTestConfiguredChallengeProvider(t, func(
		_ context.Context,
		input workers.DispatchInput,
	) (contracts.JobResult, error) {
		dispatchCalls++
		captured = input
		artifactRef := "artifacts/challenge-solution.secret"
		artifactPath := filepath.Join(input.Request.RunDirectory, filepath.FromSlash(artifactRef))
		if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
			t.Fatalf("create challenge artifact directory: %v", err)
		}
		if err := os.WriteFile(artifactPath, []byte(solutionValue+"\n"), 0o600); err != nil {
			t.Fatalf("write challenge artifact: %v", err)
		}
		return contracts.JobResult{
			SchemaVersion: "v1", JobID: input.Request.JobID, AttemptID: input.Request.AttemptID,
			Status: "succeeded",
			Outputs: []map[string]any{{
				"kind": "challenge-solution", "challengeType": "turnstile",
				"tokenRef": (&secrets.Reference{
					Scheme: secrets.SchemeFile, Locator: artifactPath,
				}).String(),
				"secretArtifactRef": artifactRef,
			}},
			Diagnostics: contracts.Diagnostics{
				Summary: "challenge solved", ArtifactRefs: []string{artifactRef},
				Fields: map[string]any{"challengeType": "turnstile"},
			},
		}, nil
	}, nil)
	input := challengePrepareFixture(t, challengeProfileJSON(t, remoteSolverProfile()))
	attempt, err := provider.Prepare(context.Background(), input)
	if err != nil || attempt == nil {
		t.Fatalf("prepare remote challenge attempt=%#v error=%v", attempt, err)
	}
	cancelledContext, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := attempt.Solve(cancelledContext, attemptbroker.ChallengeRequest{
		IdentityRef: input.IdentityRef, Purpose: input.Purpose,
		Challenge: attemptbroker.Challenge{
			SchemaVersion: "v1", Type: attemptbroker.ChallengeTurnstile,
			WebsiteURL: "https://github.com/signup", SiteKey: "0x4AAAAAAFixtureKey",
		},
	}); !errors.Is(err, context.Canceled) || dispatchCalls != 0 {
		t.Fatalf("pre-cancelled remote solve error=%v dispatchCalls=%d", err, dispatchCalls)
	}
	if _, err := attempt.Solve(context.Background(), attemptbroker.ChallengeRequest{
		IdentityRef: input.IdentityRef, Purpose: input.Purpose,
		Challenge: attemptbroker.Challenge{
			SchemaVersion: "v1", Type: attemptbroker.ChallengeFunCaptcha,
			WebsiteURL: "https://github.com/signup", SiteKey: "fixture-public-key",
		},
	}); err == nil || dispatchCalls != 0 {
		t.Fatalf("unadvertised remote challenge error=%v dispatchCalls=%d", err, dispatchCalls)
	} else {
		var failure *attemptbroker.Failure
		if !errors.As(err, &failure) || failure.Category != "manual_required" {
			t.Fatalf("unadvertised remote challenge failure=%#v", failure)
		}
	}
	solution, err := attempt.Solve(context.Background(), attemptbroker.ChallengeRequest{
		IdentityRef: input.IdentityRef, Purpose: input.Purpose,
		Challenge: attemptbroker.Challenge{
			SchemaVersion: "v1", Type: attemptbroker.ChallengeTurnstile,
			WebsiteURL: "https://github.com/signup", SiteKey: "0x4AAAAAAFixtureKey",
			Metadata: map[string]string{"action": "signup"},
		},
	})
	if err != nil {
		t.Fatalf("solve remote challenge: %v", err)
	}
	if dispatchCalls != 1 || solution.Kind != attemptbroker.SolutionToken ||
		string(solution.Token) != solutionValue {
		t.Fatalf("remote calls=%d solution=%#v", dispatchCalls, solution)
	}
	if captured.Mode != "live" || captured.Request.TaskType != "challenge.solve" ||
		len(captured.Request.Leases) != 0 ||
		captured.SecretReferences["solver.token"].String() != "env://FIXTURE_SOLVER_TOKEN" {
		t.Fatalf("remote dispatch=%#v", captured)
	}
	providerConfig, _ := captured.Request.Config["provider"].(map[string]any)
	if providerConfig["providerId"] != "2captcha" || providerConfig["proxyPolicy"] != "providerless" ||
		providerConfig["tokenInput"] != "solver.token" {
		t.Fatalf("remote provider config=%#v", providerConfig)
	}
	challengeConfig, _ := captured.Request.Config["challenge"].(map[string]any)
	if challengeConfig["type"] != "turnstile" || challengeConfig["siteKey"] != "0x4AAAAAAFixtureKey" {
		t.Fatalf("remote challenge config=%#v", challengeConfig)
	}
	if _, err := os.Lstat(filepath.Join(input.RunDirectory, "artifacts", "challenge-solution.secret")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("consumed challenge artifact remains: %v", err)
	}
}

func TestConfiguredLocalChallengeProviderStartsLazilyWithExactBrowserProxy(t *testing.T) {
	root := t.TempDir()
	executable := filepath.Join(root, "local-solver")
	configPath := filepath.Join(root, "local-solver.json")
	if err := os.WriteFile(executable, []byte("fixture executable"), 0o700); err != nil {
		t.Fatalf("write local solver executable: %v", err)
	}
	if err := os.WriteFile(configPath, []byte("{}\n"), 0o600); err != nil {
		t.Fatalf("write local solver config: %v", err)
	}
	profile := localSolverProfile(executable, configPath)
	lease := &contracts.ResourceLease{
		LeaseID: "lease-proxy", ResourceType: "proxy", ResourceID: "proxy-live",
		ExpiresAt: time.Now().Add(time.Minute),
	}
	input := challengePrepareFixture(t, challengeProfileJSON(t, profile))
	pinnedProxy := []byte(challengeFixtureProxyURL())
	input.BrowserProxy = BrowserProxyBinding{
		Policy: "required", Lease: lease, PinnedURL: pinnedProxy,
		SecretReference: challengeSecretReference(t, "env://MISSING_PINNED_PROXY"),
	}
	local := &recordingLocalChallengeSolver{}
	startCalls := 0
	provider := newTestConfiguredChallengeProvider(t, nil, func(
		_ context.Context,
		config solver.Config,
		request solver.StartRequest,
	) (localChallengeSolver, error) {
		startCalls++
		if config.ExecutablePath != executable || config.ConfigPath != configPath ||
			config.RunDirectory != input.RunDirectory || request.AttemptID != input.AttemptID ||
			!request.Selected {
			t.Fatalf("local start config=%#v request=%#v", config, request)
		}
		return local, nil
	})
	attempt, err := provider.Prepare(context.Background(), input)
	if err != nil || attempt == nil || startCalls != 0 {
		t.Fatalf("prepare local attempt=%#v startCalls=%d error=%v", attempt, startCalls, err)
	}
	source, ok := attempt.(challengeRuntimeSecretSource)
	if !ok || string(source.RuntimeSecrets()[githubProxyInput]) != challengeFixtureProxyURL() {
		t.Fatalf("pinned browser runtime proxy=%#v", source.RuntimeSecrets())
	}
	if _, err := attempt.Solve(context.Background(), attemptbroker.ChallengeRequest{
		IdentityRef: input.IdentityRef, Purpose: input.Purpose,
		Challenge: attemptbroker.Challenge{
			SchemaVersion: "v1", Type: attemptbroker.ChallengeHCaptcha,
			WebsiteURL: "https://github.com/signup", SiteKey: "fixture-hcaptcha-key",
		},
	}); err == nil || startCalls != 0 {
		t.Fatalf("unadvertised local challenge error=%v startCalls=%d", err, startCalls)
	} else {
		var failure *attemptbroker.Failure
		if !errors.As(err, &failure) || failure.Category != "manual_required" {
			t.Fatalf("unadvertised local challenge failure=%#v", failure)
		}
	}
	solution, err := attempt.Solve(context.Background(), attemptbroker.ChallengeRequest{
		IdentityRef: input.IdentityRef, Purpose: input.Purpose,
		Challenge: attemptbroker.Challenge{
			SchemaVersion: "v1", Type: attemptbroker.ChallengeTurnstile,
			WebsiteURL: "https://github.com/signup", SiteKey: "0x4AAAAAAFixtureKey",
		},
	})
	if err != nil || solution.Kind != attemptbroker.SolutionToken || startCalls != 1 ||
		local.solveCalls != 1 || local.closeCalls != 1 {
		t.Fatalf("local solution=%#v start=%d solve=%d close=%d error=%v",
			solution, startCalls, local.solveCalls, local.closeCalls, err)
	}
	if local.request.Proxy == nil || local.request.Proxy.LeaseID != lease.LeaseID ||
		local.request.Proxy.ResourceID != lease.ResourceID ||
		local.proxyURL != challengeFixtureProxyURL() ||
		!allOTPZero(local.request.Proxy.URL) {
		t.Fatalf("local proxy request=%#v", local.request.Proxy)
	}
}

type recordingLocalChallengeSolver struct {
	request    solver.SolveRequest
	proxyURL   string
	solveCalls int
	closeCalls int
}

func (local *recordingLocalChallengeSolver) Solve(
	_ context.Context,
	request solver.SolveRequest,
) (attemptbroker.ChallengeSolution, error) {
	local.solveCalls++
	local.request = request
	if request.Proxy != nil {
		local.proxyURL = string(request.Proxy.URL)
	}
	return attemptbroker.ChallengeSolution{
		Kind: attemptbroker.SolutionToken, Token: []byte("FIXTURE.LOCAL.CHALLENGE.TOKEN"),
	}, nil
}

func (local *recordingLocalChallengeSolver) Close() error {
	local.closeCalls++
	return nil
}

func newTestConfiguredChallengeProvider(
	t *testing.T,
	dispatch compatibilityOTPDispatch,
	startLocal localSolverStart,
) *ConfiguredChallengeProvider {
	t.Helper()
	if dispatch == nil {
		dispatch = func(context.Context, workers.DispatchInput) (contracts.JobResult, error) {
			return contracts.JobResult{}, errors.New("unexpected remote challenge dispatch")
		}
	}
	provider, err := newConfiguredChallengeProvider(configuredChallengeProviderOptions{
		Process: workers.ProcessSpec{Command: "compatibility-fixture"}, Dispatch: dispatch,
		Resolver: secrets.NewResolver(secrets.ResolverOptions{}), StartLocal: startLocal,
	})
	if err != nil {
		t.Fatalf("create configured challenge provider: %v", err)
	}
	return provider
}

func challengePrepareFixture(t *testing.T, resolved string) ChallengePrepareInput {
	t.Helper()
	runDirectory := otpRunDirectory(t)
	t.Setenv("FIXTURE_PROXY", challengeFixtureProxyURL())
	t.Setenv("FIXTURE_SOLVER_TOKEN", "FIXTURE_REMOTE_SOLVER_TOKEN")
	return ChallengePrepareInput{
		Mode: "live", JobID: "job-challenge", AttemptID: "attempt-challenge",
		ProfileRevisionID: "profile-challenge", ResolvedConfigJSON: resolved,
		RunDirectory: runDirectory, IdentityRef: "identity-challenge",
		Purpose: attemptbroker.PurposeGitHubSignup, Deadline: time.Now().Add(30 * time.Second),
		BrowserProxy: BrowserProxyBinding{Policy: "direct"}, Redactor: secrets.NewRedactor(),
	}
}

func challengeFixtureProxyURL() string {
	return strings.Join([]string{
		"http://fixture-user", ":", "fixture-pass@127.0.0.1:8080",
	}, "")
}

func challengeProfileJSON(t *testing.T, solverProfile map[string]any) string {
	t.Helper()
	config := map[string]any{"protocol": "gh-session"}
	if len(solverProfile) > 0 {
		config["connectors"] = map[string]any{"solver": solverProfile["connectorId"]}
		config["solver"] = solverProfile["config"]
	}
	encoded, err := json.Marshal(map[string]any{"config": config})
	if err != nil {
		t.Fatalf("encode challenge profile: %v", err)
	}
	return string(encoded)
}

func remoteSolverProfile() map[string]any {
	return map[string]any{
		"connectorId": "solver-documented-api",
		"config": map[string]any{
			"provider": "2captcha", "token_ref": "env://FIXTURE_SOLVER_TOKEN",
			"capabilities":        []string{"turnstile", "hcaptcha", "tencent"},
			"create_endpoint":     "https://solver.fixture.invalid/createTask",
			"poll_endpoint":       "https://solver.fixture.invalid/getTaskResult",
			"cancel_endpoint":     "https://solver.fixture.invalid/cancelTask",
			"allow_insecure_http": false, "timeout_ms": 1000,
			"poll_interval_ms": 25, "max_polls": 3, "max_response_bytes": 65536,
			"proxy_policy": "providerless",
		},
	}
}

func localSolverProfile(executable, configPath string) map[string]any {
	return map[string]any{
		"connectorId": "solver-local-supervised",
		"config": map[string]any{
			"executable_path": executable, "config_path": configPath,
			"arguments": []string{"--serve"}, "capabilities": []string{"turnstile"},
			"readiness_timeout_ms": 1000, "shutdown_timeout_ms": 500,
			"poll_interval_ms": 25, "max_polls": 3, "max_start_attempts": 2,
			"proxy_policy": "required",
		},
	}
}

func challengeSecretReference(t *testing.T, raw string) *secrets.Reference {
	t.Helper()
	reference, err := secrets.ParseReference(raw)
	if err != nil {
		t.Fatalf("parse challenge secret reference: %v", err)
	}
	return &reference
}

func TestRemoteSolverProfileFixtureIsStable(t *testing.T) {
	profile := remoteSolverProfile()["config"].(map[string]any)
	if !reflect.DeepEqual(profile["capabilities"], []string{"turnstile", "hcaptcha", "tencent"}) {
		t.Fatalf("remote capability fixture=%#v", profile["capabilities"])
	}
}

func TestChallengeArtifactCleanupDoesNotFollowDirectorySymlink(t *testing.T) {
	runDirectory := otpRunDirectory(t)
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "challenge-solution.secret")
	if err := os.WriteFile(outsideFile, []byte("MUST_REMAIN\n"), 0o600); err != nil {
		t.Fatalf("write outside challenge artifact: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(runDirectory, "artifacts")); err != nil {
		t.Fatalf("link challenge artifact directory: %v", err)
	}

	removeChallengeArtifacts(runDirectory)

	if content, err := os.ReadFile(outsideFile); err != nil || string(content) != "MUST_REMAIN\n" {
		t.Fatalf("outside challenge artifact content=%q error=%v", content, err)
	}
}
