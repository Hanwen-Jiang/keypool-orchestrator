package pipeline

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

func TestConfiguredChallengeProviderRunsRemoteLifecycleThroughRealStdioWorker(t *testing.T) {
	const solutionValue = "FIXTURE.REAL.STDIO.CHALLENGE.TOKEN"
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		defer request.Body.Close()
		var payload map[string]any
		if request.Method != http.MethodPost || json.NewDecoder(request.Body).Decode(&payload) != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/createTask":
			calls.Add(1)
			task, _ := payload["task"].(map[string]any)
			if payload["clientKey"] != "FIXTURE_REMOTE_SOLVER_TOKEN" ||
				task["type"] != "TurnstileTaskProxyless" ||
				task["websiteURL"] != "https://github.com/signup" ||
				task["websiteKey"] != "0x4AAAAAAFixtureKey" {
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(writer).Encode(map[string]any{
				"errorId": 0, "taskId": "fixture-real-stdio-task",
			})
		case "/getTaskResult":
			calls.Add(1)
			if payload["clientKey"] != "FIXTURE_REMOTE_SOLVER_TOKEN" ||
				payload["taskId"] != "fixture-real-stdio-task" {
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(writer).Encode(map[string]any{
				"errorId": 0, "status": "ready",
				"solution": map[string]any{"token": solutionValue},
			})
		case "/cancelTask":
			t.Errorf("successful remote lifecycle unexpectedly cancelled")
			_ = json.NewEncoder(writer).Encode(map[string]any{"errorId": 0, "status": "cancelled"})
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	repositoryRoot, err = filepath.EvalSymlinks(repositoryRoot)
	if err != nil {
		t.Fatalf("canonicalize repository root: %v", err)
	}
	process := workers.ProcessSpec{
		Command:   filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-compatibility.sh"),
		Directory: repositoryRoot,
		Env: []string{
			"KEYPOOL_APP_ROOT=" + repositoryRoot,
			"KEYPOOL_ENABLE_LIVE_WORKERS=1",
		},
	}
	resolver := secrets.NewResolver(secrets.ResolverOptions{})
	supervisor := workers.NewSupervisor(workers.SupervisorOptions{Resolver: resolver})
	provider, err := newConfiguredChallengeProvider(configuredChallengeProviderOptions{
		Process: process, Resolver: resolver,
		Dispatch: func(ctx context.Context, input workers.DispatchInput) (contracts.JobResult, error) {
			return supervisor.Dispatch(ctx, input, nil)
		},
	})
	if err != nil {
		t.Fatalf("create real configured challenge provider: %v", err)
	}
	profile := remoteSolverProfile()
	config := profile["config"].(map[string]any)
	config["create_endpoint"] = server.URL + "/createTask"
	config["poll_endpoint"] = server.URL + "/getTaskResult"
	config["cancel_endpoint"] = server.URL + "/cancelTask"
	config["allow_insecure_http"] = true
	input := challengePrepareFixture(t, challengeProfileJSON(t, profile))
	attempt, err := provider.Prepare(context.Background(), input)
	if err != nil {
		t.Fatalf("prepare real remote challenge: %v", err)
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
		t.Fatalf("solve real remote challenge: %v", err)
	}
	if calls.Load() != 2 || solution.Kind != attemptbroker.SolutionToken ||
		string(solution.Token) != solutionValue {
		t.Fatalf("real remote calls=%d solution=%#v", calls.Load(), solution)
	}
	if _, err := os.Lstat(filepath.Join(
		input.RunDirectory, "artifacts", "challenge-solution.secret",
	)); !os.IsNotExist(err) {
		t.Fatalf("real remote solution artifact remains: %v", err)
	}
}
