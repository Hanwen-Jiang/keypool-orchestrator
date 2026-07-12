package solver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
)

func TestSupervisorStartsOnlyForEnabledSelectedAttemptsAndUsesOwnerOnlySocket(t *testing.T) {
	missingRoot := filepath.Join(t.TempDir(), "missing")
	for _, test := range []struct {
		name     string
		enabled  bool
		selected bool
	}{
		{name: "disabled", enabled: false, selected: true},
		{name: "not selected", enabled: true, selected: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			instance, err := Start(context.Background(), Config{
				Enabled: test.enabled, RunDirectory: missingRoot,
			}, StartRequest{Selected: test.selected, AttemptID: "attempt-local"})
			if !errors.Is(err, ErrDisabled) || instance != nil {
				t.Fatalf("gated start instance=%#v error=%v", instance, err)
			}
			if _, statErr := os.Lstat(missingRoot); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("gated start touched filesystem: %v", statErr)
			}
		})
	}

	config, fixture := newTestConfig(t, helperConfig{Mode: "ready"})
	registrar := &recordingRegistrar{}
	config.Redactor = registrar
	instance, err := Start(
		context.Background(), config,
		StartRequest{Selected: true, AttemptID: "attempt-local"},
	)
	if err != nil {
		t.Fatalf("start local solver: %v", err)
	}
	if !registrar.hasLength(43) {
		t.Fatalf("local solver auth capability was not registered")
	}
	assertOwnerOnlySocket(t, instance.SocketPath())
	if lines := markerLines(t, fixture.markerPath); len(lines) != 1 || lines[0] != "start" {
		t.Fatalf("helper starts=%v", lines)
	}
	if err := instance.Close(); err != nil {
		t.Fatalf("close local solver: %v", err)
	}
	assertSolverDirectoryRemoved(t, config.RunDirectory)
}

func TestSupervisorRejectsImplicitOrPermissiveExecutableAndConfigPaths(t *testing.T) {
	config, _ := newTestConfig(t, helperConfig{Mode: "ready"})
	executableLink := filepath.Join(config.RunDirectory, "solver-link")
	if err := os.Symlink(config.ExecutablePath, executableLink); err != nil {
		t.Fatalf("create executable symlink: %v", err)
	}
	configLink := filepath.Join(config.RunDirectory, "config-link")
	if err := os.Symlink(config.ConfigPath, configLink); err != nil {
		t.Fatalf("create config symlink: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(Config) Config
	}{
		{
			name:   "relative executable",
			mutate: func(value Config) Config { value.ExecutablePath = "solver"; return value },
		},
		{
			name:   "executable symlink",
			mutate: func(value Config) Config { value.ExecutablePath = executableLink; return value },
		},
		{
			name:   "config symlink",
			mutate: func(value Config) Config { value.ConfigPath = configLink; return value },
		},
		{
			name:   "relative config",
			mutate: func(value Config) Config { value.ConfigPath = "solver.json"; return value },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			instance, err := Start(
				context.Background(), test.mutate(config),
				StartRequest{Selected: true, AttemptID: "attempt-local"},
			)
			if !errors.Is(err, ErrInvalidConfig) || instance != nil {
				t.Fatalf("invalid boundary instance=%#v error=%v", instance, err)
			}
		})
	}
	if err := os.Chmod(config.ConfigPath, 0o644); err != nil {
		t.Fatalf("make config permissive: %v", err)
	}
	instance, err := Start(
		context.Background(), config,
		StartRequest{Selected: true, AttemptID: "attempt-local"},
	)
	if !errors.Is(err, ErrInvalidConfig) || instance != nil {
		t.Fatalf("permissive config instance=%#v error=%v", instance, err)
	}
}

func TestSupervisorBoundsReadinessAndStartupCrashAttemptsWithoutPortKilling(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start unrelated listener: %v", err)
	}
	defer listener.Close()

	crashConfig, crashFixture := newTestConfig(t, helperConfig{
		Mode: "crash", EmitOutput: true,
	})
	crashConfig.MaxStartAttempts = 3
	instance, err := Start(
		context.Background(), crashConfig,
		StartRequest{Selected: true, AttemptID: "attempt-crash"},
	)
	if !errors.Is(err, ErrUnavailable) || instance != nil ||
		strings.Contains(fmt.Sprint(err), helperPrivateOutput()) {
		t.Fatalf("crash ceiling instance=%#v error=%v", instance, err)
	}
	if lines := markerLines(t, crashFixture.markerPath); len(lines) != 3 {
		t.Fatalf("crash starts=%v want 3", lines)
	}
	assertTCPListenerReachable(t, listener.Addr().String())
	assertSolverDirectoryRemoved(t, crashConfig.RunDirectory)

	hangConfig, hangFixture := newTestConfig(t, helperConfig{Mode: "hang"})
	hangConfig.ReadinessTimeout = 80 * time.Millisecond
	hangConfig.MaxStartAttempts = 1
	started := time.Now()
	instance, err = Start(
		context.Background(), hangConfig,
		StartRequest{Selected: true, AttemptID: "attempt-hang"},
	)
	if !errors.Is(err, ErrUnavailable) || instance != nil || time.Since(started) > time.Second {
		t.Fatalf("bounded readiness instance=%#v elapsed=%v error=%v", instance, time.Since(started), err)
	}
	pid := waitForPID(t, hangFixture.pidPath)
	waitForProcessExit(t, pid)
	assertTCPListenerReachable(t, listener.Addr().String())
}

func TestLocalSolverCreatePollReturnsRedactedSolutionWithExactProxyLease(t *testing.T) {
	config, fixture := newTestConfig(t, helperConfig{
		Mode: "ready", RequireProxy: true, EmitOutput: true,
	})
	registrar := &recordingRegistrar{}
	config.Redactor = registrar
	instance, err := Start(
		context.Background(), config,
		StartRequest{Selected: true, AttemptID: "attempt-solve"},
	)
	if err != nil {
		t.Fatalf("start solve fixture: %v", err)
	}
	defer instance.Close()
	proxyURL := []byte(strings.Join([]string{
		"http://fixture-user", "fixture-pass@proxy.invalid:8080",
	}, ":"))
	solution, err := instance.Solve(context.Background(), SolveRequest{
		IdentityRef: "identity-local",
		Purpose:     attemptbroker.PurposeGitHubSignup,
		Challenge: attemptbroker.Challenge{
			SchemaVersion: "v1", Type: attemptbroker.ChallengeTurnstile,
			WebsiteURL: "https://github.com/signup", SiteKey: "fixture-site-key",
			Metadata: map[string]string{"action": "signup"},
		},
		Proxy: &ProxyLease{
			LeaseID: "proxy-lease-fixture", ResourceID: "proxy-resource-fixture", URL: proxyURL,
			ExpiresAt: time.Now().Add(time.Minute),
		},
	})
	if err != nil {
		t.Fatalf("solve local challenge: %v", err)
	}
	if solution.Kind != attemptbroker.SolutionToken || string(solution.Token) != helperSolution() {
		t.Fatalf("local solution=%#v", solution)
	}
	if !registrar.contains(proxyURL) || !registrar.contains(solution.Token) {
		t.Fatalf("proxy or solution was not registered for redaction")
	}
	if lines := markerLines(t, fixture.markerPath); !equalStrings(
		lines, []string{"start", "create", "poll", "poll"},
	) {
		t.Fatalf("local operations=%v", lines)
	}
}

func TestLocalSolverCancellationAndTypedFailureCancelRemoteTaskOnce(t *testing.T) {
	t.Run("context deadline", func(t *testing.T) {
		config, fixture := newTestConfig(t, helperConfig{Mode: "processing"})
		config.PollInterval = 20 * time.Millisecond
		instance, err := Start(
			context.Background(), config,
			StartRequest{Selected: true, AttemptID: "attempt-cancel"},
		)
		if err != nil {
			t.Fatalf("start cancellation fixture: %v", err)
		}
		defer instance.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 70*time.Millisecond)
		defer cancel()
		_, err = instance.Solve(ctx, localSolveRequest())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cancelled solve error=%v", err)
		}
		waitForMarker(t, fixture.markerPath, "cancel")
		if countMarker(t, fixture.markerPath, "cancel") != 1 {
			t.Fatalf("cancel count=%d", countMarker(t, fixture.markerPath, "cancel"))
		}
	})

	t.Run("typed provider failure", func(t *testing.T) {
		config, fixture := newTestConfig(t, helperConfig{Mode: "provider-error"})
		instance, err := Start(
			context.Background(), config,
			StartRequest{Selected: true, AttemptID: "attempt-failure"},
		)
		if err != nil {
			t.Fatalf("start failure fixture: %v", err)
		}
		defer instance.Close()
		_, err = instance.Solve(context.Background(), localSolveRequest())
		var failure *attemptbroker.Failure
		if !errors.As(err, &failure) || failure.Category != "unsupported_capability" ||
			failure.ReasonCode != "unsupported" || strings.Contains(fmt.Sprint(err), helperPrivateOutput()) {
			t.Fatalf("typed failure=%#v error=%v", failure, err)
		}
		waitForMarker(t, fixture.markerPath, "cancel")
		if countMarker(t, fixture.markerPath, "cancel") != 1 {
			t.Fatalf("provider failure cancel count=%d", countMarker(t, fixture.markerPath, "cancel"))
		}
	})
}

func TestLocalSolverRejectsInvalidPollProjectionWithoutProviderText(t *testing.T) {
	config, fixture := newTestConfig(t, helperConfig{Mode: "invalid-poll", EmitOutput: true})
	instance, err := Start(
		context.Background(), config,
		StartRequest{Selected: true, AttemptID: "attempt-invalid"},
	)
	if err != nil {
		t.Fatalf("start invalid fixture: %v", err)
	}
	defer instance.Close()
	_, err = instance.Solve(context.Background(), localSolveRequest())
	var failure *attemptbroker.Failure
	if !errors.As(err, &failure) || failure.Category != "fatal" ||
		failure.ReasonCode != "provider_failed" || strings.Contains(fmt.Sprint(err), helperPrivateOutput()) {
		t.Fatalf("invalid projection failure=%#v error=%v", failure, err)
	}
	waitForMarker(t, fixture.markerPath, "cancel")
}

func TestLocalSolverRejectsUnboundMetadataBoundsAndExpiredProxyBeforeCreate(t *testing.T) {
	config, fixture := newTestConfig(t, helperConfig{Mode: "ready"})
	instance, err := Start(
		context.Background(), config,
		StartRequest{Selected: true, AttemptID: "attempt-input-gate"},
	)
	if err != nil {
		t.Fatalf("start input-gate fixture: %v", err)
	}
	defer instance.Close()
	tests := []SolveRequest{
		func() SolveRequest {
			value := localSolveRequest()
			value.Challenge.Metadata = map[string]string{
				"proxyURL": "http://proxy.invalid:8080",
			}
			return value
		}(),
		func() SolveRequest {
			value := localSolveRequest()
			value.Challenge.Bounds = &attemptbroker.CoordinateBounds{Width: 320, Height: 240}
			return value
		}(),
		func() SolveRequest {
			value := localSolveRequest()
			value.Proxy = &ProxyLease{
				LeaseID: "proxy-lease-fixture", ResourceID: "proxy-resource-fixture",
				URL: []byte("http://proxy.invalid:8080"), ExpiresAt: time.Now().Add(-time.Second),
			}
			return value
		}(),
	}
	for _, request := range tests {
		_, solveErr := instance.Solve(context.Background(), request)
		var failure *attemptbroker.Failure
		if !errors.As(solveErr, &failure) || failure.Category != "invalid_config" ||
			failure.ReasonCode != "invalid_request" {
			t.Fatalf("invalid solve request failure=%#v error=%v", failure, solveErr)
		}
	}
	cancelledContext, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = instance.Solve(cancelledContext, localSolveRequest())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled solve error=%v", err)
	}
	if lines := markerLines(t, fixture.markerPath); !equalStrings(lines, []string{"start"}) {
		t.Fatalf("invalid input reached local solver: %v", lines)
	}
}

type helperConfig struct {
	Mode              string `json:"mode"`
	MarkerPath        string `json:"markerPath"`
	PIDPath           string `json:"pidPath"`
	GrandchildPIDPath string `json:"grandchildPidPath"`
	RequireProxy      bool   `json:"requireProxy"`
	SpawnGrandchild   bool   `json:"spawnGrandchild"`
	EmitOutput        bool   `json:"emitOutput"`
}

type testFixture struct {
	markerPath        string
	pidPath           string
	grandchildPIDPath string
}

func newTestConfig(t *testing.T, helper helperConfig) (Config, testFixture) {
	t.Helper()
	runDirectory, err := os.MkdirTemp("/tmp", "keypool-local-solver-")
	if err != nil {
		t.Fatalf("create local solver run directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(runDirectory) })
	if err := os.Chmod(runDirectory, 0o700); err != nil {
		t.Fatalf("restrict local solver run directory: %v", err)
	}
	helper.MarkerPath = filepath.Join(runDirectory, "helper-operations")
	helper.PIDPath = filepath.Join(runDirectory, "helper-pid")
	helper.GrandchildPIDPath = filepath.Join(runDirectory, "helper-grandchild-pid")
	configPath := filepath.Join(runDirectory, "helper-config.json")
	encoded, err := json.Marshal(helper)
	if err != nil {
		t.Fatalf("encode helper config: %v", err)
	}
	if err := os.WriteFile(configPath, encoded, 0o600); err != nil {
		t.Fatalf("write helper config: %v", err)
	}
	executablePath, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test executable: %v", err)
	}
	return Config{
			Enabled: true, ExecutablePath: executablePath,
			Arguments:  []string{"-test.run=^TestLocalSolverHelperProcess$", "--"},
			ConfigPath: configPath, RunDirectory: runDirectory,
			ReadinessTimeout: 2 * time.Second, ShutdownTimeout: 500 * time.Millisecond,
			PollInterval: 20 * time.Millisecond, MaxPolls: 10, MaxStartAttempts: 1,
			Random: bytes.NewReader(bytes.Repeat([]byte{0x31}, 128)),
		}, testFixture{
			markerPath: helper.MarkerPath, pidPath: helper.PIDPath,
			grandchildPIDPath: helper.GrandchildPIDPath,
		}
}

func localSolveRequest() SolveRequest {
	return SolveRequest{
		IdentityRef: "identity-local",
		Purpose:     attemptbroker.PurposeGitHubSignup,
		Challenge: attemptbroker.Challenge{
			SchemaVersion: "v1", Type: attemptbroker.ChallengeTurnstile,
			WebsiteURL: "https://github.com/signup", SiteKey: "fixture-site-key",
		},
	}
}

type recordingRegistrar struct {
	mutex  sync.Mutex
	values [][]byte
}

func (registrar *recordingRegistrar) AddSecret(value []byte) {
	registrar.mutex.Lock()
	defer registrar.mutex.Unlock()
	registrar.values = append(registrar.values, append([]byte(nil), value...))
}

func (registrar *recordingRegistrar) contains(value []byte) bool {
	registrar.mutex.Lock()
	defer registrar.mutex.Unlock()
	for _, candidate := range registrar.values {
		if bytes.Equal(candidate, value) {
			return true
		}
	}
	return false
}

func (registrar *recordingRegistrar) hasLength(length int) bool {
	registrar.mutex.Lock()
	defer registrar.mutex.Unlock()
	for _, value := range registrar.values {
		if len(value) == length {
			return true
		}
	}
	return false
}

func TestLocalSolverHelperProcess(t *testing.T) {
	configPath := os.Getenv(localSolverConfigEnvironment)
	socketPath := os.Getenv(localSolverSocketEnvironment)
	authToken := os.Getenv(localSolverCapabilityEnvironment)
	if configPath == "" || socketPath == "" || authToken == "" {
		return
	}
	content, err := os.ReadFile(configPath)
	if err != nil {
		os.Exit(91)
	}
	var config helperConfig
	if json.Unmarshal(content, &config) != nil {
		os.Exit(92)
	}
	appendMarker(config.MarkerPath, "start")
	_ = os.WriteFile(config.PIDPath, []byte(strconv.Itoa(os.Getpid())), 0o600)
	if config.EmitOutput {
		_, _ = fmt.Fprintln(os.Stdout, helperPrivateOutput())
		_, _ = fmt.Fprintln(os.Stderr, helperPrivateOutput())
	}
	if config.Mode == "crash" {
		os.Exit(17)
	}
	if config.Mode == "hang" {
		select {}
	}
	if config.SpawnGrandchild {
		command := exec.Command("/bin/sleep", "30")
		if command.Start() != nil {
			os.Exit(93)
		}
		_ = os.WriteFile(
			config.GrandchildPIDPath,
			[]byte(strconv.Itoa(command.Process.Pid)),
			0o600,
		)
	}
	_ = os.Remove(socketPath)
	listener, err := net.Listen("unix", socketPath)
	if err != nil || os.Chmod(socketPath, 0o600) != nil {
		os.Exit(94)
	}
	var mutex sync.Mutex
	polls := 0
	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer "+authToken {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		if request.Method == http.MethodGet && request.URL.Path == "/v1/health" {
			writeHelperJSON(writer, map[string]any{
				"schemaVersion": "v1", "status": "ready",
				"capabilities": []string{"challenge.solve"},
			})
			return
		}
		if request.Method != http.MethodPost {
			writer.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, readErr := io.ReadAll(io.LimitReader(request.Body, 32*1024+1))
		if readErr != nil || len(body) > 32*1024 {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		var value map[string]any
		if json.Unmarshal(body, &value) != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		switch request.URL.Path {
		case "/v1/tasks/create":
			if config.RequireProxy && !validHelperProxy(value["proxy"]) {
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
			appendMarker(config.MarkerPath, "create")
			writeHelperJSON(writer, map[string]any{
				"schemaVersion": "v1", "status": "accepted", "taskId": "local-task-fixture",
			})
		case "/v1/tasks/poll":
			appendMarker(config.MarkerPath, "poll")
			mutex.Lock()
			polls++
			currentPoll := polls
			mutex.Unlock()
			if config.Mode == "provider-error" {
				writeHelperJSON(writer, map[string]any{
					"schemaVersion": "v1", "status": "failed",
					"error": map[string]string{
						"category": "unsupported_capability", "reasonCode": "unsupported",
					},
				})
				return
			}
			if config.Mode == "invalid-poll" {
				writeHelperJSON(writer, map[string]any{
					"schemaVersion": "v1", "status": "ready",
					"solution": map[string]any{
						"kind": "token", "token": helperSolution(), "providerText": helperPrivateOutput(),
					},
				})
				return
			}
			if config.Mode == "processing" || currentPoll == 1 {
				writeHelperJSON(writer, map[string]any{
					"schemaVersion": "v1", "status": "processing",
				})
				return
			}
			writeHelperJSON(writer, map[string]any{
				"schemaVersion": "v1", "status": "ready",
				"solution": map[string]any{"kind": "token", "token": helperSolution()},
			})
		case "/v1/tasks/cancel":
			appendMarker(config.MarkerPath, "cancel")
			writeHelperJSON(writer, map[string]any{
				"schemaVersion": "v1", "status": "cancelled",
			})
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	})
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	if server.Serve(listener) != nil {
		os.Exit(95)
	}
}

func validHelperProxy(value any) bool {
	proxy, ok := value.(map[string]any)
	if !ok {
		return false
	}
	wantURL := strings.Join([]string{
		"http://fixture-user", "fixture-pass@proxy.invalid:8080",
	}, ":")
	return proxy["leaseId"] == "proxy-lease-fixture" &&
		proxy["resourceId"] == "proxy-resource-fixture" && proxy["url"] == wantURL
}

func writeHelperJSON(writer http.ResponseWriter, value any) {
	encoded, _ := json.Marshal(value)
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(encoded)
}

func appendMarker(path, value string) {
	descriptor, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer descriptor.Close()
	_, _ = descriptor.WriteString(value + "\n")
}

func helperPrivateOutput() string {
	return strings.Join([]string{"PRIVATE", "LOCAL", "SOLVER", "OUTPUT"}, "_")
}

func helperSolution() string {
	return strings.Join([]string{"LOCAL", "SOLVER", "SOLUTION"}, "_")
}

func markerLines(t *testing.T, path string) []string {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("read marker %q: %v", path, err)
	}
	value := strings.TrimSpace(string(content))
	if value == "" {
		return nil
	}
	return strings.Split(value, "\n")
}

func countMarker(t *testing.T, path, value string) int {
	t.Helper()
	count := 0
	for _, line := range markerLines(t, path) {
		if line == value {
			count++
		}
	}
	return count
}

func waitForMarker(t *testing.T, path, value string) {
	t.Helper()
	waitFor(t, func() bool { return countMarker(t, path, value) > 0 })
}

func waitForPID(t *testing.T, path string) int {
	t.Helper()
	var pid int
	waitFor(t, func() bool {
		content, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(string(content))
		return err == nil && pid > 0
	})
	return pid
}

func waitForProcessExit(t *testing.T, pid int) {
	t.Helper()
	waitFor(t, func() bool { return syscall.Kill(pid, 0) != nil })
}

func waitFor(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !predicate() {
		if time.Now().After(deadline) {
			t.Fatalf("condition was not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertOwnerOnlySocket(t *testing.T, socketPath string) {
	t.Helper()
	info, err := os.Lstat(socketPath)
	if err != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("local solver socket info=%v error=%v", info, err)
	}
	directoryInfo, err := os.Stat(filepath.Dir(socketPath))
	if err != nil || !directoryInfo.IsDir() || directoryInfo.Mode().Perm() != 0o700 {
		t.Fatalf("local solver directory info=%v error=%v", directoryInfo, err)
	}
}

func assertSolverDirectoryRemoved(t *testing.T, runDirectory string) {
	t.Helper()
	_, err := os.Lstat(filepath.Join(runDirectory, "local-solver"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local solver directory remains: %v", err)
	}
}

func assertTCPListenerReachable(t *testing.T, address string) {
	t.Helper()
	connection, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("unrelated listener was affected: %v", err)
	}
	_ = connection.Close()
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
