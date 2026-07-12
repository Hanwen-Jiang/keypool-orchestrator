package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/api"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/mcp"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/pipeline"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/preflight"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

const httpShutdownTimeout = 5 * time.Second

const liveWorkerEnvironment = "KEYPOOL_ENABLE_LIVE_WORKERS"

type workerHealthProjection struct {
	Status            string   `json:"status"`
	EnabledModes      []string `json:"enabledModes,omitempty"`
	EnabledTransports []string `json:"enabledTransports,omitempty"`
	ReadinessReason   string   `json:"readinessReason,omitempty"`
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	os.Exit(runContext(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	return runContext(context.Background(), args, stdout, stderr)
}

func runContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	for _, argument := range args {
		if argument == "-h" || argument == "--help" {
			writeUsage(stdout)
			return 0
		}
	}
	flags := flag.NewFlagSet("poold", flag.ContinueOnError)
	flags.SetOutput(stderr)
	databasePath := flags.String("database", "", "path to the SQLite controller database")
	recoverOnly := flags.Bool("recover-only", false, "run startup recovery and exit")
	listenAddress := flags.String("listen", "", "optional REST API listen address")
	apiTokenRef := flags.String("api-token-ref", "", "secret reference for REST API bearer authentication")
	repositoryRoot := flags.String("repository-root", "", "repository root used by local workers")
	runRoot := flags.String("run-root", "", "owner-only worker run directory")
	fixtureRoot := flags.String("fixture-root", "", "read-only sanitized fixture directory")
	githubWorker := flags.String("github-worker", "", "GitHub worker executable")
	compatibilityWorker := flags.String("compatibility-worker", "", "compatibility worker executable")
	enableLiveWorkers := flags.Bool("enable-live-workers", false, "enable implemented live worker modes")
	pollInterval := flags.Duration("poll-interval", 500*time.Millisecond, "queued job polling interval")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *databasePath == "" {
		_, _ = fmt.Fprintln(stderr, "poold: --database is required")
		return 2
	}
	if (*listenAddress == "") != (*apiTokenRef == "") {
		_, _ = fmt.Fprintln(stderr, "poold: --listen and --api-token-ref must be configured together")
		return 2
	}
	if *recoverOnly && *listenAddress != "" {
		_, _ = fmt.Fprintln(stderr, "poold: --recover-only cannot serve the REST API")
		return 2
	}
	pipelineValues := []string{
		*repositoryRoot, *runRoot, *fixtureRoot, *githubWorker, *compatibilityWorker,
	}
	pipelineConfigured := false
	for _, value := range pipelineValues {
		pipelineConfigured = pipelineConfigured || value != ""
	}
	if pipelineConfigured {
		for _, value := range pipelineValues {
			if value == "" {
				_, _ = fmt.Fprintln(stderr, "poold: worker roots and both workers must be configured together")
				return 2
			}
		}
	}
	if *enableLiveWorkers && !pipelineConfigured {
		_, _ = fmt.Fprintln(stderr, "poold: --enable-live-workers requires configured worker processes")
		return 2
	}
	if *pollInterval <= 0 {
		_, _ = fmt.Fprintln(stderr, "poold: --poll-interval must be positive")
		return 2
	}
	databaseHandle, err := database.Open(ctx, *databasePath, database.Options{})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: open database: %v\n", err)
		return 1
	}
	defer databaseHandle.Close()
	preflightValidator, err := newControllerPreflight(databaseHandle)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: configure option preflight: %v\n", err)
		return 1
	}

	triggerService := scheduler.NewTriggerService(databaseHandle, scheduler.TriggerServiceOptions{})
	schedulerRunner := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{
		Triggerer: triggerService,
		Inventory: scheduler.NewPersistentInventory(
			databaseHandle,
			scheduler.PersistentInventoryOptions{},
		),
	})
	var acquisition daemon.Runner
	var sinkResolver daemon.SinkResolver
	var workerSupervisor *workers.Supervisor
	var workerProcesses []struct {
		name string
		spec workers.ProcessSpec
	}
	if pipelineConfigured {
		realRepositoryRoot, err := canonicalDirectory(*repositoryRoot)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: repository root: %v\n", err)
			return 1
		}
		realFixtureRoot, err := canonicalDirectory(*fixtureRoot)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: fixture root: %v\n", err)
			return 1
		}
		absoluteRunRoot, err := filepath.Abs(*runRoot)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: run root: %v\n", err)
			return 1
		}
		for name, command := range map[string]string{
			"GitHub": *githubWorker, "compatibility": *compatibilityWorker,
		} {
			if !filepath.IsAbs(command) {
				_, _ = fmt.Fprintf(stderr, "poold: %s worker path must be absolute\n", name)
				return 2
			}
			info, err := os.Stat(command)
			if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
				_, _ = fmt.Fprintf(stderr, "poold: %s worker must be an executable regular file\n", name)
				return 1
			}
		}
		resolver := secrets.NewResolver(secrets.ResolverOptions{})
		workerSupervisor = workers.NewSupervisor(workers.SupervisorOptions{Resolver: resolver})
		workerProcesses = []struct {
			name string
			spec workers.ProcessSpec
		}{
			{name: "github", spec: controllerWorkerSpec(*githubWorker, realRepositoryRoot, *enableLiveWorkers)},
			{name: "compatibility", spec: controllerWorkerSpec(*compatibilityWorker, realRepositoryRoot, *enableLiveWorkers)},
		}
		acquisition, err = pipeline.NewRunner(databaseHandle, pipeline.Options{
			Supervisor:          workerSupervisor,
			GitHubWorker:        workerProcesses[0].spec,
			CompatibilityWorker: workerProcesses[1].spec,
			RunRoot:             absoluteRunRoot, FixtureRoot: realFixtureRoot,
			SecretResolver: resolver, EnableLiveOTP: *enableLiveWorkers,
			EnableLiveChallenge: *enableLiveWorkers,
		})
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: configure acquisition pipeline: %v\n", err)
			return 1
		}
		sinkResolver, err = sinks.NewProfileResolver(databaseHandle, sinks.ProfileResolverOptions{
			SecretResolver: resolver,
		})
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: configure profile sink resolver: %v\n", err)
			return 1
		}
	}
	controller := daemon.New(databaseHandle, daemon.Options{
		Scheduler: schedulerRunner, Runner: acquisition, SinkResolver: sinkResolver,
		PreflightValidator: preflightValidator, PollInterval: *pollInterval,
	})
	recovery, err := controller.Recover(ctx)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: recover state: %v\n", err)
		return 1
	}
	workerStatus := make(map[string]workerHealthProjection, len(workerProcesses))
	for _, worker := range workerProcesses {
		health, err := workerSupervisor.Probe(ctx, worker.spec)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: probe %s worker: %v\n", worker.name, err)
			return 1
		}
		if health.Status != "healthy" {
			_, _ = fmt.Fprintf(stderr, "poold: %s worker is %s\n", worker.name, health.Status)
			return 1
		}
		projection, err := projectWorkerHealth(worker.name, health)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: %s worker readiness metadata is invalid\n", worker.name)
			return 1
		}
		workerStatus[worker.name] = projection
	}
	status := "ready"
	if *recoverOnly {
		status = "recovered"
	}
	statusDocument := map[string]any{
		"status": status,
		"recovery": map[string]any{
			"interruptedAttempts": recovery.Jobs.InterruptedAttempts,
			"releasedLeases":      recovery.Jobs.ReleasedLeases,
			"resetJobs":           recovery.Jobs.ResetJobs,
			"recoveredDeliveries": recovery.Deliveries,
		},
	}
	if len(workerStatus) > 0 {
		statusDocument["workers"] = workerStatus
	}
	var listener net.Listener
	var httpServer *http.Server
	if *listenAddress != "" {
		reference, err := secrets.ParseReference(*apiTokenRef)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: parse API token reference: %v\n", err)
			return 1
		}
		resolved, err := secrets.NewResolver(secrets.ResolverOptions{}).Resolve(ctx, reference)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: resolve API token reference: %v\n", err)
			return 1
		}
		token := bytes.TrimSpace(resolved)
		if len(token) == 0 {
			secrets.Wipe(resolved)
			_, _ = fmt.Fprintln(stderr, "poold: resolved API token is empty")
			return 1
		}
		listener, err = net.Listen("tcp", *listenAddress)
		if err != nil {
			secrets.Wipe(resolved)
			_, _ = fmt.Fprintf(stderr, "poold: listen for REST API: %v\n", err)
			return 1
		}
		apiServer := api.NewServer(api.ServerOptions{Database: databaseHandle, BearerToken: token})
		secrets.Wipe(resolved)
		httpServer = apiServer.HTTPServer(listener.Addr().String())
		statusDocument["api"] = listener.Addr().String()
	}
	if err := json.NewEncoder(stdout).Encode(statusDocument); err != nil {
		if listener != nil {
			_ = listener.Close()
		}
		_, _ = fmt.Fprintf(stderr, "poold: write status: %v\n", err)
		return 1
	}
	if *recoverOnly {
		return 0
	}
	if httpServer != nil {
		if err := serveControllerHTTP(ctx, controller, httpServer, listener); err != nil {
			_, _ = fmt.Fprintf(stderr, "poold: serve controller: %v\n", err)
			return 1
		}
		return 0
	}
	if err := controller.Serve(ctx); err != nil {
		_, _ = fmt.Fprintf(stderr, "poold: scheduler: %v\n", err)
		return 1
	}
	return 0
}

func controllerWorkerSpec(command, directory string, enableLive bool) workers.ProcessSpec {
	value := "0"
	if enableLive {
		value = "1"
	}
	return workers.ProcessSpec{
		Command: command, Directory: directory,
		Env: []string{liveWorkerEnvironment + "=" + value},
	}
}

func projectWorkerHealth(name string, health workers.HealthResult) (workerHealthProjection, error) {
	projection := workerHealthProjection{Status: health.Status}
	if name == "compatibility" {
		modes, ok := workerHealthModes(health.Details["enabledModes"])
		if !ok {
			return workerHealthProjection{}, fmt.Errorf("compatibility worker modes are invalid")
		}
		transports, ok := workerHealthTransports(health.Details["mailTransports"])
		if !ok {
			return workerHealthProjection{}, fmt.Errorf("compatibility worker transports are invalid")
		}
		reason, ok := health.Details["mailReadiness"].(string)
		if !ok || !compatibilityReadinessReason(reason) {
			return workerHealthProjection{}, fmt.Errorf("compatibility worker readiness reason is invalid")
		}
		liveReady := len(modes) == 2 && modes[0] == "fixture" && modes[1] == "live"
		fixtureOnly := len(modes) == 1 && modes[0] == "fixture"
		if (reason == "ready" && (!liveReady || len(transports) == 0)) ||
			(reason != "ready" && (!fixtureOnly || len(transports) != 0)) {
			return workerHealthProjection{}, fmt.Errorf("compatibility worker readiness details are inconsistent")
		}
		projection.EnabledModes = modes
		projection.EnabledTransports = transports
		projection.ReadinessReason = reason
		return projection, nil
	}
	if name != "github" {
		return projection, nil
	}
	modes, ok := workerHealthModes(health.Details["enabledModes"])
	if !ok {
		return workerHealthProjection{}, fmt.Errorf("GitHub worker modes are invalid")
	}
	reason, ok := health.Details["browserReadiness"].(string)
	if !ok || !githubReadinessReason(reason) {
		return workerHealthProjection{}, fmt.Errorf("GitHub worker readiness reason is invalid")
	}
	liveReady := len(modes) == 2 && modes[0] == "fixture" && modes[1] == "live"
	fixtureOnly := len(modes) == 1 && modes[0] == "fixture"
	if (reason == "ready" && !liveReady) || (reason != "ready" && !fixtureOnly) {
		return workerHealthProjection{}, fmt.Errorf("GitHub worker readiness details are inconsistent")
	}
	projection.EnabledModes = modes
	projection.ReadinessReason = reason
	return projection, nil
}

func workerHealthModes(value any) ([]string, bool) {
	var modes []string
	switch typed := value.(type) {
	case []string:
		modes = append([]string(nil), typed...)
	case []any:
		modes = make([]string, len(typed))
		for index, item := range typed {
			mode, ok := item.(string)
			if !ok {
				return nil, false
			}
			modes[index] = mode
		}
	default:
		return nil, false
	}
	if len(modes) == 1 && modes[0] == "fixture" {
		return modes, true
	}
	if len(modes) == 2 && modes[0] == "fixture" && modes[1] == "live" {
		return modes, true
	}
	return nil, false
}

func workerHealthTransports(value any) ([]string, bool) {
	var transports []string
	switch typed := value.(type) {
	case []string:
		transports = append([]string(nil), typed...)
	case []any:
		transports = make([]string, len(typed))
		for index, item := range typed {
			transport, ok := item.(string)
			if !ok {
				return nil, false
			}
			transports[index] = transport
		}
	default:
		return nil, false
	}
	positions := map[string]int{"mail-api": 0, "imap": 1, "pop3": 2}
	previous := -1
	for _, transport := range transports {
		position, ok := positions[transport]
		if !ok || position <= previous {
			return nil, false
		}
		previous = position
	}
	return transports, true
}

func githubReadinessReason(value string) bool {
	switch value {
	case "disabled", "ready", "playwright_unavailable", "playwright_version_mismatch",
		"chromium_unavailable", "chromium_not_executable":
		return true
	default:
		return false
	}
}

func compatibilityReadinessReason(value string) bool {
	switch value {
	case "disabled", "ready", "mail_transport_unavailable":
		return true
	default:
		return false
	}
}

func newControllerPreflight(databaseHandle *sql.DB) (daemon.PreflightValidator, error) {
	discoverer, err := mcp.NewDatabaseOptionDiscoverer(
		databaseHandle,
		mcp.DatabaseOptionDiscoveryOptions{
			SecretResolver: secrets.NewResolver(secrets.ResolverOptions{}),
		},
	)
	if err != nil {
		return nil, err
	}
	return preflight.NewOptionValidator(databaseHandle, discoverer)
}

func serveControllerHTTP(
	ctx context.Context,
	controller *daemon.Daemon,
	httpServer *http.Server,
	listener net.Listener,
) error {
	runtimeContext, cancelRuntime := context.WithCancel(ctx)
	defer cancelRuntime()
	controllerDone := make(chan error, 1)
	httpDone := make(chan error, 1)
	go func() { controllerDone <- controller.Serve(runtimeContext) }()
	go func() { httpDone <- httpServer.Serve(listener) }()

	var runtimeErr error
	controllerFinished := false
	httpFinished := false
	select {
	case <-ctx.Done():
	case err := <-controllerDone:
		controllerFinished = true
		if err != nil {
			runtimeErr = fmt.Errorf("scheduler: %w", err)
		} else if ctx.Err() == nil {
			runtimeErr = fmt.Errorf("scheduler stopped before shutdown")
		}
	case err := <-httpDone:
		httpFinished = true
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runtimeErr = fmt.Errorf("REST API: %w", err)
		} else if ctx.Err() == nil {
			runtimeErr = fmt.Errorf("REST API stopped before shutdown")
		}
	}
	cancelRuntime()
	shutdownContext, cancelShutdown := context.WithTimeout(context.Background(), httpShutdownTimeout)
	shutdownErr := httpServer.Shutdown(shutdownContext)
	cancelShutdown()
	if !controllerFinished {
		select {
		case err := <-controllerDone:
			if runtimeErr == nil && err != nil && !errors.Is(err, context.Canceled) {
				runtimeErr = fmt.Errorf("scheduler shutdown: %w", err)
			}
		case <-time.After(httpShutdownTimeout):
			if runtimeErr == nil {
				runtimeErr = fmt.Errorf("scheduler shutdown timed out")
			}
		}
	}
	if !httpFinished {
		select {
		case err := <-httpDone:
			if runtimeErr == nil && err != nil && !errors.Is(err, http.ErrServerClosed) {
				runtimeErr = fmt.Errorf("REST API shutdown: %w", err)
			}
		case <-time.After(httpShutdownTimeout):
			if runtimeErr == nil {
				runtimeErr = fmt.Errorf("REST API shutdown timed out")
			}
		}
	}
	if runtimeErr != nil {
		return runtimeErr
	}
	if shutdownErr != nil && !errors.Is(shutdownErr, context.Canceled) {
		return fmt.Errorf("REST API graceful shutdown: %w", shutdownErr)
	}
	return nil
}

func canonicalDirectory(value string) (string, error) {
	absolute, err := filepath.Abs(value)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(absolute)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("must be a non-symlink directory")
	}
	return filepath.EvalSymlinks(absolute)
}

func writeUsage(writer io.Writer) {
	_, _ = fmt.Fprintln(writer, "poold - Keypool Orchestrator controller")
	_, _ = fmt.Fprintln(writer, "")
	_, _ = fmt.Fprintln(writer, "Usage:")
	_, _ = fmt.Fprintln(writer, "  poold --database PATH [--listen ADDRESS --api-token-ref REF] [--recover-only]")
	_, _ = fmt.Fprintln(writer, "")
	_, _ = fmt.Fprintln(writer, "Options:")
	_, _ = fmt.Fprintln(writer, "  --database PATH  path to the SQLite controller database")
	_, _ = fmt.Fprintln(writer, "  --listen ADDRESS  optional REST API listen address")
	_, _ = fmt.Fprintln(writer, "  --api-token-ref REF  secret reference for REST API bearer authentication")
	_, _ = fmt.Fprintln(writer, "  --repository-root PATH  repository root for local worker processes")
	_, _ = fmt.Fprintln(writer, "  --run-root PATH  owner-only worker run directory")
	_, _ = fmt.Fprintln(writer, "  --fixture-root PATH  sanitized fixture directory")
	_, _ = fmt.Fprintln(writer, "  --github-worker PATH  GitHub worker executable")
	_, _ = fmt.Fprintln(writer, "  --compatibility-worker PATH  compatibility worker executable")
	_, _ = fmt.Fprintln(writer, "  --enable-live-workers  enable implemented live worker modes")
	_, _ = fmt.Fprintln(writer, "  --poll-interval DURATION  queued job polling interval")
	_, _ = fmt.Fprintln(writer, "  --recover-only   run startup recovery and exit")
}
