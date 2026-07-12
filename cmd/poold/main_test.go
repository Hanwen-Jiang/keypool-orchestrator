package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/cli"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestRunHelpAndRecoverOnly(t *testing.T) {
	t.Run("help", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if exitCode := run([]string{"--help"}, &stdout, &stderr); exitCode != 0 {
			t.Fatalf("help exit=%d stderr=%s", exitCode, stderr.String())
		}
		if !strings.Contains(stdout.String(), "poold") || !strings.Contains(stdout.String(), "--database") {
			t.Fatalf("help output=%q", stdout.String())
		}
	})

	t.Run("recover only", func(t *testing.T) {
		databasePath := filepath.Join(t.TempDir(), "data", "pool.db")
		var stdout, stderr bytes.Buffer
		if exitCode := run([]string{"--database", databasePath, "--recover-only"}, &stdout, &stderr); exitCode != 0 {
			t.Fatalf("recover exit=%d stderr=%s", exitCode, stderr.String())
		}
		var output map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &output); err != nil {
			t.Fatalf("decode recovery output: %v output=%q", err, stdout.String())
		}
		if output["status"] != "recovered" {
			t.Fatalf("recovery output=%#v", output)
		}
		info, err := os.Stat(databasePath)
		if err != nil {
			t.Fatalf("stat recovered database: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("database permissions=%04o want 0600", info.Mode().Perm())
		}
	})
}

func TestRunRequiresDatabasePath(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if exitCode := run([]string{"--recover-only"}, &stdout, &stderr); exitCode != 2 {
		t.Fatalf("missing database exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "database") {
		t.Fatalf("missing database error=%q", stderr.String())
	}
}

func TestLiveWorkerProcessEnvironmentIsAlwaysExplicit(t *testing.T) {
	t.Setenv("KEYPOOL_ENABLE_LIVE_WORKERS", "1")
	t.Setenv("KEYPOOL_ENABLE_LIVE_TESTS", "1")

	fixture := controllerWorkerSpec("/fixture/worker", "/fixture/repository", false)
	live := controllerWorkerSpec("/fixture/worker", "/fixture/repository", true)
	if !reflect.DeepEqual(fixture.Env, []string{"KEYPOOL_ENABLE_LIVE_WORKERS=0"}) {
		t.Fatalf("default worker environment=%v", fixture.Env)
	}
	if !reflect.DeepEqual(live.Env, []string{"KEYPOOL_ENABLE_LIVE_WORKERS=1"}) {
		t.Fatalf("enabled worker environment=%v", live.Env)
	}
	var stdout, stderr bytes.Buffer
	if exitCode := run([]string{
		"--database", filepath.Join(t.TempDir(), "pool.db"), "--enable-live-workers",
	}, &stdout, &stderr); exitCode != 2 || !strings.Contains(stderr.String(), "requires configured worker processes") {
		t.Fatalf("unconfigured live-worker gate exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
	}
}

func TestLiveWorkerHealthProjectionIsClosedAndSanitized(t *testing.T) {
	health := workers.HealthResult{
		Status: "healthy",
		Details: map[string]any{
			"enabledModes":     []any{"fixture", "live"},
			"browserReadiness": "ready",
			"chromiumPath":     "/private/fixture/chromium",
			"arbitrary":        "MUST_NOT_APPEAR",
		},
	}
	projection, err := projectWorkerHealth("github", health)
	if err != nil {
		t.Fatalf("project sanitized worker health: %v", err)
	}
	encoded, err := json.Marshal(projection)
	if err != nil {
		t.Fatalf("encode worker health projection: %v", err)
	}
	if string(encoded) != `{"status":"healthy","enabledModes":["fixture","live"],"readinessReason":"ready"}` {
		t.Fatalf("worker health projection=%s", encoded)
	}
	for _, details := range []map[string]any{
		{"enabledModes": []any{"fixture", "live"}, "browserReadiness": "disabled"},
		{"enabledModes": []any{"fixture", "unknown"}, "browserReadiness": "ready"},
		{"enabledModes": []any{"fixture"}, "browserReadiness": "private_path_value"},
	} {
		if _, err := projectWorkerHealth("github", workers.HealthResult{Status: "healthy", Details: details}); err == nil {
			t.Fatalf("invalid worker health details were accepted: %#v", details)
		}
	}
}

func TestCompatibilityWorkerHealthProjectionIsClosedAndSanitized(t *testing.T) {
	health := workers.HealthResult{
		Status: "healthy",
		Details: map[string]any{
			"enabledModes":   []any{"fixture", "live"},
			"mailTransports": []any{"mail-api", "imap", "pop3"},
			"mailReadiness":  "ready",
			"privatePath":    "/private/fixture/mail-client",
			"arbitrary":      "MUST_NOT_APPEAR",
		},
	}
	projection, err := projectWorkerHealth("compatibility", health)
	if err != nil {
		t.Fatalf("project sanitized compatibility health: %v", err)
	}
	encoded, err := json.Marshal(projection)
	if err != nil {
		t.Fatalf("encode compatibility health projection: %v", err)
	}
	if string(encoded) != `{"status":"healthy","enabledModes":["fixture","live"],"enabledTransports":["mail-api","imap","pop3"],"readinessReason":"ready"}` {
		t.Fatalf("compatibility health projection=%s", encoded)
	}

	fixtureOnly, err := projectWorkerHealth("compatibility", workers.HealthResult{
		Status: "healthy",
		Details: map[string]any{
			"enabledModes": []string{"fixture"}, "mailTransports": []string{},
			"mailReadiness": "disabled",
		},
	})
	if err != nil {
		t.Fatalf("project fixture-only compatibility health: %v", err)
	}
	fixtureJSON, err := json.Marshal(fixtureOnly)
	if err != nil {
		t.Fatalf("encode fixture-only compatibility health: %v", err)
	}
	if string(fixtureJSON) != `{"status":"healthy","enabledModes":["fixture"],"readinessReason":"disabled"}` {
		t.Fatalf("fixture-only compatibility health projection=%s", fixtureJSON)
	}

	invalidDetails := []map[string]any{
		{"enabledModes": []any{"fixture", "live"}, "mailTransports": []any{}, "mailReadiness": "ready"},
		{"enabledModes": []any{"fixture"}, "mailTransports": []any{"imap"}, "mailReadiness": "ready"},
		{"enabledModes": []any{"fixture", "live"}, "mailTransports": []any{"imap"}, "mailReadiness": "disabled"},
		{"enabledModes": []any{"fixture"}, "mailTransports": []any{"imap"}, "mailReadiness": "disabled"},
		{"enabledModes": []any{"fixture"}, "mailTransports": []any{}, "mailReadiness": "private_path_value"},
		{"enabledModes": []any{"fixture", "unknown"}, "mailTransports": []any{"imap"}, "mailReadiness": "ready"},
		{"enabledModes": []any{"fixture", "live"}, "mailTransports": []any{"smtp"}, "mailReadiness": "ready"},
		{"enabledModes": []any{"fixture", "live"}, "mailTransports": []any{"pop3", "imap"}, "mailReadiness": "ready"},
		{"enabledModes": []any{"fixture", "live"}, "mailTransports": []any{"imap", "imap"}, "mailReadiness": "ready"},
		{"enabledModes": []any{"fixture"}, "mailReadiness": "disabled"},
	}
	for _, details := range invalidDetails {
		if _, err := projectWorkerHealth(
			"compatibility", workers.HealthResult{Status: "healthy", Details: details},
		); err == nil {
			t.Fatalf("invalid compatibility health details were accepted: %#v", details)
		}
	}
}

func TestRunLiveWorkerFlagControlsRealHealthProbe(t *testing.T) {
	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("make live-worker repository root absolute: %v", err)
	}
	repositoryRoot, err = filepath.EvalSymlinks(repositoryRoot)
	if err != nil {
		t.Fatalf("resolve live-worker repository root: %v", err)
	}
	t.Setenv("KEYPOOL_APP_ROOT", repositoryRoot)
	t.Setenv("KEYPOOL_ENABLE_LIVE_WORKERS", "0")
	t.Setenv("KEYPOOL_ENABLE_LIVE_TESTS", "1")
	root := t.TempDir()
	var stdout, stderr bytes.Buffer
	exitCode := run([]string{
		"--database", filepath.Join(root, "pool.db"),
		"--recover-only",
		"--repository-root", repositoryRoot,
		"--run-root", filepath.Join(root, "runs"),
		"--fixture-root", filepath.Join(repositoryRoot, "testdata", "fixtures"),
		"--github-worker", filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-github.sh"),
		"--compatibility-worker", filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-compatibility.sh"),
		"--enable-live-workers",
	}, &stdout, &stderr)
	if exitCode != 0 {
		t.Fatalf("live-worker health probe exit=%d stderr=%s", exitCode, stderr.String())
	}
	var status struct {
		Workers map[string]workerHealthProjection `json:"workers"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &status); err != nil {
		t.Fatalf("decode live-worker health status: %v output=%s", err, stdout.String())
	}
	github := status.Workers["github"]
	if github.Status != "healthy" || github.ReadinessReason == "" || github.ReadinessReason == "disabled" {
		t.Fatalf("explicit live-worker health=%#v", github)
	}
	if github.ReadinessReason == "ready" {
		if !reflect.DeepEqual(github.EnabledModes, []string{"fixture", "live"}) {
			t.Fatalf("ready live-worker modes=%v", github.EnabledModes)
		}
	} else if !reflect.DeepEqual(github.EnabledModes, []string{"fixture"}) {
		t.Fatalf("unready live-worker modes=%v reason=%s", github.EnabledModes, github.ReadinessReason)
	}
	compatibility := status.Workers["compatibility"]
	if compatibility.Status != "healthy" || compatibility.ReadinessReason != "ready" ||
		!reflect.DeepEqual(compatibility.EnabledModes, []string{"fixture", "live"}) ||
		!reflect.DeepEqual(compatibility.EnabledTransports, []string{"mail-api", "imap", "pop3"}) {
		t.Fatalf("explicit compatibility live-worker health=%#v", compatibility)
	}
}

func TestControllerPreflightDetectsLiveSub2APIGroupDrift(t *testing.T) {
	const adminValue = "FIXTURE_POOLD_PREFLIGHT_ADMIN_VALUE"
	t.Setenv("FIXTURE_POOLD_PREFLIGHT_ADMIN", adminValue)
	requests := 0
	panel := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		if request.URL.Path != "/api/v1/admin/groups" || request.URL.Query().Get("page_size") != "50" {
			t.Errorf("poold preflight request=%s", request.URL.String())
		}
		if request.Header.Get("x-api-key") != adminValue {
			t.Errorf("poold preflight credential=%q", request.Header.Get("x-api-key"))
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"data":{"items":[{"id":"group-new","name":"New Group"}]}}`))
	}))
	defer panel.Close()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "poold-preflight.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open poold preflight database: %v", err)
	}
	defer databaseHandle.Close()
	manifest, err := catalogdata.Connector("sink-sub2api")
	if err != nil {
		t.Fatalf("load poold preflight manifest: %v", err)
	}
	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode poold preflight manifest: %v", err)
	}
	now := time.Date(2026, 7, 12, 12, 30, 0, 0, time.UTC)
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES ('sink-sub2api', 'sink', '1.0.0', ?, ?, ?)`,
		string(manifestJSON), now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("install poold preflight sink: %v", err)
	}
	profileValues := map[string]any{
		"protocol": "mail-register",
		"sinks": map[string]any{
			"selected": []any{"sink-sub2api"},
			"sink-sub2api": map[string]any{
				"admin_key_ref":     "env://FIXTURE_POOLD_PREFLIGHT_ADMIN",
				"base_url":          panel.URL,
				"destination_group": "group-old",
				"name_template":     "poold-{site}",
				"upload_mode":       "openai",
			},
		},
	}
	revision, err := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{Now: func() time.Time { return now }},
	).CreateRevision(context.Background(), "poold-preflight", "v1", profileValues)
	if err != nil {
		t.Fatalf("create poold preflight profile: %v", err)
	}
	job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: func() time.Time { return now }}).CreateJob(
		context.Background(), jobs.CreateJobInput{
			IdempotencyKey: strings.Repeat("4", 64), Protocol: "mail-register",
			JobType: "site.register", ProfileRevisionID: revision.ID,
			ResolvedConfig: map[string]any{"config": profileValues},
		},
	)
	if err != nil {
		t.Fatalf("create poold preflight job: %v", err)
	}
	validator, err := newControllerPreflight(databaseHandle)
	if err != nil {
		t.Fatalf("configure poold preflight: %v", err)
	}

	checkpoint, err := validator.Check(context.Background(), job)
	if err != nil {
		t.Fatalf("run poold preflight: %v", err)
	}
	if requests != 1 || checkpoint == nil ||
		checkpoint.NodeID != "sinks.sink-sub2api.destination_group" {
		t.Fatalf("poold preflight requests=%d checkpoint=%#v", requests, checkpoint)
	}
}

func TestControllerPreflightPausesExactStaleSiteOptionBeforeWorkerMutation(t *testing.T) {
	for _, testCase := range []struct {
		name           string
		selectedGroups []any
		models         []any
		remoteGroup    string
		remoteModel    string
		wantNode       string
		wantSource     string
	}{
		{
			name: "group removed", selectedGroups: []any{"group-old"}, models: []any{"model-current"},
			remoteGroup: "group-new", remoteModel: "model-current",
			wantNode: "sites.fixture-site.selected_groups", wantSource: "sites.fixture-site.groups",
		},
		{
			name: "model removed", selectedGroups: []any{"group-current"}, models: []any{"model-old"},
			remoteGroup: "group-current", remoteModel: "model-new",
			wantNode: "sites.fixture-site.models", wantSource: "sites.fixture-site.models",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			const (
				sessionValue = "session=FIXTURE_POOLD_SITE_SESSION_VALUE"
				apiKeyValue  = "FIXTURE_POOLD_SITE_API_KEY_VALUE"
			)
			t.Setenv("FIXTURE_POOLD_SITE_SESSION", sessionValue)
			t.Setenv("FIXTURE_POOLD_SITE_API_KEY", apiKeyValue)
			var requests []string
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requests = append(requests, request.URL.RequestURI())
				writer.Header().Set("content-type", "application/json")
				switch request.URL.RequestURI() {
				case "/api/user/self/groups":
					if request.Header.Get("Cookie") != sessionValue || request.Header.Get("new-api-user") != "42" {
						t.Errorf("poold site group headers=%#v", request.Header)
					}
					_, _ = writer.Write([]byte(`{"success":true,"data":{` +
						quotedJSON(testCase.remoteGroup) + `:{"desc":"Live Group"}}}`))
				case "/v1/models":
					if request.Header.Get("Authorization") != "Bearer "+apiKeyValue {
						t.Errorf("poold site model headers=%#v", request.Header)
					}
					_, _ = writer.Write([]byte(`{"data":[{"id":` +
						quotedJSON(testCase.remoteModel) + `,"name":"Live Model"}]}`))
				default:
					t.Errorf("unexpected poold site option request %s", request.URL.RequestURI())
					writer.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			databaseHandle, err := database.Open(
				context.Background(), filepath.Join(t.TempDir(), "poold-site-preflight.db"), database.Options{},
			)
			if err != nil {
				t.Fatalf("open poold site preflight database: %v", err)
			}
			defer databaseHandle.Close()
			manifest, err := catalogdata.Site("fixture-site")
			if err != nil {
				t.Fatalf("load poold site preflight manifest: %v", err)
			}
			manifest["origins"].(map[string]any)["site"] = server.URL
			manifest["origins"].(map[string]any)["api"] = server.URL
			manifestJSON, err := json.Marshal(manifest)
			if err != nil {
				t.Fatalf("encode poold site preflight manifest: %v", err)
			}
			now := time.Date(2026, 7, 12, 13, 0, 0, 0, time.UTC)
			if _, err := databaseHandle.ExecContext(context.Background(), `
				INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
				VALUES ('fixture-site', '1.2.0', ?, ?, ?)`,
				string(manifestJSON), now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
			); err != nil {
				t.Fatalf("install poold site preflight manifest: %v", err)
			}
			profileValues := map[string]any{
				"protocol": "mail-register",
				"sites": map[string]any{
					"selected": []any{"fixture-site"},
					"fixture-site": map[string]any{
						"discovery": map[string]any{
							"session_ref": "env://FIXTURE_POOLD_SITE_SESSION",
							"user_id":     "42",
							"api_key_ref": "env://FIXTURE_POOLD_SITE_API_KEY",
						},
						"selected_groups": testCase.selectedGroups,
						"models":          testCase.models,
					},
				},
			}
			revision, err := profiles.NewService(
				profiles.NewRepository(databaseHandle), profiles.ServiceOptions{Now: func() time.Time { return now }},
			).CreateRevision(context.Background(), "poold-site-preflight", "v1", profileValues)
			if err != nil {
				t.Fatalf("create poold site preflight profile: %v", err)
			}
			jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: func() time.Time { return now }})
			job, err := jobService.CreateJob(context.Background(), jobs.CreateJobInput{
				IdempotencyKey: strings.Repeat("7", 64), Protocol: "mail-register",
				JobType: "site.register", ProfileRevisionID: revision.ID,
				ResolvedConfig: map[string]any{
					"targetId": "fixture-site", "config": profileValues,
					"trigger": map[string]any{"source": "manual-cli"},
				},
			})
			if err != nil {
				t.Fatalf("create poold site preflight job: %v", err)
			}
			validator, err := newControllerPreflight(databaseHandle)
			if err != nil {
				t.Fatalf("configure poold site preflight: %v", err)
			}
			runner := &countingPreflightRunner{}
			controller := daemon.New(databaseHandle, daemon.Options{
				Runner: runner, PreflightValidator: validator, Now: func() time.Time { return now },
			})

			if err := controller.RunJob(context.Background(), job.ID); err != nil {
				t.Fatalf("run poold site stale preflight: %v", err)
			}
			if !reflect.DeepEqual(requests, []string{"/api/user/self/groups", "/v1/models"}) {
				t.Fatalf("poold site preflight requests=%#v", requests)
			}
			if runner.calls != 0 {
				t.Fatalf("poold site stale preflight worker mutations=%d", runner.calls)
			}
			paused, err := jobService.GetJob(context.Background(), job.ID)
			if err != nil {
				t.Fatalf("load poold site paused job: %v", err)
			}
			if paused.State != workflow.StatePaused {
				t.Fatalf("poold site preflight state=%s", paused.State)
			}
			checkpoint, err := wizard.DecodeCheckpoint(paused.CheckpointJSON)
			if err != nil {
				t.Fatalf("decode poold site checkpoint: %v", err)
			}
			if checkpoint.NodeID != testCase.wantNode ||
				checkpoint.Question.OptionSource != testCase.wantSource {
				t.Fatalf("poold site checkpoint=%#v", checkpoint)
			}
		})
	}
}

type countingPreflightRunner struct {
	calls int
}

func (runner *countingPreflightRunner) Run(
	context.Context,
	jobs.Job,
	jobs.Attempt,
) (daemon.AcquisitionResult, error) {
	runner.calls++
	return daemon.AcquisitionResult{}, nil
}

func quotedJSON(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func TestRunStartsPersistentSchedulerAndStopsWithContext(t *testing.T) {
	databasePath := filepath.Join(t.TempDir(), "poold-scheduler.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open poold scheduler database: %v", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-poold-scheduler', 'poold-scheduler', 'v1', '{}', ?, ?)`,
		strings.Repeat("a", 64),
		now,
	); err != nil {
		t.Fatalf("insert poold scheduler profile: %v", err)
	}
	runner := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{})
	if _, err := runner.Install(context.Background(), scheduler.ScheduleDefinition{
		ID:                "schedule-poold-fixture",
		ProfileRevisionID: "profile-poold-scheduler",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            scheduler.PolicyRandomWindow,
		Config: scheduler.RandomWindowConfig{
			MinimumDelay: time.Minute,
			MaximumDelay: time.Minute,
			Concurrency:  1,
		},
	}); err != nil {
		t.Fatalf("install poold scheduler fixture: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runContext(ctx, []string{"--database", databasePath}, &stdout, &stderr)
	}()
	deadline := time.Now().Add(time.Second)
	for {
		var count int
		if err := databaseHandle.QueryRow(
			"SELECT COUNT(*) FROM schedule_events WHERE schedule_id = 'schedule-poold-fixture'",
		).Scan(&count); err != nil {
			t.Fatalf("query poold schedule events: %v", err)
		}
		if count > 0 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("poold did not run scheduler: stdout=%s stderr=%s", stdout.String(), stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case exitCode := <-done:
		if exitCode != 0 {
			t.Fatalf("cancel poold exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
		}
	case <-time.After(time.Second):
		t.Fatal("poold ignored scheduler context cancellation")
	}
}

func TestRunProvidesPersistentInventoryToPoolDemandScheduler(t *testing.T) {
	databasePath := filepath.Join(t.TempDir(), "poold-inventory.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open poold inventory database: %v", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-poold-inventory', 'poold-inventory', 'v1', '{}', ?, ?)`,
		strings.Repeat("b", 64),
		now,
	); err != nil {
		t.Fatalf("insert poold inventory profile: %v", err)
	}
	runner := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{})
	if _, err := runner.Install(context.Background(), scheduler.ScheduleDefinition{
		ID:                "schedule-poold-inventory",
		ProfileRevisionID: "profile-poold-inventory",
		TargetID:          "site-inventory-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            scheduler.PolicyPoolDemand,
		Config: scheduler.PoolDemandConfig{
			InventoryTargetID: "sink-inventory-fixture",
			MinimumUsable:     1,
			Target:            1,
			Lookahead:         0,
			BurstCap:          1,
			SnapshotWindow:    2,
			Concurrency:       1,
			StockPolicy:       scheduler.StockPolicyManual,
		},
	}); err != nil {
		t.Fatalf("install poold inventory schedule: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runContext(ctx, []string{"--database", databasePath}, &stdout, &stderr)
	}()
	deadline := time.Now().Add(time.Second)
	for {
		var count int
		if err := databaseHandle.QueryRow(
			"SELECT COUNT(*) FROM schedule_events WHERE schedule_id = 'schedule-poold-inventory'",
		).Scan(&count); err != nil {
			t.Fatalf("query poold inventory events: %v", err)
		}
		if count > 0 {
			break
		}
		select {
		case exitCode := <-done:
			t.Fatalf("poold inventory exited early code=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
		default:
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("poold did not persist inventory decision: stdout=%s stderr=%s", stdout.String(), stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case exitCode := <-done:
		if exitCode != 0 {
			t.Fatalf("cancel poold inventory exit=%d stdout=%s stderr=%s", exitCode, stdout.String(), stderr.String())
		}
	case <-time.After(time.Second):
		t.Fatal("poold inventory scheduler ignored context cancellation")
	}
}

func TestRunServesReadinessAndGracefullyStopsHTTP(t *testing.T) {
	root := t.TempDir()
	secretPath := filepath.Join(root, "api-credential")
	if err := os.WriteFile(secretPath, []byte("fixture-api-value\n"), 0o600); err != nil {
		t.Fatalf("write API credential fixture: %v", err)
	}
	databasePath := filepath.Join(root, "pool.db")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stdoutReader, stdoutWriter := io.Pipe()
	t.Cleanup(func() {
		_ = stdoutReader.Close()
		_ = stdoutWriter.Close()
	})
	var stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runContext(ctx, []string{
			"--database", databasePath,
			"--listen", "127.0.0.1:0",
			"--api-token-ref", "file://" + filepath.ToSlash(secretPath),
		}, stdoutWriter, &stderr)
	}()
	statusLine := make(chan []byte, 1)
	statusError := make(chan error, 1)
	go func() {
		line, err := bufio.NewReader(stdoutReader).ReadBytes('\n')
		if err != nil {
			statusError <- err
			return
		}
		statusLine <- line
	}()
	var encoded []byte
	select {
	case encoded = <-statusLine:
	case err := <-statusError:
		t.Fatalf("read poold HTTP status: %v stderr=%s", err, stderr.String())
	case code := <-done:
		t.Fatalf("poold HTTP exited before readiness code=%d stderr=%s", code, stderr.String())
	case <-time.After(2 * time.Second):
		t.Fatalf("poold HTTP did not report readiness stderr=%s", stderr.String())
	}
	var status struct {
		Status string `json:"status"`
		API    string `json:"api"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(encoded), &status); err != nil {
		t.Fatalf("decode poold HTTP status: %v output=%s", err, encoded)
	}
	if status.Status != "ready" || status.API == "" {
		t.Fatalf("poold HTTP status=%#v", status)
	}
	response, err := http.Get("http://" + status.API + "/readyz")
	if err != nil {
		t.Fatalf("request poold readiness: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("poold readiness status=%d", response.StatusCode)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("poold graceful shutdown exit=%d stderr=%s", code, stderr.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("poold HTTP ignored cancellation stderr=%s", stderr.String())
	}
	if _, err := http.Get("http://" + status.API + "/readyz"); err == nil {
		t.Fatal("poold HTTP listener remained open after graceful shutdown")
	}
}

func TestRunSupervisesConfiguredCompatibilityWorkerAndLocalSink(t *testing.T) {
	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("make poold worker repository root absolute: %v", err)
	}
	repositoryRoot, err = filepath.EvalSymlinks(repositoryRoot)
	if err != nil {
		t.Fatalf("resolve poold worker repository root: %v", err)
	}
	t.Setenv("KEYPOOL_APP_ROOT", repositoryRoot)
	t.Setenv("KEYPOOL_ENABLE_LIVE_WORKERS", "1")
	t.Setenv("KEYPOOL_ENABLE_LIVE_TESTS", "1")
	t.Setenv("KEYPOOL_POOL_DAEMON_MAIL_ADDRESS", "fixture.user@recipient.invalid")
	t.Setenv("KEYPOOL_POOL_DAEMON_ACCOUNT_VALUE", "fixture-account-value")
	root := t.TempDir()
	databasePath := filepath.Join(root, "pool.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open poold worker database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := time.Now().UTC()
	localSinkManifest, err := catalogdata.Connector("sink-local")
	if err != nil {
		t.Fatalf("load poold local sink manifest: %v", err)
	}
	localSinkManifestJSON, err := json.Marshal(localSinkManifest)
	if err != nil {
		t.Fatalf("encode poold local sink manifest: %v", err)
	}
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('fixture-new-api', '1.0.0', '{}', ?, ?)`,
		now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("seed poold worker site: %v", err)
	}
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES ('sink-local', 'sink', '1.0.0', ?, ?, ?)`,
		string(localSinkManifestJSON), now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("seed poold worker sink: %v", err)
	}
	localSinkDirectory := filepath.Join(root, "local-sink")
	profileService := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{Now: func() time.Time { return now }},
	)
	revision, err := profileService.CreateRevision(context.Background(), "poold-mail", "v1", map[string]any{
		"protocol": "mail-register",
		"sinks": map[string]any{
			"selected":   []any{"sink-local"},
			"sink-local": map[string]any{"directory": localSinkDirectory},
		},
		"mailRegister": map[string]any{
			"mailboxResourceId": "mailbox-poold-fixture",
			"sourceIdentityRef": "identity-poold-fixture",
			"addressSecretRef":  "env://KEYPOOL_POOL_DAEMON_MAIL_ADDRESS",
			"accountSecretRef":  "env://KEYPOOL_POOL_DAEMON_ACCOUNT_VALUE",
			"mailFixtureRef":    "mail/otp-messages.json",
			"siteFixtureRef":    "sites/new-api.json",
			"selectedGroupId":   "gpt-pro",
			"keyOptions":        map[string]any{"name": "fixture-key"},
			"apiBaseURL":        "https://api.fixture-new-api.invalid/v1",
			"platform":          "openai",
			"siteVersion":       "1.0.0",
			"connectorVersions": map[string]any{"compatibility-python": "0.3.0"},
			"sinkId":            "sink-local",
			"sinkMapping":       map[string]any{"mode": "openai", "groups": []any{"gpt-pro"}},
		},
	})
	if err != nil {
		t.Fatalf("create poold worker profile: %v", err)
	}
	triggered, err := scheduler.NewTriggerService(
		databaseHandle, scheduler.TriggerServiceOptions{Now: func() time.Time { return now }},
	).Trigger(context.Background(), scheduler.TriggerRequest{
		ProfileRevisionID: revision.ID, TargetID: "fixture-new-api",
		Protocol: "mail-register", JobType: "site.register",
		TriggerKey: "poold-worker-fixture", Source: "manual-cli",
	})
	if err != nil {
		t.Fatalf("queue poold worker fixture: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runContext(ctx, []string{
			"--database", databasePath,
			"--repository-root", repositoryRoot,
			"--run-root", filepath.Join(root, "runs"),
			"--fixture-root", filepath.Join(repositoryRoot, "testdata", "fixtures"),
			"--github-worker", filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-github.sh"),
			"--compatibility-worker", filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-compatibility.sh"),
			"--poll-interval", "10ms",
		}, &stdout, &stderr)
	}()
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{})
	deadline := time.Now().Add(5 * time.Second)
	for {
		job, err := jobService.GetJob(context.Background(), triggered.JobID)
		if err != nil {
			cancel()
			<-done
			t.Fatalf("load poold worker job: %v", err)
		}
		if job.State == workflow.StateSucceeded {
			break
		}
		select {
		case code := <-done:
			t.Fatalf("poold worker exited early code=%d state=%s stderr=%s", code, job.State, stderr.String())
		default:
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("poold worker job timed out state=%s stderr=%s", job.State, stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("poold worker shutdown code=%d stderr=%s", code, stderr.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("poold worker supervision ignored cancellation")
	}
	records, err := filepath.Glob(filepath.Join(localSinkDirectory, "records", "*.json"))
	if err != nil || len(records) != 1 {
		t.Fatalf("poold local sink records=%v error=%v", records, err)
	}
	info, err := os.Stat(records[0])
	if err != nil {
		t.Fatalf("stat poold local record: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("poold local record mode=%04o", info.Mode().Perm())
	}
	var status struct {
		Workers map[string]workerHealthProjection `json:"workers"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &status); err != nil {
		t.Fatalf("decode poold worker status: %v output=%s", err, stdout.String())
	}
	github := status.Workers["github"]
	compatibility := status.Workers["compatibility"]
	if github.Status != "healthy" || !reflect.DeepEqual(github.EnabledModes, []string{"fixture"}) ||
		github.ReadinessReason != "disabled" || compatibility.Status != "healthy" ||
		!reflect.DeepEqual(compatibility.EnabledModes, []string{"fixture"}) ||
		len(compatibility.EnabledTransports) != 0 || compatibility.ReadinessReason != "disabled" {
		t.Fatalf("poold worker readiness=%#v", status.Workers)
	}
}

func TestRunProcessesFixtureBootstrapProfilesThroughOneOutbox(t *testing.T) {
	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("make fixture bootstrap repository root absolute: %v", err)
	}
	repositoryRoot, err = filepath.EvalSymlinks(repositoryRoot)
	if err != nil {
		t.Fatalf("resolve fixture bootstrap repository root: %v", err)
	}
	t.Setenv("KEYPOOL_APP_ROOT", repositoryRoot)
	root := t.TempDir()
	dataDirectory := filepath.Join(root, "data")
	executePoolctl(t, dataDirectory, "init", "--non-interactive", "--fixture")
	jobIDs := make([]string, 0, 3)
	profilesByJob := make(map[string]string, 3)
	for _, profileName := range []string{"fixture-github-production", "fixture-github", "fixture-mail"} {
		output := executePoolctl(t, dataDirectory, "run", "--profile", profileName)
		var result struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(output, &result); err != nil || result.ID == "" {
			t.Fatalf("decode fixture run %s: id=%q error=%v output=%s", profileName, result.ID, err, output)
		}
		jobIDs = append(jobIDs, result.ID)
		profilesByJob[result.ID] = profileName
	}
	databasePath := filepath.Join(dataDirectory, "keypool.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open fixture bootstrap database: %v", err)
	}
	defer databaseHandle.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runContext(ctx, []string{
			"--database", databasePath,
			"--repository-root", repositoryRoot,
			"--run-root", filepath.Join(root, "runs"),
			"--fixture-root", filepath.Join(repositoryRoot, "testdata", "fixtures"),
			"--github-worker", filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-github.sh"),
			"--compatibility-worker", filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-compatibility.sh"),
			"--poll-interval", "10ms",
		}, &stdout, &stderr)
	}()
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{})
	deadline := time.Now().Add(10 * time.Second)
	states := make(map[string]workflow.State)
	for {
		allSucceeded := true
		for _, jobID := range jobIDs {
			job, err := jobService.GetJob(context.Background(), jobID)
			if err != nil {
				cancel()
				<-done
				t.Fatalf("load fixture bootstrap job: %v", err)
			}
			if job.State != workflow.StateSucceeded {
				allSucceeded = false
			}
			states[jobID] = job.State
		}
		if allSucceeded {
			break
		}
		select {
		case code := <-done:
			t.Fatalf("fixture bootstrap poold exited early code=%d stderr=%s", code, stderr.String())
		default:
		}
		if time.Now().After(deadline) {
			attempts := make(map[string]string, len(jobIDs))
			for _, jobID := range jobIDs {
				attempt, attemptErr := jobService.LatestAttempt(context.Background(), jobID)
				if attemptErr != nil {
					attempts[profilesByJob[jobID]] = attemptErr.Error()
					continue
				}
				attempts[profilesByJob[jobID]] = fmt.Sprintf(
					"state=%s category=%s error=%s",
					attempt.State, attempt.ErrorCategory, attempt.ErrorJSON,
				)
			}
			cancel()
			<-done
			t.Fatalf(
				"fixture bootstrap jobs timed out states=%v attempts=%v stderr=%s",
				states, attempts, stderr.String(),
			)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("fixture bootstrap shutdown code=%d stderr=%s", code, stderr.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("fixture bootstrap poold ignored cancellation")
	}
	for table, want := range map[string]int{"credentials": 2, "sink_deliveries": 2} {
		var count int
		if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
			t.Fatalf("count fixture bootstrap %s: %v", table, err)
		}
		if count != want {
			t.Fatalf("fixture bootstrap %s count=%d want %d", table, count, want)
		}
	}
	records, err := filepath.Glob(filepath.Join(dataDirectory, "local-sink", "records", "*.json"))
	if err != nil || len(records) != 2 {
		t.Fatalf("fixture bootstrap local records=%v error=%v", records, err)
	}
}

func executePoolctl(t *testing.T, dataDirectory string, arguments ...string) []byte {
	t.Helper()
	var stdout, stderr bytes.Buffer
	command := cli.NewRoot(cli.Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
		Random:        bytes.NewReader(bytes.Repeat([]byte{0x51}, 128)),
	})
	command.SetArgs(arguments)
	if err := command.Execute(); err != nil {
		t.Fatalf("execute poolctl %v: %v stderr=%s", arguments, err, stderr.String())
	}
	return bytes.TrimSpace(stdout.Bytes())
}
