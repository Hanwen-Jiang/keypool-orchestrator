package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var apiTestTime = time.Date(2026, 7, 11, 19, 0, 0, 0, time.UTC)

func TestServerHealthAuthIdempotencyAndSanitizedStatus(t *testing.T) {
	server, databaseHandle, authValue, revisionID := openAPITestServer(t)

	for _, path := range []string{"/healthz", "/readyz"} {
		response := performAPIRequest(t, server, http.MethodGet, path, nil, "", "")
		if response.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", path, response.Code, response.Body.String())
		}
		if response.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("%s enabled permissive CORS", path)
		}
	}

	body := map[string]any{
		"profileRevisionId": revisionID,
		"protocol":          "mail-register",
		"jobType":           "acquire",
		"targetId":          "site-fixture",
		"config": map[string]any{
			"adminKeyRef": "env://EXAMPLE_PANEL_ADMIN_KEY",
		},
	}
	invalidAuthorization := "Bearer " + strings.Repeat("x", 24)
	for name, test := range map[string]struct {
		authorization  string
		idempotencyKey string
		wantStatus     int
	}{
		"missing auth": {authorization: "", idempotencyKey: "trigger-fixture", wantStatus: http.StatusUnauthorized},
		"invalid auth": {authorization: invalidAuthorization, idempotencyKey: "trigger-fixture", wantStatus: http.StatusUnauthorized},
		"missing key":  {authorization: "Bearer " + authValue, idempotencyKey: "", wantStatus: http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			response := performAPIRequest(t, server, http.MethodPost, "/v1/runs", body, test.authorization, test.idempotencyKey)
			if response.Code != test.wantStatus {
				t.Fatalf("status=%d want %d body=%s", response.Code, test.wantStatus, response.Body.String())
			}
		})
	}

	first := performAPIRequest(t, server, http.MethodPost, "/v1/runs", body, "Bearer "+authValue, "trigger-fixture")
	if first.Code != http.StatusAccepted {
		t.Fatalf("first trigger status=%d body=%s", first.Code, first.Body.String())
	}
	var firstRun map[string]any
	if err := json.Unmarshal(first.Body.Bytes(), &firstRun); err != nil {
		t.Fatalf("decode first trigger: %v", err)
	}
	runID := firstRun["id"].(string)
	second := performAPIRequest(t, server, http.MethodPost, "/v1/runs", body, "Bearer "+authValue, "trigger-fixture")
	if second.Code != http.StatusOK {
		t.Fatalf("duplicate trigger status=%d body=%s", second.Code, second.Body.String())
	}
	var secondRun map[string]any
	if err := json.Unmarshal(second.Body.Bytes(), &secondRun); err != nil {
		t.Fatalf("decode duplicate trigger: %v", err)
	}
	if secondRun["id"] != runID {
		t.Fatalf("duplicate run first=%#v second=%#v", firstRun, secondRun)
	}
	assertAPITableCount(t, databaseHandle, "jobs", 1)
	var resolvedConfigJSON string
	if err := databaseHandle.QueryRow(
		"SELECT resolved_config_json FROM jobs WHERE id = ?",
		runID,
	).Scan(&resolvedConfigJSON); err != nil {
		t.Fatalf("load API trigger snapshot: %v", err)
	}
	var resolvedConfig map[string]any
	if err := json.Unmarshal([]byte(resolvedConfigJSON), &resolvedConfig); err != nil {
		t.Fatalf("decode API trigger snapshot: %v", err)
	}
	mergedConfig, _ := resolvedConfig["config"].(map[string]any)
	triggerMetadata, _ := resolvedConfig["trigger"].(map[string]any)
	if mergedConfig["protocol"] != "mail-register" ||
		mergedConfig["adminKeyRef"] != "env://EXAMPLE_PANEL_ADMIN_KEY" ||
		triggerMetadata["source"] != "dynamic-api" {
		t.Fatalf("API trigger snapshot=%#v", resolvedConfig)
	}
	if strings.Contains(resolvedConfigJSON, "trigger-fixture") {
		t.Fatalf("raw API idempotency key was persisted: %s", resolvedConfigJSON)
	}

	status := performAPIRequest(t, server, http.MethodGet, "/v1/runs/"+runID, nil, "Bearer "+authValue, "")
	if status.Code != http.StatusOK {
		t.Fatalf("run status=%d body=%s", status.Code, status.Body.String())
	}
	statusBody := status.Body.String()
	for _, forbidden := range []string{"resolvedConfig", "adminKeyRef", "EXAMPLE_PANEL_ADMIN_KEY", "transientSecrets"} {
		if strings.Contains(statusBody, forbidden) {
			t.Fatalf("status response leaked %q: %s", forbidden, statusBody)
		}
	}
	if status.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatal("run status enabled CORS by default")
	}
}

func TestServerRejectsDynamicTriggerWithoutEnabledMatchingSchedule(t *testing.T) {
	for name, enabled := range map[string]*bool{
		"missing schedule": nil,
		"disabled schedule": func() *bool {
			value := false
			return &value
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			server, databaseHandle, authValue, revisionID := openAPITestServerWithDynamic(
				t, enabled,
			)
			response := performAPIRequest(t, server, http.MethodPost, "/v1/runs", map[string]any{
				"profileRevisionId": revisionID,
				"protocol":          "mail-register",
				"jobType":           "acquire",
				"targetId":          "site-fixture",
			}, "Bearer "+authValue, "disabled-dynamic-fixture")
			if response.Code != http.StatusBadRequest ||
				!strings.Contains(response.Body.String(), "run_not_created") {
				t.Fatalf("dynamic trigger status=%d body=%s", response.Code, response.Body.String())
			}
			assertAPITableCount(t, databaseHandle, "jobs", 0)
		})
	}
}

func TestServerResumesPausedRunAndEnforcesBodyLimit(t *testing.T) {
	server, databaseHandle, authValue, revisionID := openAPITestServer(t)
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: func() time.Time { return apiTestTime }})
	job, err := jobService.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey:    strings.Repeat("b", 64),
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: revisionID,
		ResolvedConfig:    map[string]any{},
	})
	if err != nil {
		t.Fatalf("create paused API job: %v", err)
	}
	attempt, err := jobService.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start paused API attempt: %v", err)
	}
	for _, target := range []workflow.State{
		workflow.StatePreflight,
		workflow.StateRunning,
		workflow.StatePaused,
	} {
		job, _, err = jobService.Transition(context.Background(), jobs.TransitionInput{
			JobID:     job.ID,
			AttemptID: attempt.ID,
			Expected:  job.State,
			Target:    target,
			Stage:     "fixture." + string(target),
			Severity:  jobs.EventSeverityInfo,
			Message:   "fixture transition",
			Payload:   map[string]any{},
		})
		if err != nil {
			t.Fatalf("pause API job at %s: %v", target, err)
		}
	}

	resumed := performAPIRequest(t, server, http.MethodPost, "/v1/runs/"+job.ID+"/resume", nil, "Bearer "+authValue, "")
	if resumed.Code != http.StatusAccepted {
		t.Fatalf("resume status=%d body=%s", resumed.Code, resumed.Body.String())
	}
	var response map[string]any
	if err := json.Unmarshal(resumed.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode resume response: %v", err)
	}
	if response["state"] != "preflight" {
		t.Fatalf("resume response=%#v", response)
	}

	oversized := bytes.Repeat([]byte("x"), 4096)
	request := httptest.NewRequest(http.MethodPost, "/v1/runs", bytes.NewReader(oversized))
	request.Header.Set("Authorization", "Bearer "+authValue)
	request.Header.Set("Idempotency-Key", "oversized-fixture")
	responseRecorder := httptest.NewRecorder()
	server.ServeHTTP(responseRecorder, request)
	if responseRecorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status=%d body=%s", responseRecorder.Code, responseRecorder.Body.String())
	}

	httpServer := server.HTTPServer("127.0.0.1:0")
	if httpServer.ReadHeaderTimeout <= 0 || httpServer.ReadTimeout <= 0 || httpServer.WriteTimeout <= 0 || httpServer.IdleTimeout <= 0 {
		t.Fatalf("HTTP server timeouts are not bounded: %#v", httpServer)
	}
}

func TestServerRefusesToBypassPersistedStaleOptionCheckpoint(t *testing.T) {
	server, databaseHandle, authValue, revisionID := openAPITestServer(t)
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{
		Now: func() time.Time { return apiTestTime },
	})
	job, err := jobService.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey:    strings.Repeat("c", 64),
		Protocol:          "mail-register",
		JobType:           "acquire",
		ProfileRevisionID: revisionID,
		ResolvedConfig: map[string]any{
			"config": map[string]any{"protocol": "mail-register"},
		},
	})
	if err != nil {
		t.Fatalf("create checkpoint API job: %v", err)
	}
	attempt, err := jobService.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start checkpoint API attempt: %v", err)
	}
	job, _, err = jobService.Transition(context.Background(), jobs.TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StateQueued, Target: workflow.StatePreflight,
		Stage: "fixture.preflight", Severity: jobs.EventSeverityInfo,
		Message: "fixture preflight", Payload: map[string]any{},
	})
	if err != nil {
		t.Fatalf("enter checkpoint API preflight: %v", err)
	}
	envelope := apiWizardCheckpointEnvelope(t, revisionID)
	job, _, err = jobService.PauseWithCheckpoint(context.Background(), jobs.TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StatePreflight, Target: workflow.StatePaused,
		Stage: "fixture.stale_option", Severity: jobs.EventSeverityWarn,
		Category: workflow.ErrorStaleRemoteConfig,
		Message:  "fixture stale option", Payload: map[string]any{},
	}, envelope.Document())
	if err != nil {
		t.Fatalf("pause checkpoint API job: %v", err)
	}

	response := performAPIRequest(
		t,
		server,
		http.MethodPost,
		"/v1/runs/"+job.ID+"/resume",
		nil,
		"Bearer "+authValue,
		"",
	)
	if response.Code != http.StatusConflict ||
		!strings.Contains(response.Body.String(), "run_requires_interactive_repair") {
		t.Fatalf("checkpoint resume status=%d body=%s", response.Code, response.Body.String())
	}
	reloaded, err := jobService.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("reload checkpoint API job: %v", err)
	}
	if reloaded.State != workflow.StatePaused || reloaded.CheckpointJSON == "" {
		t.Fatalf("API bypass changed checkpoint job=%#v", reloaded)
	}
	manualEnvelope, err := jobs.NewWorkerManualCheckpoint(
		"github.challenge", "registration", "github_challenge",
	)
	if err != nil {
		t.Fatalf("create API worker manual checkpoint: %v", err)
	}
	manualJSON, err := json.Marshal(manualEnvelope.Document())
	if err != nil {
		t.Fatalf("encode API worker manual checkpoint: %v", err)
	}
	if _, err := databaseHandle.Exec(
		`UPDATE jobs SET checkpoint_json = ? WHERE id = ?`, string(manualJSON), job.ID,
	); err != nil {
		t.Fatalf("replace API checkpoint kind: %v", err)
	}
	response = performAPIRequest(
		t, server, http.MethodPost, "/v1/runs/"+job.ID+"/resume", nil, "Bearer "+authValue, "",
	)
	if response.Code != http.StatusConflict ||
		!strings.Contains(response.Body.String(), "run_requires_manual_action") {
		t.Fatalf("worker checkpoint API status=%d body=%s", response.Code, response.Body.String())
	}

	malformedWizard := `{"kind":"wizard.stale-option","version":"v1","payload":{"category":"stale_remote_config"}}`
	if _, err := databaseHandle.Exec(
		`UPDATE jobs SET checkpoint_json = ? WHERE id = ?`, malformedWizard, job.ID,
	); err != nil {
		t.Fatalf("replace API checkpoint with malformed wizard payload: %v", err)
	}
	response = performAPIRequest(
		t, server, http.MethodPost, "/v1/runs/"+job.ID+"/resume", nil, "Bearer "+authValue, "",
	)
	if response.Code != http.StatusConflict ||
		!strings.Contains(response.Body.String(), "run_checkpoint_invalid") {
		t.Fatalf("malformed wizard API status=%d body=%s", response.Code, response.Body.String())
	}
	reloaded, err = jobService.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("reload malformed wizard API job: %v", err)
	}
	if reloaded.State != workflow.StatePaused || reloaded.CheckpointJSON != malformedWizard {
		t.Fatalf("malformed wizard API resume changed job=%#v", reloaded)
	}
}

func openAPITestServer(t *testing.T) (*Server, *sql.DB, string, string) {
	t.Helper()
	enabled := true
	return openAPITestServerWithDynamic(t, &enabled)
}

func apiWizardCheckpointEnvelope(t *testing.T, revisionID string) jobs.CheckpointEnvelope {
	t.Helper()
	values := map[string]any{
		"protocol": "mail-register",
		"sinks": map[string]any{
			"panel": map[string]any{"destination_group": "group-old"},
		},
	}
	question := keyconfig.Question{
		ID: "sinks.panel.destination_group", SourceID: "sink-fixture",
		Type: "string", Label: "Destination group", Help: "Select a live group.",
		Required: true, OptionSource: "sinks.panel.groups",
	}
	checkpoint := wizard.Checkpoint{
		Category: workflow.ErrorStaleRemoteConfig, NodeID: question.ID, Question: question,
		ProfileName: "fixture", ProfileRevisionID: revisionID, SchemaVersion: "v1",
		ProfileValues: values, RunValues: values,
		OptionSnapshot: keyconfig.OptionSnapshot{
			Source: question.OptionSource, RevisionSHA256: strings.Repeat("9", 64),
			FetchedAt: apiTestTime, Options: []keyconfig.Option{{ID: "group-new", Name: "New Group"}},
		},
	}
	envelope, err := checkpoint.Envelope()
	if err != nil {
		t.Fatalf("create API wizard checkpoint envelope: %v", err)
	}
	return envelope
}

func openAPITestServerWithDynamic(
	t *testing.T,
	dynamicEnabled *bool,
) (*Server, *sql.DB, string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "api.db")
	databaseHandle, err := database.Open(context.Background(), path, database.Options{})
	if err != nil {
		t.Fatalf("open API test database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	profileService := profiles.NewService(
		profiles.NewRepository(databaseHandle),
		profiles.ServiceOptions{Now: func() time.Time { return apiTestTime }},
	)
	revision, err := profileService.CreateRevision(context.Background(), "fixture", "v1", map[string]any{
		"protocol": "mail-register",
	})
	if err != nil {
		t.Fatalf("create API fixture profile: %v", err)
	}
	if dynamicEnabled != nil {
		if _, err := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{
			Now: func() time.Time { return apiTestTime },
		}).Install(context.Background(), scheduler.ScheduleDefinition{
			ID:                "schedule-api-fixture",
			ProfileRevisionID: revision.ID,
			TargetID:          "site-fixture",
			Protocol:          "mail-register",
			JobType:           "acquire",
			Policy:            scheduler.PolicyDynamic,
			Config:            map[string]any{"enabled": *dynamicEnabled},
		}); err != nil {
			t.Fatalf("install API fixture dynamic schedule: %v", err)
		}
	}
	authValue := "fixture-api-auth-value"
	server := NewServer(ServerOptions{
		Database:     databaseHandle,
		BearerToken:  []byte(authValue),
		Now:          func() time.Time { return apiTestTime },
		MaxBodyBytes: 1024,
	})
	return server, databaseHandle, authValue, revision.ID
}

func performAPIRequest(
	t *testing.T,
	handler http.Handler,
	method string,
	path string,
	body any,
	authorization string,
	idempotencyKey string,
) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode API request: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request := httptest.NewRequest(method, path, reader)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	if idempotencyKey != "" {
		request.Header.Set("Idempotency-Key", idempotencyKey)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func assertAPITableCount(t *testing.T, databaseHandle *sql.DB, table string, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
		t.Fatalf("count API table %s: %v", table, err)
	}
	if count != want {
		t.Fatalf("API table %s count=%d want %d", table, count, want)
	}
}
