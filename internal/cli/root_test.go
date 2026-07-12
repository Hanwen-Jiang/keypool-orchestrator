package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const connectorManifestFixture = `{
  "schemaVersion": "v1",
  "connectorId": "sink-fixture",
  "kind": "sink",
  "version": "1.0.0",
  "implementation": {"type": "go", "driver": "local"},
  "capabilities": ["sink.health"],
  "configSchema": {"type": "object"},
  "secretFields": [],
  "healthCheck": {"taskType": "sink.health", "timeoutMs": 5000}
}`

const siteManifestFixture = `{
  "schemaVersion": "v1",
  "siteId": "site-fixture",
  "version": "1.0.0",
  "origins": {"site": "https://site.invalid", "api": "https://site.invalid"},
  "panelFamily": "custom",
  "registration": {"available": false},
  "authMethods": ["password"],
  "otp": {
    "required": false,
    "stage": "none",
    "addressSourceCapabilities": [],
    "messageSourceCapabilities": [],
    "senderDomains": [],
    "subjectTerms": []
  },
  "challenges": [],
  "endpoints": {},
  "keyOptions": {"type": "object", "properties": {}},
  "probes": {"groups": false, "models": false, "balance": false, "keyHealth": false},
  "evidence": [{"source": "source", "reference": "sanitized CLI fixture"}]
}`

func TestRootExposesRequiredCommandTree(t *testing.T) {
	root := NewRoot(Dependencies{})
	for _, path := range [][]string{
		{"init"},
		{"connector", "add"},
		{"site", "add"},
		{"profile", "create"},
		{"profile", "list"},
		{"profile", "set-default"},
		{"run"},
		{"run", "resume"},
	} {
		command, _, err := root.Find(path)
		if err != nil || command == root {
			t.Fatalf("command path %v not found: command=%v error=%v", path, command, err)
		}
	}
}

func TestRootUsesConfiguredDataDirectoryEnvironment(t *testing.T) {
	want := filepath.Join(t.TempDir(), "container-data")
	t.Setenv("KEYPOOL_DATA_DIR", want)
	root := NewRoot(Dependencies{})
	flag := root.PersistentFlags().Lookup("data-dir")
	if flag == nil || flag.DefValue != want {
		t.Fatalf("data-dir default=%v want %q", flag, want)
	}
}

func TestProfileCommandsAndRunUsePersistentImmutableState(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	created := executeCLI(t, dataDirectory,
		"profile", "create",
		"--name", "fixture",
		"--config-json", `{"protocol":"mail-register"}`,
	)
	var revision map[string]any
	if err := json.Unmarshal(created.stdout, &revision); err != nil {
		t.Fatalf("decode created profile: %v output=%s", err, created.stdout)
	}
	if revision["profileName"] != "fixture" || revision["revisionId"] == "" {
		t.Fatalf("created profile=%#v", revision)
	}
	listed := executeCLI(t, dataDirectory, "profile", "list")
	var revisions []map[string]any
	if err := json.Unmarshal(listed.stdout, &revisions); err != nil {
		t.Fatalf("decode profile list: %v output=%s", err, listed.stdout)
	}
	if len(revisions) != 1 || revisions[0]["revisionId"] != revision["revisionId"] {
		t.Fatalf("profile list=%#v", revisions)
	}
	pointerOutput := executeCLI(t, dataDirectory, "profile", "set-default", "fixture")
	var pointer map[string]any
	if err := json.Unmarshal(pointerOutput.stdout, &pointer); err != nil {
		t.Fatalf("decode default pointer: %v", err)
	}
	if pointer["revisionId"] != revision["revisionId"] {
		t.Fatalf("default pointer=%#v revision=%#v", pointer, revision)
	}

	firstRun := executeCLI(t, dataDirectory,
		"run",
		"--target", "site-fixture",
		"--trigger-key", "trigger-fixture",
	)
	secondRun := executeCLI(t, dataDirectory,
		"run",
		"--target", "site-fixture",
		"--trigger-key", "trigger-fixture",
	)
	var firstJob, secondJob map[string]any
	if err := json.Unmarshal(firstRun.stdout, &firstJob); err != nil {
		t.Fatalf("decode first run: %v", err)
	}
	if err := json.Unmarshal(secondRun.stdout, &secondJob); err != nil {
		t.Fatalf("decode second run: %v", err)
	}
	if firstJob["id"] == "" || firstJob["id"] != secondJob["id"] || firstJob["state"] != "queued" {
		t.Fatalf("idempotent runs first=%#v second=%#v", firstJob, secondJob)
	}
	databaseHandle, err := database.Open(
		context.Background(),
		filepath.Join(dataDirectory, "keypool.db"),
		database.Options{},
	)
	if err != nil {
		t.Fatalf("open CLI trigger database: %v", err)
	}
	defer databaseHandle.Close()
	var resolvedConfigJSON string
	if err := databaseHandle.QueryRow(
		"SELECT resolved_config_json FROM jobs WHERE id = ?",
		firstJob["id"],
	).Scan(&resolvedConfigJSON); err != nil {
		t.Fatalf("load CLI trigger snapshot: %v", err)
	}
	var resolvedConfig map[string]any
	if err := json.Unmarshal([]byte(resolvedConfigJSON), &resolvedConfig); err != nil {
		t.Fatalf("decode CLI trigger snapshot: %v", err)
	}
	config, _ := resolvedConfig["config"].(map[string]any)
	trigger, _ := resolvedConfig["trigger"].(map[string]any)
	if config["protocol"] != "mail-register" || trigger["source"] != "manual-cli" {
		t.Fatalf("CLI trigger snapshot=%#v", resolvedConfig)
	}
	if strings.Contains(resolvedConfigJSON, "trigger-fixture") {
		t.Fatalf("raw CLI trigger key was persisted: %s", resolvedConfigJSON)
	}
}

func TestRunUsesProfileDefaultsWhenFlagsAreOmitted(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	executeCLI(t, dataDirectory,
		"profile", "create",
		"--name", "defaulted-run",
		"--config-json", `{
			"protocol":"mail-register",
			"run":{"targetId":"site-defaulted","jobType":"site.register"}
		}`,
	)
	runOutput := executeCLI(t, dataDirectory, "run", "--profile", "defaulted-run")
	var run map[string]any
	if err := json.Unmarshal(runOutput.stdout, &run); err != nil {
		t.Fatalf("decode defaulted run: %v output=%s", err, runOutput.stdout)
	}
	if run["jobType"] != "site.register" || run["protocol"] != "mail-register" {
		t.Fatalf("defaulted run=%#v", run)
	}
	var resolvedConfig string
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open defaulted run database: %v", err)
	}
	defer databaseHandle.Close()
	if err := databaseHandle.QueryRow("SELECT resolved_config_json FROM jobs WHERE id = ?", run["id"]).Scan(&resolvedConfig); err != nil {
		t.Fatalf("load defaulted run snapshot: %v", err)
	}
	if !strings.Contains(resolvedConfig, `"targetId":"site-defaulted"`) {
		t.Fatalf("defaulted run snapshot=%s", resolvedConfig)
	}
}

func TestConnectorAndSiteAddPersistValidatedManifests(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")

	connectorOutput := executeCLI(t, dataDirectory,
		"connector", "add", "sink",
		"--manifest-json", connectorManifestFixture,
	)
	var connector map[string]any
	if err := json.Unmarshal(connectorOutput.stdout, &connector); err != nil {
		t.Fatalf("decode connector result: %v output=%s", err, connectorOutput.stdout)
	}
	if connector["id"] != "sink-fixture" || connector["kind"] != "sink" || connector["version"] != "1.0.0" {
		t.Fatalf("connector result=%#v", connector)
	}

	siteOutput := executeCLI(t, dataDirectory,
		"site", "add", "https://site.invalid",
		"--manifest-json", siteManifestFixture,
	)
	var site map[string]any
	if err := json.Unmarshal(siteOutput.stdout, &site); err != nil {
		t.Fatalf("decode site result: %v output=%s", err, siteOutput.stdout)
	}
	if site["id"] != "site-fixture" || site["url"] != "https://site.invalid" || site["version"] != "1.0.0" {
		t.Fatalf("site result=%#v", site)
	}

	databaseHandle, err := database.Open(context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{})
	if err != nil {
		t.Fatalf("open CLI database: %v", err)
	}
	defer databaseHandle.Close()
	assertStoredManifest(t, databaseHandle, "connectors", "sink-fixture", "connectorId", "sink-fixture")
	assertStoredManifest(t, databaseHandle, "sites", "site-fixture", "siteId", "site-fixture")
}

func TestConnectorAndSiteAddRejectManifestMismatch(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	for name, args := range map[string][]string{
		"connector kind": {
			"connector", "add", "mail-message",
			"--manifest-json", connectorManifestFixture,
		},
		"site URL": {
			"site", "add", "https://different.invalid",
			"--manifest-json", siteManifestFixture,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			root := NewRoot(Dependencies{
				DataDirectory: dataDirectory,
				Stdout:        &stdout,
				Stderr:        &stderr,
			})
			root.SetArgs(args)
			if err := root.Execute(); err == nil {
				t.Fatalf("poolctl %v accepted mismatched manifest: stdout=%s", args, stdout.String())
			}
			if stdout.Len() != 0 {
				t.Fatalf("poolctl %v wrote a success result on failure: %s", args, stdout.String())
			}
		})
	}
}

func TestRunUsesNamedProfileAndResumesPausedAttempt(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	created := executeCLI(t, dataDirectory,
		"profile", "create",
		"--name", "github-fixture",
		"--config-json", `{"protocol":"gh-session"}`,
	)
	var revision map[string]any
	if err := json.Unmarshal(created.stdout, &revision); err != nil {
		t.Fatalf("decode profile revision: %v", err)
	}

	run := executeCLI(t, dataDirectory,
		"run",
		"--profile", "github-fixture",
		"--target", "github-stock",
		"--trigger-key", "manual-fixture",
	)
	var jobResult map[string]any
	if err := json.Unmarshal(run.stdout, &jobResult); err != nil {
		t.Fatalf("decode named-profile run: %v", err)
	}
	jobID, ok := jobResult["id"].(string)
	if !ok || jobID == "" || jobResult["protocol"] != "gh-session" {
		t.Fatalf("named-profile run=%#v", jobResult)
	}

	databaseHandle, err := database.Open(context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{})
	if err != nil {
		t.Fatalf("open CLI database: %v", err)
	}
	service := jobs.NewService(databaseHandle, jobs.ServiceOptions{})
	job, err := service.GetJob(context.Background(), jobID)
	if err != nil {
		t.Fatalf("load CLI job: %v", err)
	}
	attempt, err := service.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start CLI attempt: %v", err)
	}
	for _, target := range []workflow.State{workflow.StatePreflight, workflow.StateRunning, workflow.StatePaused} {
		job, _, err = service.Transition(context.Background(), jobs.TransitionInput{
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
			t.Fatalf("transition CLI job to %s: %v", target, err)
		}
	}
	if err := databaseHandle.Close(); err != nil {
		t.Fatalf("close CLI database: %v", err)
	}

	resumed := executeCLI(t, dataDirectory, "run", "resume", jobID)
	var resumedJob map[string]any
	if err := json.Unmarshal(resumed.stdout, &resumedJob); err != nil {
		t.Fatalf("decode resumed run: %v", err)
	}
	if resumedJob["id"] != jobID || resumedJob["state"] != "preflight" {
		t.Fatalf("resumed run=%#v", resumedJob)
	}
}

func assertStoredManifest(
	t *testing.T,
	databaseHandle interface {
		QueryRow(query string, args ...any) *sql.Row
	},
	table string,
	id string,
	field string,
	want any,
) {
	t.Helper()
	var raw string
	if err := databaseHandle.QueryRow("SELECT manifest_json FROM "+table+" WHERE id = ?", id).Scan(&raw); err != nil {
		t.Fatalf("load %s manifest: %v", table, err)
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(raw), &manifest); err != nil {
		t.Fatalf("decode %s manifest: %v", table, err)
	}
	if manifest[field] != want {
		t.Fatalf("%s manifest %s=%#v want %#v", table, field, manifest[field], want)
	}
}

type cliResult struct {
	stdout []byte
	stderr []byte
}

func executeCLI(t *testing.T, dataDirectory string, args ...string) cliResult {
	t.Helper()
	var stdout, stderr bytes.Buffer
	random := bytes.NewReader(bytes.Repeat([]byte{0x42}, 128))
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
		Random:        random,
	})
	root.SetArgs(args)
	if err := root.Execute(); err != nil {
		t.Fatalf("execute poolctl %v: %v stderr=%s", args, err, stderr.String())
	}
	if len(bytes.TrimSpace(stdout.Bytes())) == 0 {
		t.Fatalf("poolctl %v wrote no JSON result", args)
	}
	return cliResult{stdout: bytes.TrimSpace(stdout.Bytes()), stderr: stderr.Bytes()}
}

func readFileReference(t *testing.T, reference string) string {
	t.Helper()
	const prefix = "file://"
	if !strings.HasPrefix(reference, prefix) {
		t.Fatalf("reference=%q is not file://", reference)
	}
	path := strings.TrimPrefix(reference, prefix)
	if !filepath.IsAbs(path) {
		t.Fatalf("reference path=%q is not absolute", path)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("stat referenced file: %v", err)
	}
	return path
}
