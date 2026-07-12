package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestRunResumeRepairsPersistedStaleOptionCheckpoint(t *testing.T) {
	for _, mode := range []wizard.RepairMode{wizard.RepairRunOnly, wizard.RepairNewRevision} {
		t.Run(string(mode), func(t *testing.T) {
			fixture := prepareStaleSub2APIRun(t)
			var stdout, stderr bytes.Buffer
			root := NewRoot(Dependencies{
				DataDirectory: fixture.dataDirectory,
				Stdout:        &stdout,
				Stderr:        &stderr,
			})
			root.SetIn(strings.NewReader(strings.Join([]string{
				string(mode), "group-new", "yes",
			}, "\n") + "\n"))
			root.SetArgs([]string{"run", "resume", fixture.jobID})
			if err := root.ExecuteContext(context.Background()); err != nil {
				t.Fatalf("repair stale run: %v stderr=%s", err, stderr.String())
			}
			if fixture.requests != 1 {
				t.Fatalf("repair option requests=%d", fixture.requests)
			}
			for _, forbidden := range []string{
				fixture.adminValue,
				fixture.adminReference,
				"Allocation endpoint",
				"Mail message connector",
				"Trigger mode",
			} {
				for _, output := range []string{stdout.String(), stderr.String()} {
					if strings.Contains(output, forbidden) {
						t.Fatalf("repair output contained %q: %s", forbidden, output)
					}
				}
			}
			if !strings.Contains(stderr.String(), "Repair mode") ||
				!strings.Contains(stderr.String(), "Destination group") ||
				!strings.Contains(stderr.String(), "group-new") ||
				!strings.Contains(stderr.String(), "Live Replacement") {
				t.Fatalf("repair output omitted one-node live choices: %s", stderr.String())
			}
			var output map[string]any
			if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &output); err != nil {
				t.Fatalf("decode repaired run output: %v output=%s", err, stdout.String())
			}
			if output["id"] != fixture.jobID || output["state"] != "preflight" {
				t.Fatalf("repaired run output=%#v", output)
			}
			repair, _ := output["repair"].(map[string]any)
			if repair["mode"] != string(mode) || repair["confirmed"] != true ||
				repair["nodeId"] != "sinks.sink-sub2api.destination_group" {
				t.Fatalf("repair projection=%#v", repair)
			}

			databaseHandle, err := database.Open(
				context.Background(),
				filepath.Join(fixture.dataDirectory, "keypool.db"),
				database.Options{},
			)
			if err != nil {
				t.Fatalf("open repaired run database: %v", err)
			}
			defer databaseHandle.Close()
			job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{}).GetJob(
				context.Background(), fixture.jobID,
			)
			if err != nil {
				t.Fatalf("load repaired job: %v", err)
			}
			if job.State != workflow.StatePreflight || job.CheckpointJSON != "" {
				t.Fatalf("repaired job=%#v", job)
			}
			var resolved map[string]any
			if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &resolved); err != nil {
				t.Fatalf("decode repaired job config: %v", err)
			}
			runConfig, _ := resolved["config"].(map[string]any)
			group, exists := keyconfig.Lookup(runConfig, "sinks.sink-sub2api.destination_group")
			if !exists || group != "group-new" {
				t.Fatalf("repaired run group=%#v exists=%t config=%#v", group, exists, runConfig)
			}
			var revisionCount int
			if err := databaseHandle.QueryRowContext(context.Background(), `
				SELECT COUNT(*) FROM profile_revisions WHERE profile_name = 'repair-profile'`,
			).Scan(&revisionCount); err != nil {
				t.Fatalf("count repaired profile revisions: %v", err)
			}
			switch mode {
			case wizard.RepairRunOnly:
				if job.ProfileRevisionID != fixture.originalRevisionID || revisionCount != 1 {
					t.Fatalf("run-only revision=%q count=%d", job.ProfileRevisionID, revisionCount)
				}
			case wizard.RepairNewRevision:
				if job.ProfileRevisionID == fixture.originalRevisionID || revisionCount != 2 {
					t.Fatalf("new-revision ID=%q original=%q count=%d", job.ProfileRevisionID, fixture.originalRevisionID, revisionCount)
				}
				assertProfileGroup(t, databaseHandle, fixture.originalRevisionID, "group-old")
				assertProfileGroup(t, databaseHandle, job.ProfileRevisionID, "group-new")
			}
		})
	}
}

func TestRunResumeDeclinePreservesCheckpointAndProfileHistory(t *testing.T) {
	fixture := prepareStaleSub2APIRun(t)
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: fixture.dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader("run-only\ngroup-new\nno\n"))
	root.SetArgs([]string{"run", "resume", fixture.jobID})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("decline stale run repair: %v stderr=%s", err, stderr.String())
	}
	var output map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &output); err != nil {
		t.Fatalf("decode declined repair output: %v output=%s", err, stdout.String())
	}
	repair, _ := output["repair"].(map[string]any)
	if output["state"] != "paused" || repair["confirmed"] != false {
		t.Fatalf("declined repair output=%#v", output)
	}
	databaseHandle, err := database.Open(
		context.Background(),
		filepath.Join(fixture.dataDirectory, "keypool.db"),
		database.Options{},
	)
	if err != nil {
		t.Fatalf("open declined repair database: %v", err)
	}
	defer databaseHandle.Close()
	job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{}).GetJob(
		context.Background(), fixture.jobID,
	)
	if err != nil {
		t.Fatalf("load declined repair job: %v", err)
	}
	if job.State != workflow.StatePaused || job.CheckpointJSON == "" ||
		job.ProfileRevisionID != fixture.originalRevisionID {
		t.Fatalf("declined repair changed job=%#v", job)
	}
	var resolved map[string]any
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &resolved); err != nil {
		t.Fatalf("decode declined repair config: %v", err)
	}
	runConfig, _ := resolved["config"].(map[string]any)
	group, _ := keyconfig.Lookup(runConfig, "sinks.sink-sub2api.destination_group")
	if group != "group-old" {
		t.Fatalf("declined repair group=%#v", group)
	}
	var revisionCount int
	if err := databaseHandle.QueryRowContext(context.Background(), `
		SELECT COUNT(*) FROM profile_revisions WHERE profile_name = 'repair-profile'`,
	).Scan(&revisionCount); err != nil {
		t.Fatalf("count declined repair revisions: %v", err)
	}
	if revisionCount != 1 {
		t.Fatalf("declined repair revision count=%d", revisionCount)
	}
}

func TestRunResumeExplainsWorkerManualCheckpointWithoutWizardRepair(t *testing.T) {
	fixture := prepareStaleSub2APIRun(t)
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(fixture.dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open worker checkpoint database: %v", err)
	}
	workerCheckpoint := `{"kind":"worker.manual-required","version":"v1","payload":{"resumeCheckpoint":"github.challenge","field":"registration","reasonCode":"github_challenge"}}`
	if _, err := databaseHandle.Exec(`UPDATE jobs SET checkpoint_json = ? WHERE id = ?`, workerCheckpoint, fixture.jobID); err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("replace stale checkpoint with worker checkpoint: %v", err)
	}
	if err := databaseHandle.Close(); err != nil {
		t.Fatalf("close worker checkpoint database: %v", err)
	}

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: fixture.dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader("run-only\ngroup-new\nyes\n"))
	root.SetArgs([]string{"run", "resume", fixture.jobID})
	err = root.ExecuteContext(context.Background())
	if err == nil || !strings.Contains(err.Error(), "worker manual action") ||
		!strings.Contains(err.Error(), "github.challenge") ||
		strings.Contains(err.Error(), "repair checkpoint") {
		t.Fatalf("worker checkpoint resume error=%v stdout=%s stderr=%s", err, stdout.String(), stderr.String())
	}

	databaseHandle, err = database.Open(
		context.Background(), filepath.Join(fixture.dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("reopen worker checkpoint database: %v", err)
	}
	defer databaseHandle.Close()
	job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{}).GetJob(context.Background(), fixture.jobID)
	if err != nil {
		t.Fatalf("reload worker checkpoint job: %v", err)
	}
	if job.State != workflow.StatePaused || job.CheckpointJSON != workerCheckpoint {
		t.Fatalf("worker checkpoint resume changed job=%#v", job)
	}
}

type staleSub2APIRunFixture struct {
	dataDirectory      string
	jobID              string
	originalRevisionID string
	adminReference     string
	adminValue         string
	requests           int
}

func prepareStaleSub2APIRun(t *testing.T) *staleSub2APIRunFixture {
	t.Helper()
	fixture := &staleSub2APIRunFixture{
		dataDirectory: filepath.Join(t.TempDir(), "keypool"),
		adminValue:    "FIXTURE_STALE_PANEL_ADMIN_VALUE",
	}
	panel := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		fixture.requests++
		if request.Method != http.MethodGet || request.URL.Path != "/api/v1/admin/groups" ||
			request.URL.Query().Get("page_size") != "50" {
			t.Errorf("repair option request=%s %s", request.Method, request.URL.String())
		}
		if request.Header.Get("x-api-key") != fixture.adminValue {
			t.Errorf("repair option credential=%q", request.Header.Get("x-api-key"))
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"data":{"items":[{"id":"group-new","name":"Live Replacement"}]}}`))
	}))
	t.Cleanup(panel.Close)
	executeCLI(t, fixture.dataDirectory, "init")
	installGuidedProfileFixtures(t, fixture.dataDirectory)
	installCatalogConnector(t, fixture.dataDirectory, "sink-sub2api", "sink")
	secretPath := filepath.Join(t.TempDir(), "stale-panel-admin")
	if err := os.WriteFile(secretPath, []byte(fixture.adminValue), 0o600); err != nil {
		t.Fatalf("write stale panel secret: %v", err)
	}
	fixture.adminReference = "file://" + filepath.ToSlash(secretPath)
	profileConfig := map[string]any{
		"protocol": "mail-register",
		"run": map[string]any{
			"targetId": "site-guided", "jobType": "site.register",
		},
		"sinks": map[string]any{
			"selected": []any{"sink-sub2api"},
			"sink-sub2api": map[string]any{
				"admin_key_ref":     fixture.adminReference,
				"base_url":          panel.URL,
				"destination_group": "group-old",
				"name_template":     "repair-{site}",
				"upload_mode":       "openai",
			},
		},
		"sites": map[string]any{
			"selected":    []any{"site-guided"},
			"site-guided": map[string]any{"name": "repair-key"},
		},
	}
	encodedProfile, err := json.Marshal(profileConfig)
	if err != nil {
		t.Fatalf("encode stale profile: %v", err)
	}
	created := executeCLI(t, fixture.dataDirectory,
		"profile", "create", "--name", "repair-profile", "--config-json", string(encodedProfile),
	)
	var profile profileResult
	if err := json.Unmarshal(created.stdout, &profile); err != nil {
		t.Fatalf("decode stale profile result: %v", err)
	}
	fixture.originalRevisionID = profile.RevisionID
	run := executeCLI(t, fixture.dataDirectory,
		"run", "--profile", "repair-profile", "--trigger-key", "stale-repair-trigger",
	)
	var createdRun runResult
	if err := json.Unmarshal(run.stdout, &createdRun); err != nil {
		t.Fatalf("decode stale run result: %v", err)
	}
	fixture.jobID = createdRun.ID

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(fixture.dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open stale run database: %v", err)
	}
	service := jobs.NewService(databaseHandle, jobs.ServiceOptions{})
	job, err := service.GetJob(context.Background(), fixture.jobID)
	if err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("load stale run: %v", err)
	}
	attempt, err := service.StartAttempt(context.Background(), job.ID)
	if err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("start stale run attempt: %v", err)
	}
	job, _, err = service.Transition(context.Background(), jobs.TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StateQueued, Target: workflow.StatePreflight,
		Stage: "run.preflight", Severity: jobs.EventSeverityInfo,
		Message: "preflight started", Payload: map[string]any{},
	})
	if err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("enter stale run preflight: %v", err)
	}
	question := keyconfig.Question{
		ID: "sinks.sink-sub2api.destination_group", SourceID: "sink-sub2api",
		Type: "string", Label: "Destination group", Help: "Select a live destination group.",
		Required: true, OptionSource: "sinks.sink-sub2api.groups",
	}
	checkpoint := wizard.Checkpoint{
		Category:          workflow.ErrorStaleRemoteConfig,
		NodeID:            question.ID,
		Question:          question,
		ProfileName:       "repair-profile",
		ProfileRevisionID: profile.RevisionID,
		SchemaVersion:     "v1",
		ProfileValues:     profileConfig,
		RunValues:         profileConfig,
		OptionSnapshot: keyconfig.OptionSnapshot{
			Source: question.OptionSource, RevisionSHA256: strings.Repeat("a", 64),
			FetchedAt: time.Date(2026, 7, 12, 10, 30, 0, 0, time.UTC),
			Options:   []keyconfig.Option{{ID: "group-new", Name: "Live Replacement"}},
		},
	}
	if err := checkpoint.Validate(); err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("validate stale checkpoint fixture: %v", err)
	}
	encodedCheckpoint, err := json.Marshal(checkpoint)
	if err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("encode stale checkpoint: %v", err)
	}
	var checkpointDocument map[string]any
	if err := json.Unmarshal(encodedCheckpoint, &checkpointDocument); err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("decode stale checkpoint document: %v", err)
	}
	envelope, err := jobs.NewCheckpointEnvelope(jobs.CheckpointKindWizardStaleOption, checkpointDocument)
	if err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("wrap stale checkpoint document: %v", err)
	}
	if _, _, err := service.PauseWithCheckpoint(context.Background(), jobs.TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StatePreflight, Target: workflow.StatePaused,
		Stage: "preflight.stale_option", Severity: jobs.EventSeverityWarn,
		Category: workflow.ErrorStaleRemoteConfig,
		Message:  "remote option requires repair", Payload: map[string]any{"nodeId": question.ID},
	}, envelope.Document()); err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("persist stale run checkpoint: %v", err)
	}
	if err := databaseHandle.Close(); err != nil {
		t.Fatalf("close stale run database: %v", err)
	}
	return fixture
}

func assertProfileGroup(t *testing.T, databaseHandle *sql.DB, revisionID, want string) {
	t.Helper()
	snapshot, err := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{},
	).Replay(context.Background(), revisionID, "v1")
	if err != nil {
		t.Fatalf("replay repaired profile: %v", err)
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(snapshot.ConfigJSON), &config); err != nil {
		t.Fatalf("decode repaired profile: %v", err)
	}
	group, exists := keyconfig.Lookup(config, "sinks.sink-sub2api.destination_group")
	if !exists || group != want {
		t.Fatalf("profile %s group=%#v exists=%t want %q", revisionID, group, exists, want)
	}
}
