package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
)

func TestProfileCreateRunsInstalledCapabilityWizardBeforePersisting(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	answers := guidedProfileAnswers(
		dataDirectory, "https://mail-address.guided.invalid/allocate", "yes",
	)
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(answers))
	root.SetArgs([]string{"profile", "create", "--name", "guided"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("execute guided profile create: %v stderr=%s", err, stderr.String())
	}
	var result profileResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode guided profile result: %v output=%s", err, stdout.String())
	}
	if result.ProfileName != "guided" || result.RevisionID == "" {
		t.Fatalf("guided profile result=%#v", result)
	}
	if strings.Contains(stderr.String(), "GUIDED_MAIL_TOKEN") ||
		!strings.Contains(stderr.String(), "env://#") ||
		!strings.Contains(stderr.String(), "site-guided") ||
		!strings.Contains(stderr.String(), "sink-guided") {
		t.Fatalf("guided profile stderr is not a redacted live-option diff: %s", stderr.String())
	}

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open guided profile database: %v", err)
	}
	defer databaseHandle.Close()
	snapshot, err := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{},
	).Replay(context.Background(), result.RevisionID, "v1")
	if err != nil {
		t.Fatalf("replay guided profile: %v", err)
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(snapshot.ConfigJSON), &config); err != nil {
		t.Fatalf("decode guided profile config: %v", err)
	}
	for path, want := range map[string]any{
		"protocol":                "mail-register",
		"connectors.mail-address": "mail-address-guided",
		"connectors.mail-message": "mail-message-guided",
		"mail.address.endpoint":   "https://mail-address.guided.invalid/allocate",
		"mail.address.token_ref":  "env://GUIDED_MAIL_TOKEN",
		"mail.message.endpoint":   "https://mail-message.guided.invalid/messages",
		"naming.key_template":     "guided-{site}",
		"sites.site-guided.name":  "guided-key",
		"triggers.mode":           "immediate",
	} {
		got, exists := keyconfig.Lookup(config, path)
		if !exists || got != want {
			t.Errorf("guided config %s=%#v exists=%t want %#v", path, got, exists, want)
		}
	}
	if got, exists := keyconfig.Lookup(config, "sites.selected"); !exists || !equalStringValues(got, []string{"site-guided"}) {
		t.Errorf("guided selected sites=%#v exists=%t", got, exists)
	}
	if got, exists := keyconfig.Lookup(config, "sinks.selected"); !exists || !equalStringValues(got, []string{"sink-guided"}) {
		t.Errorf("guided selected sinks=%#v exists=%t", got, exists)
	}
}

func TestMailAddressRetrievalProvidersCoverEveryAllowedDomain(t *testing.T) {
	valid := map[string]any{
		"connectors": map[string]any{
			"mail-address": "mail-address-allocation-api",
			"mail-message": "mail-message-api",
		},
		"mail": map[string]any{"address": map[string]any{
			"allowed_domains": []any{"example.invalid", "second.invalid"},
			"retrieval_providers": map[string]any{
				"example.invalid": "mail-message-api", "second.invalid": "mail-message-api",
			},
		}},
	}
	if err := validateMailAddressRetrievalBindings(valid); err != nil {
		t.Fatalf("valid mail retrieval bindings rejected: %v", err)
	}
	legacy := map[string]any{
		"connectors": map[string]any{"mail-address": "mail-address-custom"},
		"mail": map[string]any{"address": map[string]any{
			"endpoint": "https://mail.invalid", "allowed_domains": []any{"custom.invalid"},
		}},
	}
	if err := validateMailAddressRetrievalBindings(legacy); err != nil {
		t.Fatalf("custom connector without built-in domain bindings rejected: %v", err)
	}

	tests := []struct {
		name      string
		configure func(map[string]any)
	}{
		{
			name: "missing bindings", configure: func(values map[string]any) {
				address := values["mail"].(map[string]any)["address"].(map[string]any)
				delete(address, "allowed_domains")
				delete(address, "retrieval_providers")
			},
		},
		{
			name: "missing domain", configure: func(values map[string]any) {
				providers := mailAddressTestMap(values, "retrieval_providers")
				delete(providers, "second.invalid")
			},
		},
		{
			name: "unknown domain", configure: func(values map[string]any) {
				mailAddressTestMap(values, "retrieval_providers")["unknown.invalid"] = "mail-message-api"
			},
		},
		{
			name: "wrong connector", configure: func(values map[string]any) {
				mailAddressTestMap(values, "retrieval_providers")["example.invalid"] = "mail-message-imap"
			},
		},
		{
			name: "missing selected connector", configure: func(values map[string]any) {
				delete(values["connectors"].(map[string]any), "mail-message")
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			values, err := keyconfig.CloneValues(valid)
			if err != nil {
				t.Fatalf("clone valid mail bindings: %v", err)
			}
			test.configure(values)
			if err := validateMailAddressRetrievalBindings(values); err == nil {
				t.Fatal("invalid mail retrieval bindings accepted")
			}
		})
	}

	planner := &databaseProfilePlanner{}
	if err := planner.Validate(context.Background(), valid); err != nil {
		t.Fatalf("profile planner rejected complete mail retrieval bindings: %v", err)
	}
	invalid, err := keyconfig.CloneValues(valid)
	if err != nil {
		t.Fatalf("clone planner validation input: %v", err)
	}
	delete(mailAddressTestMap(invalid, "retrieval_providers"), "second.invalid")
	if err := planner.Validate(context.Background(), invalid); err == nil {
		t.Fatal("profile planner accepted incomplete mail retrieval bindings")
	}
	catchAll, err := keyconfig.CloneValues(valid)
	if err != nil {
		t.Fatalf("clone catch-all validation input: %v", err)
	}
	address := catchAll["mail"].(map[string]any)["address"].(map[string]any)
	address["source"] = "catch-all-domain"
	address["domain"] = "uncovered.invalid"
	if err := planner.Validate(context.Background(), catchAll); err == nil {
		t.Fatal("profile planner accepted an uncovered catch-all domain")
	}
}

func mailAddressTestMap(values map[string]any, field string) map[string]any {
	return values["mail"].(map[string]any)["address"].(map[string]any)[field].(map[string]any)
}

func TestProfileWizardInstallsConfirmedManualScheduleIdempotently(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	var revisionID string
	for attempt := 0; attempt < 2; attempt++ {
		var stdout, stderr bytes.Buffer
		root := NewRoot(Dependencies{
			DataDirectory: dataDirectory,
			Stdout:        &stdout,
			Stderr:        &stderr,
		})
		root.SetIn(strings.NewReader(guidedProfileAnswers(
			dataDirectory, "https://mail-address.guided.invalid/allocate", "yes",
		)))
		root.SetArgs([]string{"profile", "create", "--name", "guided-scheduled"})
		if err := root.ExecuteContext(context.Background()); err != nil {
			t.Fatalf("execute guided profile create attempt %d: %v stderr=%s", attempt+1, err, stderr.String())
		}
		var result profileResult
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
			t.Fatalf("decode guided profile result attempt %d: %v output=%s", attempt+1, err, stdout.String())
		}
		if revisionID == "" {
			revisionID = result.RevisionID
		} else if result.RevisionID != revisionID {
			t.Fatalf("repeat guided profile revision=%q want %q", result.RevisionID, revisionID)
		}
	}

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open scheduled guided profile database: %v", err)
	}
	defer databaseHandle.Close()
	var count int
	if err := databaseHandle.QueryRow(`
		SELECT COUNT(*)
		FROM schedules
		WHERE profile_revision_id = ?
		  AND target_id = 'site-guided'
		  AND protocol = 'mail-register'
		  AND job_type = 'site.register'
		  AND policy = 'manual'
		  AND config_json = '{}'`, revisionID).Scan(&count); err != nil {
		t.Fatalf("count guided manual schedules: %v", err)
	}
	if count != 1 {
		t.Fatalf("guided manual schedule count=%d want 1", count)
	}
	run := executeCLI(t, dataDirectory, "run", "--profile", "guided-scheduled")
	var created runResult
	if err := json.Unmarshal(run.stdout, &created); err != nil {
		t.Fatalf("decode guided profile run: %v output=%s", err, run.stdout)
	}
	if created.JobType != "site.register" || created.Protocol != "mail-register" {
		t.Fatalf("guided profile run=%#v", created)
	}
	var resolvedConfig string
	if err := databaseHandle.QueryRow(
		"SELECT resolved_config_json FROM jobs WHERE id = ?", created.ID,
	).Scan(&resolvedConfig); err != nil {
		t.Fatalf("load guided run snapshot: %v", err)
	}
	if !strings.Contains(resolvedConfig, `"targetId":"site-guided"`) {
		t.Fatalf("guided run did not infer its sole site target: %s", resolvedConfig)
	}
}

func TestGuidedGitHubProfileInstallsIndependentStockSchedule(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(githubStockGuidedProfileAnswers(dataDirectory, "yes")))
	root.SetArgs([]string{"profile", "create", "--name", "guided-github-stock"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("execute GitHub stock guided profile create: %v stderr=%s", err, stderr.String())
	}
	var result profileResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode GitHub stock guided result: %v output=%s", err, stdout.String())
	}

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open GitHub stock guided database: %v", err)
	}
	defer databaseHandle.Close()
	rows, err := databaseHandle.Query(`
		SELECT target_id, job_type, policy, config_json
		FROM schedules
		WHERE profile_revision_id = ?
		ORDER BY target_id`, result.RevisionID)
	if err != nil {
		t.Fatalf("query GitHub stock guided schedules: %v", err)
	}
	defer rows.Close()
	type storedSchedule struct {
		targetID, jobType, policy, configJSON string
	}
	var schedules []storedSchedule
	for rows.Next() {
		var stored storedSchedule
		if err := rows.Scan(&stored.targetID, &stored.jobType, &stored.policy, &stored.configJSON); err != nil {
			t.Fatalf("scan GitHub stock guided schedule: %v", err)
		}
		schedules = append(schedules, stored)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate GitHub stock guided schedules: %v", err)
	}
	if len(schedules) != 2 {
		t.Fatalf("GitHub stock guided schedules=%#v", schedules)
	}
	stock, acquisition := schedules[0], schedules[1]
	if stock.targetID != "github-session-stock" ||
		stock.jobType != "github.session.produce" ||
		stock.policy != "pool-demand" {
		t.Fatalf("GitHub stock persisted schedule=%#v", stock)
	}
	var stockConfig scheduler.PoolDemandConfig
	if err := json.Unmarshal([]byte(stock.configJSON), &stockConfig); err != nil {
		t.Fatalf("decode GitHub stock persisted config: %v", err)
	}
	if stockConfig.InventoryTargetID != "" ||
		stockConfig.MinimumUsable != 3 ||
		stockConfig.Target != 3 ||
		stockConfig.Lookahead != 2*time.Minute ||
		stockConfig.BurstCap != 2 ||
		stockConfig.SnapshotWindow != 4 ||
		stockConfig.Concurrency != 2 ||
		stockConfig.StockPolicy != scheduler.StockPolicyAutomatic {
		t.Fatalf("GitHub stock persisted config=%#v", stockConfig)
	}
	if acquisition.targetID != "site-guided" ||
		acquisition.jobType != "site.oauth.consume" ||
		acquisition.policy != "manual" ||
		acquisition.configJSON != "{}" {
		t.Fatalf("GitHub acquisition persisted schedule=%#v", acquisition)
	}
	profile := replayProfileConfig(t, dataDirectory, result.RevisionID)
	githubSession, ok := profile["githubSession"].(map[string]any)
	if !ok ||
		githubSession["mode"] != "live" ||
		githubSession["sourceIdentityRef"] != "identity-guided" ||
		githubSession["username"] != "guided-user" ||
		githubSession["emailSecretRef"] != "env://GUIDED_GITHUB_EMAIL" ||
		githubSession["passwordSecretRef"] != "env://GUIDED_GITHUB_PASSWORD" ||
		githubSession["mailboxResourceId"] != "mailbox-guided" {
		t.Fatalf("guided GitHub session config=%#v", githubSession)
	}
	otp, ok := githubSession["otp"].(map[string]any)
	if !ok || otp["providerTask"] != "mail.otp.poll" {
		t.Fatalf("guided GitHub OTP config=%#v", otp)
	}
	browser, ok := githubSession["browser"].(map[string]any)
	if !ok || browser["headless"] != true || browser["proxyPolicy"] != "direct" {
		t.Fatalf("guided GitHub browser config=%#v", browser)
	}
	for _, field := range []string{
		"locale", "timezoneId", "proxyProviderId", "proxyResourceId", "proxySecretRef", "proxyTags",
	} {
		if _, exists := browser[field]; exists {
			t.Fatalf("optional GitHub browser field %q was persisted: %#v", field, browser)
		}
	}
	run := executeCLI(t, dataDirectory, "run", "--profile", "guided-github-stock")
	var created runResult
	if err := json.Unmarshal(run.stdout, &created); err != nil {
		t.Fatalf("decode guided GitHub run: %v output=%s", err, run.stdout)
	}
	if created.JobType != "site.oauth.consume" || created.Protocol != "gh-session" {
		t.Fatalf("guided GitHub default run selected stock production: %#v", created)
	}
}

func TestResolveRunDefaultsRequiresTargetForMultipleGuidedSites(t *testing.T) {
	config := map[string]any{
		"protocol": "mail-register",
		"triggers": map[string]any{"mode": "immediate"},
		"sites":    map[string]any{"selected": []any{"site-a", "site-b"}},
	}
	if _, _, err := resolveRunDefaults("profile-multiple-sites", config, "", ""); err == nil {
		t.Fatal("multiple-site guided run inferred an arbitrary target")
	}
	target, jobType, err := resolveRunDefaults(
		"profile-multiple-sites", config, "site-b", "",
	)
	if err != nil {
		t.Fatalf("infer guided job type from explicit target: %v", err)
	}
	if target != "site-b" || jobType != "site.register" {
		t.Fatalf("guided explicit target defaults=%q/%q", target, jobType)
	}
}

func TestProfileWizardRejectsInvalidScheduleBeforePersistingRevision(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	answers := strings.Join([]string{
		"mail-register",
		"mail-address-guided",
		"mail-message-guided",
		`["site-guided"]`,
		`["sink-guided"]`,
		"random-window",
		"https://mail-address.guided.invalid/allocate",
		"env://GUIDED_MAIL_TOKEN",
		"https://mail-message.guided.invalid/messages",
		"guided-{site}",
		filepath.Join(dataDirectory, "guided-records"),
		"guided-key",
		"1",
		"120",
		"60",
		"",
		"22:00",
		"UTC",
		"yes",
	}, "\n") + "\n"
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(answers))
	root.SetArgs([]string{"profile", "create", "--name", "guided-invalid-schedule"})
	err := root.ExecuteContext(context.Background())
	if err == nil || !strings.Contains(err.Error(), "quiet-hours start, end, and timezone") {
		t.Fatalf("invalid guided schedule error=%v stderr=%s", err, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("invalid guided schedule wrote success output: %s", stdout.String())
	}

	databaseHandle, openErr := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if openErr != nil {
		t.Fatalf("open invalid schedule database: %v", openErr)
	}
	defer databaseHandle.Close()
	var revisionCount, scheduleCount int
	if err := databaseHandle.QueryRow(`
		SELECT COUNT(*)
		FROM profile_revisions
		WHERE profile_name = 'guided-invalid-schedule'`).Scan(&revisionCount); err != nil {
		t.Fatalf("count invalid schedule revisions: %v", err)
	}
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM schedules").Scan(&scheduleCount); err != nil {
		t.Fatalf("count invalid guided schedules: %v", err)
	}
	if revisionCount != 0 || scheduleCount != 0 {
		t.Fatalf(
			"invalid guided schedule persisted revisions=%d schedules=%d",
			revisionCount,
			scheduleCount,
		)
	}
}

func TestProfileWizardScheduleInstallRollsBackAsOneBatch(t *testing.T) {
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open atomic schedule database: %v", err)
	}
	defer databaseHandle.Close()
	values := map[string]any{
		"protocol": "mail-register",
		"sites": map[string]any{
			"selected": []any{"site-a", "site-b"},
		},
		"triggers": map[string]any{"mode": "immediate"},
	}
	service := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{},
	)
	if _, err := databaseHandle.Exec(`
		CREATE TRIGGER fail_second_guided_schedule
		BEFORE INSERT ON schedules
		WHEN NEW.target_id = 'site-b'
		BEGIN
			SELECT RAISE(ABORT, 'fixture second schedule failure');
		END`); err != nil {
		t.Fatalf("install atomic schedule failure trigger: %v", err)
	}
	committer := profileWizardCommitter{
		service:       service,
		schedules:     scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{}),
		profileName:   "guided-atomic-schedules",
		schemaVersion: "v1",
	}
	if _, err := committer.Commit(context.Background(), values); err == nil ||
		!strings.Contains(err.Error(), "fixture second schedule failure") {
		t.Fatalf("atomic schedule commit error=%v", err)
	}
	var scheduleCount, revisionCount int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM schedules").Scan(&scheduleCount); err != nil {
		t.Fatalf("count schedules after atomic failure: %v", err)
	}
	if err := databaseHandle.QueryRow(`
		SELECT COUNT(*)
		FROM profile_revisions
		WHERE profile_name = 'guided-atomic-schedules'`).Scan(&revisionCount); err != nil {
		t.Fatalf("count revisions after atomic failure: %v", err)
	}
	if scheduleCount != 0 || revisionCount != 0 {
		t.Fatalf(
			"failed profile commit persisted revisions=%d schedules=%d",
			revisionCount,
			scheduleCount,
		)
	}
}

func TestProfileWizardRejectsSelectedManifestSchemaViolationBeforeCommit(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(guidedProfileAnswers(dataDirectory, "not-a-url", "yes")))
	root.SetArgs([]string{"profile", "create", "--name", "guided-invalid"})
	err := root.ExecuteContext(context.Background())
	if err == nil || !strings.Contains(err.Error(), "mail.address") {
		t.Fatalf("guided schema violation error=%v stderr=%s", err, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("guided schema violation wrote success output: %s", stdout.String())
	}
	databaseHandle, openErr := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if openErr != nil {
		t.Fatalf("open invalid guided profile database: %v", openErr)
	}
	defer databaseHandle.Close()
	var count int
	if queryErr := databaseHandle.QueryRow(`
		SELECT COUNT(*) FROM profile_revisions WHERE profile_name = 'guided-invalid'`,
	).Scan(&count); queryErr != nil {
		t.Fatalf("count invalid guided revisions: %v", queryErr)
	}
	if count != 0 {
		t.Fatalf("schema-invalid guided profile committed %d revisions", count)
	}
}

func TestProfileWizardDeclineLeavesNoRevisionOrSecretOutput(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(guidedProfileAnswers(
		dataDirectory, "https://mail-address.guided.invalid/allocate", "no",
	)))
	root.SetArgs([]string{"profile", "create", "--name", "guided-declined"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("decline guided profile: %v stderr=%s", err, stderr.String())
	}
	var result profileWizardCancelledResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode declined guided result: %v output=%s", err, stdout.String())
	}
	if result.Confirmed || result.ChangeCount == 0 {
		t.Fatalf("declined guided result=%#v", result)
	}
	for _, output := range []string{stdout.String(), stderr.String()} {
		if strings.Contains(output, "GUIDED_MAIL_TOKEN") {
			t.Fatalf("declined guided output leaked secret reference: %s", output)
		}
	}
	if !strings.Contains(stderr.String(), "env://#") {
		t.Fatalf("declined guided diff omitted redacted secret fingerprint: %s", stderr.String())
	}
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open declined guided profile database: %v", err)
	}
	defer databaseHandle.Close()
	var count int
	if err := databaseHandle.QueryRow(`
		SELECT COUNT(*) FROM profile_revisions WHERE profile_name = 'guided-declined'`,
	).Scan(&count); err != nil {
		t.Fatalf("count declined guided revisions: %v", err)
	}
	if count != 0 {
		t.Fatalf("declined guided profile committed %d revisions", count)
	}
}

func TestProfileWizardDiscoversSub2APIGroupAfterConnectionAnswers(t *testing.T) {
	const adminValue = "FIXTURE_GUIDED_PANEL_ADMIN_VALUE"
	requestCount := 0
	panel := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requestCount++
		if request.Method != http.MethodGet || request.URL.Path != "/api/v1/admin/groups" ||
			request.URL.Query().Get("page_size") != "50" {
			t.Errorf("group discovery request=%s %s", request.Method, request.URL.String())
		}
		if got := request.Header.Get("x-api-key"); got != adminValue {
			t.Errorf("group discovery x-api-key=%q", got)
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"data":{"items":[{"id":"group-live","name":"Live Team"}]}}`))
	}))
	defer panel.Close()

	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)
	installCatalogConnector(t, dataDirectory, "sink-sub2api", "sink")
	secretPath := filepath.Join(t.TempDir(), "panel-admin")
	if err := os.WriteFile(secretPath, []byte(adminValue), 0o600); err != nil {
		t.Fatalf("write guided panel secret: %v", err)
	}
	adminReference := "file://" + filepath.ToSlash(secretPath)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(sub2APIGuidedProfileAnswers(
		adminReference, panel.URL, "group-live", "yes",
	)))
	root.SetArgs([]string{"profile", "create", "--name", "guided-sub2api"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("execute Sub2API guided profile create: %v stderr=%s", err, stderr.String())
	}
	if requestCount != 1 {
		t.Fatalf("Sub2API group discovery requests=%d", requestCount)
	}
	for _, output := range []string{stdout.String(), stderr.String()} {
		if strings.Contains(output, adminValue) || strings.Contains(output, adminReference) {
			t.Fatalf("Sub2API guided output leaked admin material: %s", output)
		}
	}
	if !strings.Contains(stderr.String(), "group-live") ||
		!strings.Contains(stderr.String(), "Live Team") ||
		!strings.Contains(stderr.String(), "file://#") {
		t.Fatalf("Sub2API guided diff omitted live/redacted evidence: %s", stderr.String())
	}

	var result profileResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode Sub2API guided result: %v output=%s", err, stdout.String())
	}
	config := replayProfileConfig(t, dataDirectory, result.RevisionID)
	got, exists := keyconfig.Lookup(config, "sinks.sink-sub2api.destination_group")
	if !exists || got != "group-live" {
		t.Fatalf("persisted Sub2API destination group=%#v exists=%t", got, exists)
	}
}

func TestProfileWizardRejectsSub2APIGroupDiscoveryRedirectWithoutPersisting(t *testing.T) {
	redirectedRequests := 0
	target := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		redirectedRequests++
		writer.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	sourceRequests := 0
	source := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		sourceRequests++
		http.Redirect(writer, request, target.URL+"/captured", http.StatusTemporaryRedirect)
	}))
	defer source.Close()

	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)
	installCatalogConnector(t, dataDirectory, "sink-sub2api", "sink")
	secretPath := filepath.Join(t.TempDir(), "redirect-admin")
	if err := os.WriteFile(secretPath, []byte("FIXTURE_REDIRECT_ADMIN_VALUE"), 0o600); err != nil {
		t.Fatalf("write redirect panel secret: %v", err)
	}

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(sub2APIGuidedProfileAnswers(
		"file://"+filepath.ToSlash(secretPath),
		source.URL,
		"group-never-used",
		"yes",
	)))
	root.SetArgs([]string{"profile", "create", "--name", "guided-redirect"})
	err := root.ExecuteContext(context.Background())
	if err == nil {
		t.Fatal("guided Sub2API option discovery accepted a redirect")
	}
	if sourceRequests != 1 || redirectedRequests != 0 {
		t.Fatalf("redirect source requests=%d target requests=%d", sourceRequests, redirectedRequests)
	}
	if stdout.Len() != 0 {
		t.Fatalf("redirect failure wrote success output: %s", stdout.String())
	}
	assertProfileRevisionCount(t, dataDirectory, "guided-redirect", 0)
}

func TestProfileWizardDiscoversAuthenticatedSiteGroupsAndModels(t *testing.T) {
	const (
		sessionValue = "session=FIXTURE_GUIDED_SITE_SESSION_VALUE"
		apiKeyValue  = "FIXTURE_GUIDED_SITE_API_KEY_VALUE"
	)
	requests := make([]string, 0, 2)
	var site *httptest.Server
	site = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests = append(requests, request.URL.RequestURI())
		writer.Header().Set("content-type", "application/json")
		switch request.URL.RequestURI() {
		case "/api/user/self/groups":
			if request.Method != http.MethodGet || request.Header.Get("Cookie") != sessionValue ||
				request.Header.Get("new-api-user") != "42" || request.Header.Get("Origin") != site.URL ||
				request.Header.Get("Referer") != site.URL+"/keys" {
				t.Errorf("guided site group request headers=%#v", request.Header)
			}
			_, _ = writer.Write([]byte(`{"success":true,"data":{"group-live":{"desc":"Live Group"}}}`))
		case "/v1/models":
			if request.Method != http.MethodGet || request.Header.Get("Authorization") != "Bearer "+apiKeyValue {
				t.Errorf("guided site model request headers=%#v", request.Header)
			}
			_, _ = writer.Write([]byte(`{"object":"list","data":[{"id":"model-live","name":"Live Model"}]}`))
		default:
			t.Errorf("unexpected guided site request %s", request.URL.RequestURI())
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer site.Close()

	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)
	installCatalogSiteAt(t, dataDirectory, "fixture-site", site.URL)
	secretDirectory := t.TempDir()
	sessionReference := writeProfileSecret(t, secretDirectory, "site-session", sessionValue)
	apiKeyReference := writeProfileSecret(t, secretDirectory, "site-api-key", apiKeyValue)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(siteOptionGuidedProfileAnswers(
		dataDirectory, apiKeyReference, sessionReference, "group-live", "model-live", "yes",
	)))
	root.SetArgs([]string{"profile", "create", "--name", "guided-site-options"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("execute guided site option profile: %v stderr=%s", err, stderr.String())
	}
	if !reflect.DeepEqual(requests, []string{"/api/user/self/groups", "/v1/models"}) {
		t.Fatalf("guided site option requests=%#v", requests)
	}
	for _, output := range []string{stdout.String(), stderr.String()} {
		for _, forbidden := range []string{
			sessionValue, apiKeyValue, sessionReference, apiKeyReference,
		} {
			if strings.Contains(output, forbidden) {
				t.Fatalf("guided site option output leaked authentication material: %s", output)
			}
		}
	}
	for _, expected := range []string{
		"group-live", "Live Group", "model-live", "Live Model", "file://#",
	} {
		if !strings.Contains(stderr.String(), expected) {
			t.Fatalf("guided site option diff omitted %q: %s", expected, stderr.String())
		}
	}

	var result profileResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode guided site option result: %v output=%s", err, stdout.String())
	}
	config := replayProfileConfig(t, dataDirectory, result.RevisionID)
	for path, want := range map[string]any{
		"sites.fixture-site.discovery.api_key_ref": apiKeyReference,
		"sites.fixture-site.discovery.session_ref": sessionReference,
		"sites.fixture-site.discovery.user_id":     "42",
		"sites.fixture-site.group":                 "group-live",
	} {
		got, exists := keyconfig.Lookup(config, path)
		if !exists || got != want {
			t.Errorf("guided site option config %s=%#v exists=%t want %#v", path, got, exists, want)
		}
	}
	for path, want := range map[string][]string{
		"sites.fixture-site.selected_groups": {"group-live"},
		"sites.fixture-site.models":          {"model-live"},
	} {
		got, exists := keyconfig.Lookup(config, path)
		if !exists || !equalStringValues(got, want) {
			t.Errorf("guided site option config %s=%#v exists=%t want %#v", path, got, exists, want)
		}
	}
	if strings.Contains(toCanonicalJSON(t, config), sessionValue) ||
		strings.Contains(toCanonicalJSON(t, config), apiKeyValue) {
		t.Fatalf("guided site option profile persisted resolved authentication: %#v", config)
	}
}

func TestProfileWizardRejectsSiteOptionRedirectWithoutPersisting(t *testing.T) {
	redirectedRequests := 0
	target := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		redirectedRequests++
		if request.Header.Get("Cookie") != "" || request.Header.Get("Authorization") != "" ||
			request.Header.Get("new-api-user") != "" {
			t.Errorf("site redirect target received authentication headers")
		}
		writer.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	sourceRequests := 0
	source := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		sourceRequests++
		http.Redirect(writer, request, target.URL+"/captured", http.StatusTemporaryRedirect)
	}))
	defer source.Close()

	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)
	installCatalogSiteAt(t, dataDirectory, "fixture-site", source.URL)
	secretDirectory := t.TempDir()
	sessionReference := writeProfileSecret(
		t, secretDirectory, "redirect-site-session", "session=FIXTURE_REDIRECT_SITE_SESSION",
	)
	apiKeyReference := writeProfileSecret(
		t, secretDirectory, "redirect-site-api-key", "FIXTURE_REDIRECT_SITE_API_KEY",
	)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(siteOptionGuidedProfileAnswers(
		dataDirectory, apiKeyReference, sessionReference, "group-never-used", "model-never-used", "yes",
	)))
	root.SetArgs([]string{"profile", "create", "--name", "guided-site-redirect"})
	if err := root.ExecuteContext(context.Background()); err == nil {
		t.Fatal("guided site option discovery accepted a redirect")
	}
	if sourceRequests != 1 || redirectedRequests != 0 {
		t.Fatalf("site redirect source requests=%d target requests=%d", sourceRequests, redirectedRequests)
	}
	if stdout.Len() != 0 {
		t.Fatalf("site redirect failure wrote success output: %s", stdout.String())
	}
	assertProfileRevisionCount(t, dataDirectory, "guided-site-redirect", 0)
}

func installGuidedProfileFixtures(t *testing.T, dataDirectory string) {
	t.Helper()
	for _, fixture := range []struct {
		kind     string
		manifest string
	}{
		{kind: "mail-address", manifest: guidedConnectorManifest(
			"mail-address-guided", "mail-address", `{
			  "type":"object",
			  "required":["endpoint","token_ref"],
			  "properties":{
			    "endpoint":{"type":"string","format":"uri","x-keypool-ui":{"label":"Allocation endpoint"}},
			    "token_ref":{"type":"string","x-keypool-ui":{"label":"Allocation token","secret":true}}
			  }
		}`, []string{"/token_ref"}),
		},
		{kind: "mail-message", manifest: guidedConnectorManifest(
			"mail-message-guided", "mail-message", `{
			  "type":"object",
			  "required":["endpoint"],
			  "properties":{
			    "endpoint":{"type":"string","x-keypool-ui":{"label":"Message endpoint"}}
			  }
		}`, nil),
		},
		{kind: "sink", manifest: guidedConnectorManifest(
			"sink-guided", "sink", `{
			  "type":"object",
			  "required":["directory"],
			  "properties":{
			    "directory":{"type":"string","x-keypool-ui":{"label":"Record directory"}}
			  }
		}`, nil),
		},
	} {
		executeCLI(t, dataDirectory,
			"connector", "add", fixture.kind, "--manifest-json", fixture.manifest,
		)
	}
	executeCLI(t, dataDirectory,
		"site", "add", "https://site-guided.invalid",
		"--manifest-json", `{
		  "schemaVersion":"v1",
		  "siteId":"site-guided",
		  "version":"1.0.0",
		  "origins":{"site":"https://site-guided.invalid","api":"https://api.site-guided.invalid"},
		  "panelFamily":"new-api",
		  "registration":{"available":true},
		  "authMethods":["password","email-otp"],
		  "otp":{"required":true,"stage":"register","addressSourceCapabilities":["allocation-api"],"messageSourceCapabilities":["mail-api"],"senderDomains":[],"subjectTerms":[]},
		  "challenges":[],
		  "endpoints":{},
		  "keyOptions":{"type":"object","properties":{"name":{"type":"string","x-keypool-ui":{"label":"Key name","unsetAllowed":true}}}},
		  "probes":{"groups":false,"models":false,"balance":false,"keyHealth":false},
		  "evidence":[{"source":"generated-artifact","reference":"guided fixture"}]
		}`,
	)
}

func guidedConnectorManifest(id, kind, schema string, secretFields []string) string {
	if secretFields == nil {
		secretFields = []string{}
	}
	secretsJSON, _ := json.Marshal(secretFields)
	implementation := `{"type":"go"}`
	if kind == "sink" {
		implementation = `{"type":"go","driver":"local"}`
	}
	return `{
	  "schemaVersion":"v1",
	  "connectorId":` + quoted(id) + `,
	  "kind":` + quoted(kind) + `,
	  "version":"1.0.0",
	  "implementation":` + implementation + `,
	  "capabilities":[` + quoted(kind+".health") + `],
	  "configSchema":` + schema + `,
	  "secretFields":` + string(secretsJSON) + `,
	  "healthCheck":{"taskType":` + quoted(kind+".health") + `,"timeoutMs":5000}
	}`
}

func installCatalogConnector(t *testing.T, dataDirectory, id, kind string) {
	t.Helper()
	manifest, err := catalogdata.Connector(id)
	if err != nil {
		t.Fatalf("load catalog connector %q: %v", id, err)
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode catalog connector %q: %v", id, err)
	}
	executeCLI(t, dataDirectory,
		"connector", "add", kind, "--manifest-json", string(encoded),
	)
}

func installCatalogSiteAt(t *testing.T, dataDirectory, id, baseURL string) {
	t.Helper()
	manifest, err := catalogdata.Site(id)
	if err != nil {
		t.Fatalf("load catalog site %q: %v", id, err)
	}
	origins := manifest["origins"].(map[string]any)
	origins["site"] = baseURL
	origins["api"] = baseURL
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode catalog site %q: %v", id, err)
	}
	executeCLI(t, dataDirectory,
		"site", "add", baseURL, "--manifest-json", string(encoded),
	)
}

func writeProfileSecret(t *testing.T, directory, name, value string) string {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
		t.Fatalf("write profile secret %s: %v", name, err)
	}
	return "file://" + filepath.ToSlash(path)
}

func guidedProfileAnswers(dataDirectory, allocationEndpoint, confirmation string) string {
	return strings.Join([]string{
		"mail-register",
		"mail-address-guided",
		"mail-message-guided",
		`["site-guided"]`,
		`["sink-guided"]`,
		"immediate",
		allocationEndpoint,
		"env://GUIDED_MAIL_TOKEN",
		"https://mail-message.guided.invalid/messages",
		"guided-{site}",
		filepath.Join(dataDirectory, "guided-records"),
		"guided-key",
		confirmation,
	}, "\n") + "\n"
}

func githubStockGuidedProfileAnswers(dataDirectory, confirmation string) string {
	return strings.Join([]string{
		"gh-session",
		"mail-address-guided",
		"mail-message-guided",
		`["site-guided"]`,
		`["sink-guided"]`,
		"immediate",
		"true",
		"",
		"direct",
		"",
		"",
		"",
		"",
		"",
		"env://GUIDED_GITHUB_EMAIL",
		"mailbox-guided",
		"live",
		"mail.otp.poll",
		"env://GUIDED_GITHUB_PASSWORD",
		"identity-guided",
		"guided-user",
		"2",
		"2",
		"true",
		"120",
		"90",
		"30",
		"",
		"",
		"",
		"4",
		"3",
		"pool-demand",
		"https://mail-address.guided.invalid/allocate",
		"env://GUIDED_MAIL_TOKEN",
		"https://mail-message.guided.invalid/messages",
		"guided-{site}",
		filepath.Join(dataDirectory, "guided-records"),
		"guided-key",
		confirmation,
	}, "\n") + "\n"
}

func sub2APIGuidedProfileAnswers(
	adminReference,
	baseURL,
	destinationGroup,
	confirmation string,
) string {
	return strings.Join([]string{
		"mail-register",
		"mail-address-guided",
		"mail-message-guided",
		`["site-guided"]`,
		`["sink-sub2api"]`,
		"immediate",
		"https://mail-address.guided.invalid/allocate",
		"env://GUIDED_MAIL_TOKEN",
		"https://mail-message.guided.invalid/messages",
		"guided-{site}",
		adminReference,
		baseURL,
		"",
		destinationGroup,
		"",
		"",
		"guided-panel-{site}",
		"",
		"",
		"",
		"",
		"openai",
		"guided-key",
		confirmation,
	}, "\n") + "\n"
}

func siteOptionGuidedProfileAnswers(
	dataDirectory,
	apiKeyReference,
	sessionReference,
	groupID,
	modelID,
	confirmation string,
) string {
	return strings.Join([]string{
		"mail-register",
		"mail-address-guided",
		"mail-message-guided",
		`["fixture-site"]`,
		`["sink-guided"]`,
		"immediate",
		"https://mail-address.guided.invalid/allocate",
		"env://GUIDED_MAIL_TOKEN",
		"https://mail-message.guided.invalid/messages",
		"guided-{site}",
		filepath.Join(dataDirectory, "guided-records"),
		apiKeyReference,
		sessionReference,
		"42",
		"",
		groupID,
		`["` + modelID + `"]`,
		"guided-site-key",
		"",
		`["` + groupID + `"]`,
		"",
		confirmation,
	}, "\n") + "\n"
}

func replayProfileConfig(t *testing.T, dataDirectory, revisionID string) map[string]any {
	t.Helper()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open guided profile database: %v", err)
	}
	defer databaseHandle.Close()
	snapshot, err := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{},
	).Replay(context.Background(), revisionID, "v1")
	if err != nil {
		t.Fatalf("replay guided profile: %v", err)
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(snapshot.ConfigJSON), &config); err != nil {
		t.Fatalf("decode guided profile config: %v", err)
	}
	return config
}

func assertProfileRevisionCount(t *testing.T, dataDirectory, profileName string, want int) {
	t.Helper()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open profile database: %v", err)
	}
	defer databaseHandle.Close()
	var count int
	if err := databaseHandle.QueryRowContext(
		context.Background(),
		`SELECT COUNT(*) FROM profile_revisions WHERE profile_name = ?`,
		profileName,
	).Scan(&count); err != nil {
		t.Fatalf("count profile revisions: %v", err)
	}
	if count != want {
		t.Fatalf("profile %q revision count=%d want %d", profileName, count, want)
	}
}

func quoted(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func equalStringValues(value any, want []string) bool {
	values, ok := value.([]any)
	if !ok || len(values) != len(want) {
		return false
	}
	for index, item := range values {
		if item != want[index] {
			return false
		}
	}
	return true
}

func toCanonicalJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode canonical test JSON: %v", err)
	}
	return string(encoded)
}
