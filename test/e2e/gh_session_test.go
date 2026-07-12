package e2e_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/daemon"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/pipeline"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestGitHubSessionProductionAndOAuthConsumptionRemainIndependent(t *testing.T) {
	root := repositoryRoot(t)
	if _, err := os.Stat(filepath.Join(root, "workers", "github-node", "src", "worker.js")); err != nil {
		t.Fatalf("GitHub worker is unavailable: %v", err)
	}
	email := "fixture.identity@example.invalid"
	password := "fixture-password-value"
	otp := "fixture-otp-value"
	upstreamKey := "fixture-upstream-default-value"
	t.Setenv("KEYPOOL_E2E_GITHUB_EMAIL", email)
	t.Setenv("KEYPOOL_E2E_GITHUB_PASSWORD", password)
	t.Setenv("KEYPOOL_E2E_GITHUB_OTP", otp)
	t.Setenv("KEYPOOL_E2E_OAUTH_DEFAULT_KEY", upstreamKey)

	clock := &e2eClock{current: time.Now().UTC()}
	databasePath := filepath.Join(t.TempDir(), "gh-session.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open gh-session database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	seedRegistry(t, databaseHandle, clock.Now(), "fixture-site", "sink-github-e2e")

	profileService := profiles.NewService(
		profiles.NewRepository(databaseHandle),
		profiles.ServiceOptions{Now: clock.Now},
	)
	productionRevision, err := profileService.CreateRevision(context.Background(), "github-production-e2e", "v1", map[string]any{
		"protocol": "gh-session",
		"githubSession": map[string]any{
			"mode":                "fixture",
			"sessionId":           "github-session-fixture",
			"sourceIdentityRef":   "identity-github-e2e",
			"emailSecretRef":      "env://KEYPOOL_E2E_GITHUB_EMAIL",
			"passwordSecretRef":   "env://KEYPOOL_E2E_GITHUB_PASSWORD",
			"otpSecretRef":        "env://KEYPOOL_E2E_GITHUB_OTP",
			"lifecycleFixtureRef": "github-node/github-lifecycle.json",
		},
	})
	if err != nil {
		t.Fatalf("create immutable GitHub production profile: %v", err)
	}
	oauthRevision, err := profileService.CreateRevision(context.Background(), "github-oauth-e2e", "v1", map[string]any{
		"protocol": "gh-session",
		"githubSession": map[string]any{
			"mode":             "fixture",
			"oauthFixtureRef":  "github-node/oauth-consume.json",
			"selectedGroupIds": []any{"group-default"},
			"keySecretRefs": map[string]any{
				"fixture.key.group-default": "env://KEYPOOL_E2E_OAUTH_DEFAULT_KEY",
			},
			"connectorVersions": map[string]any{"github-node": "0.2.0"},
			"sinkId":            "sink-github-e2e",
			"sinkMapping":       map[string]any{"mode": "openai", "groups": []any{"group-default"}},
		},
	})
	if err != nil {
		t.Fatalf("create immutable GitHub OAuth profile: %v", err)
	}
	triggerService := scheduler.NewTriggerService(
		databaseHandle,
		scheduler.TriggerServiceOptions{Now: clock.Now},
	)
	production, err := triggerService.Trigger(context.Background(), scheduler.TriggerRequest{
		ProfileRevisionID: productionRevision.ID,
		TargetID:          "github-session-stock",
		Protocol:          "gh-session",
		JobType:           "github.session.produce",
		TriggerKey:        "github-production-e2e-trigger",
		Source:            "manual-cli",
	})
	if err != nil {
		t.Fatalf("trigger GitHub session production: %v", err)
	}
	nodeProcess := workers.ProcessSpec{
		Command:   "node",
		Arguments: []string{filepath.Join(root, "workers", "github-node", "src", "worker.js")},
		Directory: root,
	}
	acquisition, err := pipeline.NewRunner(databaseHandle, pipeline.Options{
		Supervisor: workers.NewSupervisor(workers.SupervisorOptions{
			Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
		}),
		GitHubWorker: nodeProcess,
		RunRoot:      filepath.Join(filepath.Dir(databasePath), "runs"),
		FixtureRoot:  filepath.Join(root, "testdata", "fixtures"),
		Now:          clock.Now,
		LeaseTTL:     5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("create GitHub pipeline runner: %v", err)
	}
	controller := daemon.New(databaseHandle, daemon.Options{Runner: acquisition, Now: clock.Now})
	if err := controller.RunJob(context.Background(), production.JobID); err != nil {
		t.Fatalf("run GitHub session production: %v", err)
	}
	assertJobState(t, databaseHandle, production.JobID, workflow.StateSucceeded)
	assertTableCount(t, databaseHandle, "resources", 1)
	assertTableCount(t, databaseHandle, "credentials", 0)

	inventory := scheduler.NewPersistentInventory(
		databaseHandle,
		scheduler.PersistentInventoryOptions{Now: clock.Now},
	)
	schedulerRunner := scheduler.NewRunner(databaseHandle, scheduler.RunnerOptions{
		Now:       clock.Now,
		Triggerer: triggerService,
		Inventory: inventory,
	})
	if _, err := schedulerRunner.Install(context.Background(), scheduler.ScheduleDefinition{
		ID:                "schedule-github-e2e-stock",
		ProfileRevisionID: productionRevision.ID,
		TargetID:          "github-session-stock",
		Protocol:          "gh-session",
		JobType:           "github.session.produce",
		Policy:            scheduler.PolicyPoolDemand,
		Config: scheduler.PoolDemandConfig{
			MinimumUsable:  1,
			Target:         1,
			Lookahead:      0,
			BurstCap:       1,
			SnapshotWindow: 2,
			Concurrency:    1,
			StockPolicy:    scheduler.StockPolicyAutomatic,
		},
	}); err != nil {
		t.Fatalf("install GitHub stock schedule: %v", err)
	}
	decisions, err := schedulerRunner.RunCycle(context.Background())
	if err != nil {
		t.Fatalf("evaluate GitHub stock after production: %v", err)
	}
	if len(decisions) != 1 || decisions[0].Kind != scheduler.DecisionIdleInventory {
		t.Fatalf("GitHub stock decision=%#v want idle inventory", decisions)
	}

	oauth, err := triggerService.Trigger(context.Background(), scheduler.TriggerRequest{
		ProfileRevisionID: oauthRevision.ID,
		TargetID:          "fixture-site",
		Protocol:          "gh-session",
		JobType:           "site.oauth.consume",
		TriggerKey:        "github-oauth-e2e-trigger",
		Source:            "manual-cli",
	})
	if err != nil {
		t.Fatalf("trigger OAuth consumption: %v", err)
	}
	sink := &retrySink{}
	oauthController := daemon.New(databaseHandle, daemon.Options{
		Runner:       acquisition,
		SinkResolver: sinkResolver{"sink-github-e2e": sink},
		Now:          clock.Now,
	})
	if err := oauthController.RunJob(context.Background(), oauth.JobID); err != nil {
		t.Fatalf("run OAuth session consumption: %v", err)
	}
	assertJobState(t, databaseHandle, oauth.JobID, workflow.StateSucceeded)
	assertTableCount(t, databaseHandle, "resources", 1)
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)
	if sink.UpsertCalls() != 1 {
		t.Fatalf("OAuth sink upserts=%d want 1", sink.UpsertCalls())
	}

	var resourceState, resourceData, sourceJobID, credentialProtocol, payloadJSON string
	if err := databaseHandle.QueryRow(`
		SELECT state, data_json, source_job_id
		FROM resources
		WHERE id = 'github-session-fixture'`,
	).Scan(&resourceState, &resourceData, &sourceJobID); err != nil {
		t.Fatalf("load consumed GitHub resource: %v", err)
	}
	if err := databaseHandle.QueryRow(
		"SELECT protocol, payload_json FROM credentials",
	).Scan(&credentialProtocol, &payloadJSON); err != nil {
		t.Fatalf("load OAuth credential: %v", err)
	}
	if resourceState != "active" ||
		!strings.Contains(resourceData, `"consumedSiteId":"fixture-site"`) ||
		!strings.Contains(resourceData, `"group-default"`) ||
		sourceJobID != production.JobID ||
		credentialProtocol != "gh-session" {
		t.Fatalf(
			"OAuth persisted state=%q data=%s source=%q protocol=%q",
			resourceState,
			resourceData,
			sourceJobID,
			credentialProtocol,
		)
	}
	var activeLeases, productionJobs int
	if err := databaseHandle.QueryRow(
		"SELECT COUNT(*) FROM resource_leases WHERE released_at IS NULL",
	).Scan(&activeLeases); err != nil {
		t.Fatalf("count active OAuth leases: %v", err)
	}
	if err := databaseHandle.QueryRow(
		"SELECT COUNT(*) FROM jobs WHERE job_type = 'github.session.produce'",
	).Scan(&productionJobs); err != nil {
		t.Fatalf("count GitHub production jobs: %v", err)
	}
	if activeLeases != 0 || productionJobs != 1 {
		t.Fatalf("OAuth active leases=%d production jobs=%d", activeLeases, productionJobs)
	}
	var productionConfig, oauthConfig string
	if err := databaseHandle.QueryRow(
		"SELECT config_json FROM profile_revisions WHERE id = ?", productionRevision.ID,
	).Scan(&productionConfig); err != nil {
		t.Fatalf("load GitHub production profile config: %v", err)
	}
	if err := databaseHandle.QueryRow(
		"SELECT config_json FROM profile_revisions WHERE id = ?", oauthRevision.ID,
	).Scan(&oauthConfig); err != nil {
		t.Fatalf("load GitHub OAuth profile config: %v", err)
	}
	for _, forbidden := range []string{
		email,
		password,
		otp,
		upstreamKey,
		"EXAMPLE_GITHUB_COOKIE",
		"github-production-e2e-trigger",
		"github-oauth-e2e-trigger",
	} {
		if strings.Contains(productionConfig+oauthConfig+resourceData+payloadJSON, forbidden) {
			t.Fatalf("persisted GitHub pipeline data contains forbidden value %q", forbidden)
		}
	}

	duplicateProduction, err := triggerService.Trigger(context.Background(), scheduler.TriggerRequest{
		ProfileRevisionID: productionRevision.ID,
		TargetID:          "github-session-stock",
		Protocol:          "gh-session",
		JobType:           "github.session.produce",
		TriggerKey:        "github-production-e2e-duplicate-trigger",
		Source:            "manual-cli",
	})
	if err != nil {
		t.Fatalf("trigger duplicate GitHub session production: %v", err)
	}
	if err := controller.RunJob(context.Background(), duplicateProduction.JobID); err != nil {
		t.Fatalf("record duplicate GitHub session as a job-scoped failure: %v", err)
	}
	assertJobState(t, databaseHandle, duplicateProduction.JobID, workflow.StateFailed)
	assertLatestAttemptFailure(
		t,
		databaseHandle,
		duplicateProduction.JobID,
		workflow.ErrorFatal,
	)
	assertTableCount(t, databaseHandle, "resources", 1)
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)

	duplicateOAuth, err := triggerService.Trigger(context.Background(), scheduler.TriggerRequest{
		ProfileRevisionID: oauthRevision.ID,
		TargetID:          "fixture-site",
		Protocol:          "gh-session",
		JobType:           "site.oauth.consume",
		TriggerKey:        "github-oauth-e2e-duplicate-trigger",
		Source:            "manual-cli",
	})
	if err != nil {
		t.Fatalf("trigger duplicate OAuth consumption: %v", err)
	}
	if err := oauthController.RunJob(context.Background(), duplicateOAuth.JobID); err != nil {
		t.Fatalf("record duplicate OAuth credential as a job-scoped failure: %v", err)
	}
	assertJobState(t, databaseHandle, duplicateOAuth.JobID, workflow.StateFailed)
	assertLatestAttemptFailure(t, databaseHandle, duplicateOAuth.JobID, workflow.ErrorFatal)
	assertTableCount(t, databaseHandle, "resources", 1)
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)
}
