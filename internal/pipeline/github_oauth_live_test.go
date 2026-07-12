package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestLiveOAuthSiteProjectionUsesInstalledManifestAndImmutableProfile(t *testing.T) {
	profileExtra := liveOAuthProfileExtra()
	fixture := newGitHubLivePipelineFixtureWithProfile(
		t, liveGitHubProductionConfig("direct"), profileExtra, nil, nil,
	)
	installLiveOAuthSite(t, fixture, liveOAuthSiteManifest())
	job, _ := fixture.newOAuthJob(t, "f", nil)

	projection, err := fixture.runner.loadLiveOAuthSiteProjection(context.Background(), job)
	if err != nil {
		t.Fatalf("load live OAuth site projection: %v", err)
	}
	if projection.SiteID != "oauth-site" || projection.Version != "1.2.3" ||
		projection.APIBaseURL != "https://api.oauth-site.invalid/v1" ||
		projection.Checkpoint != "sites.oauth-site.selected_groups" {
		t.Fatalf("live OAuth site projection=%#v", projection)
	}
	if len(projection.SelectedGroups) != 2 ||
		projection.SelectedGroups[0].ID != "group-default" ||
		projection.SelectedGroups[0].KeyName != "key-oauth-site-group-default" ||
		projection.SelectedGroups[1].KeyName != "key-oauth-site-group-team" {
		t.Fatalf("live OAuth selected groups=%#v", projection.SelectedGroups)
	}
	if projection.SelectedGroups[0].KeyOptions["unlimited"] != false ||
		projection.SelectedGroups[0].KeyOptions["quota"] != float64(1000) ||
		projection.SelectedGroups[0].KeyOptions["expiresAt"] != int64(1783728000) {
		t.Fatalf("live OAuth key options=%#v", projection.SelectedGroups[0].KeyOptions)
	}
	if _, leaked := projection.Manifest["keyOptions"]; leaked {
		t.Fatalf("worker projection retained profile schema: %#v", projection.Manifest)
	}
	encoded, _ := json.Marshal(projection.Manifest)
	for _, forbidden := range []string{"discovery", "session_ref", "api_key_ref", "evidence"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("worker projection retained %q: %s", forbidden, encoded)
		}
	}
}

func TestLiveOAuthSiteProjectionRejectsUnclosedRegistryBeforeSessionLease(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(map[string]any, map[string]any)
	}{
		{
			name: "unknown adapter",
			mutate: func(manifest, _ map[string]any) {
				manifest["oauthConsumption"].(map[string]any)["adapter"] = "custom-code"
			},
		},
		{
			name: "wrong callback method",
			mutate: func(manifest, _ map[string]any) {
				manifest["endpoints"].(map[string]any)["oauthCallback"].(map[string]any)["method"] = "POST"
			},
		},
		{
			name: "missing reveal template",
			mutate: func(manifest, _ map[string]any) {
				manifest["endpoints"].(map[string]any)["revealKey"].(map[string]any)["path"] = "/api/token/key"
			},
		},
		{
			name: "target not selected",
			mutate: func(_ map[string]any, profile map[string]any) {
				profile["sites"].(map[string]any)["selected"] = []any{"different-site"}
			},
		},
		{
			name: "nondeterministic template",
			mutate: func(_ map[string]any, profile map[string]any) {
				profile["naming"].(map[string]any)["key_template"] = "key-{unknown}"
			},
		},
		{
			name: "noncanonical callback prefix",
			mutate: func(manifest map[string]any, _ map[string]any) {
				manifest["oauthConsumption"].(map[string]any)["callbackPathPrefix"] = "/"
			},
		},
		{
			name: "control-bearing template",
			mutate: func(_ map[string]any, profile map[string]any) {
				profile["naming"].(map[string]any)["key_template"] = "key\t-{group}"
			},
		},
		{
			name: "control-bearing model",
			mutate: func(_ map[string]any, profile map[string]any) {
				configured := profile["sites"].(map[string]any)["oauth-site"].(map[string]any)
				configured["models"] = []any{"model\tbad"}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			profileExtra := liveOAuthProfileExtra()
			manifest := liveOAuthSiteManifest()
			test.mutate(manifest, profileExtra)
			fixture := newGitHubLivePipelineFixtureWithProfile(
				t, liveGitHubProductionConfig("direct"), profileExtra, nil, nil,
			)
			installLiveOAuthSite(t, fixture, manifest)
			job, attempt := fixture.newOAuthJob(t, "f", nil)
			_, err := fixture.runner.loadLiveOAuthSiteProjection(context.Background(), job)
			var typed *workflow.TypedError
			if err == nil || !asTypedError(err, &typed) || typed.Category != workflow.ErrorInvalidConfig {
				t.Fatalf("unclosed registry error=%v", err)
			}
			var leases int
			if queryErr := fixture.database.QueryRow(`
				SELECT COUNT(*) FROM resource_leases WHERE owner_attempt_id = ?`,
				attempt.ID,
			).Scan(&leases); queryErr != nil || leases != 0 {
				t.Fatalf("pre-projection leases=%d error=%v", leases, queryErr)
			}
		})
	}
}

func TestLiveOAuthDeliveryProjectionCompilesEverySelectedSinkDeterministically(t *testing.T) {
	profileExtra := liveOAuthProfileExtra()
	profileExtra["sinks"] = map[string]any{
		"selected":   []any{"sink-local", "sink-sub2api", "sink-any2api", "sink-custom-http"},
		"sink-local": map[string]any{"directory": t.TempDir()},
		"sink-sub2api": map[string]any{
			"base_url": "https://sub2api.invalid", "admin_key_ref": "env://SUB2API_ADMIN",
			"upload_mode": "openai", "name_template": "panel-{site}-{group}",
			"destination_group": "destination-a", "concurrency": float64(3),
		},
		"sink-any2api": map[string]any{
			"base_url": "https://any2api.invalid", "admin_password_ref": "env://ANY2API_ADMIN",
			"delivery": map[string]any{
				"provider": "kiro", "cardinality": "collection",
				"name_template": "any-{site}-{group}", "activate": true,
			},
		},
		"sink-custom-http": map[string]any{
			"endpoint": "https://custom.invalid", "mapping": map[string]any{"route": "primary"},
		},
	}
	fixture := newGitHubLivePipelineFixtureWithProfile(
		t, liveGitHubProductionConfig("direct"), profileExtra, nil, nil,
	)
	for _, connectorID := range []string{"sink-local", "sink-sub2api", "sink-any2api", "sink-custom"} {
		installCatalogConnector(t, fixture, connectorID)
	}
	job, _ := fixture.newOAuthJob(t, "f", nil)
	record := sinks.CredentialRecord{ID: "credential-live-oauth"}
	deliveries, err := fixture.runner.compileProfileDeliveries(
		context.Background(), job, record, "oauth-site", "group-default",
	)
	if err != nil {
		t.Fatalf("compile live OAuth deliveries: %v", err)
	}
	if len(deliveries) != 4 {
		t.Fatalf("compiled deliveries=%#v", deliveries)
	}
	bySink := make(map[string]sinks.DeliveryInput, len(deliveries))
	keys := make(map[string]struct{}, len(deliveries))
	for _, delivery := range deliveries {
		bySink[delivery.SinkID] = delivery
		if len(delivery.IdempotencyKey) != 64 || strings.Trim(delivery.IdempotencyKey, "0123456789abcdef") != "" {
			t.Fatalf("delivery idempotency key=%q", delivery.IdempotencyKey)
		}
		keys[delivery.IdempotencyKey] = struct{}{}
	}
	if len(keys) != 4 || len(bySink["sink-local"].Mapping) != 0 {
		t.Fatalf("compiled delivery identities=%#v", deliveries)
	}
	if bySink["sink-sub2api"].Mapping["uploadMode"] != "openai" ||
		bySink["sink-sub2api"].Mapping["name"] != "panel-oauth-site-group-default" {
		t.Fatalf("Sub2API delivery mapping=%#v", bySink["sink-sub2api"].Mapping)
	}
	if bySink["sink-any2api"].Mapping["provider"] != "kiro" ||
		bySink["sink-any2api"].Mapping["name"] != "any-oauth-site-group-default" ||
		bySink["sink-any2api"].Mapping["activate"] != true {
		t.Fatalf("Any2API delivery mapping=%#v", bySink["sink-any2api"].Mapping)
	}
	if bySink["sink-custom-http"].Mapping["route"] != "primary" {
		t.Fatalf("custom delivery mapping=%#v", bySink["sink-custom-http"].Mapping)
	}
}

func TestGitHubLiveOAuthLeasesExistingSessionAndReturnsAtomicGroupBatch(t *testing.T) {
	githubSession := liveGitHubProductionConfig("required")
	browser := githubSession["browser"].(map[string]any)
	browser["proxyResourceId"] = "proxy-live"
	browser["proxySecretRef"] = "env://KEYPOOL_TEST_LIVE_PROXY"
	profileExtra := liveOAuthProfileExtra()
	profileExtra["sinks"] = map[string]any{
		"selected":   []any{"sink-local"},
		"sink-local": map[string]any{"directory": t.TempDir()},
	}
	fixture := newGitHubLivePipelineFixtureWithProfile(t, githubSession, profileExtra, nil, nil)
	installLiveOAuthSite(t, fixture, liveOAuthSiteManifest())
	installCatalogConnector(t, fixture, "sink-local")
	fixture.seedLiveSession(t, "active")

	job, attempt := fixture.newOAuthJob(t, "f", func(request contracts.JobRequest) (contracts.JobResult, error) {
		if request.TaskType != "site.oauth.consume" || request.Config["mode"] != "live" ||
			request.Config["sessionResourceId"] != liveGitHubSessionID(request.ProfileRevisionID, "identity-live") ||
			request.Config["sessionMaterialSecret"] != githubMaterialInput ||
			request.TransientSecrets[githubMaterialInput] == "" ||
			request.TransientSecrets[githubEmailInput] != "" ||
			request.TransientSecrets[githubPassphraseInput] != "" ||
			countLiveRequestLease(request, "github-session", "") != 1 ||
			countLiveRequestLease(request, "proxy", "proxy-live") != 1 ||
			request.TransientSecrets[githubProxyInput] != liveProxyValue {
			return contracts.JobResult{}, fmt.Errorf("live OAuth worker boundary=%#v", request)
		}
		workerSite, _ := request.Config["site"].(map[string]any)
		if workerSite["siteId"] != "oauth-site" || workerSite["keyOptions"] != nil ||
			request.Config["selectedGroupsCheckpoint"] != "sites.oauth-site.selected_groups" {
			return contracts.JobResult{}, fmt.Errorf("live OAuth site projection=%#v", request.Config)
		}
		selected, _ := request.Config["selectedGroups"].([]any)
		if len(selected) != 2 {
			return contracts.JobResult{}, fmt.Errorf("live OAuth selected groups=%#v", selected)
		}
		candidates := make([]any, 0, len(selected))
		artifactRefs := make([]string, 0, len(selected))
		for index, raw := range selected {
			group := raw.(map[string]any)
			groupID := group["id"].(string)
			artifactRef := filepath.ToSlash(filepath.Join("artifacts", groupID+".key-ref"))
			artifactPath := filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))
			if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
				return contracts.JobResult{}, err
			}
			if err := os.WriteFile(
				artifactPath, []byte(fmt.Sprintf("sk-live-group-%d\n", index)), 0o600,
			); err != nil {
				return contracts.JobResult{}, err
			}
			candidates = append(candidates, map[string]any{
				"candidateId": "oauth-site-" + groupID,
				"siteId":      "oauth-site", "groupId": groupID,
				"groupName": "Remote " + groupID, "platform": "openai",
				"apiBaseURL": "https://api.oauth-site.invalid/v1",
				"secretRef":  "file://" + artifactPath, "secretArtifactRef": artifactRef,
			})
			artifactRefs = append(artifactRefs, artifactRef)
		}
		result := githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
			Action:       "update", State: "active",
			Data: map[string]any{
				"consumedSiteId": "oauth-site",
				"consumedGroups": []any{"group-default", "group-team"},
				"consumedAt":     time.Now().UTC().Format(time.RFC3339Nano),
			},
		}})
		result.Outputs = []map[string]any{{"kind": "upstream-key-candidates", "candidates": candidates}}
		result.Diagnostics.ArtifactRefs = artifactRefs
		return result, nil
	})

	result, err := fixture.runner.Run(context.Background(), job, attempt)
	if err != nil {
		t.Fatalf("run live OAuth pipeline: %v", err)
	}
	if result.ResourceOnly || len(result.Acquisitions) != 2 ||
		result.Credential.ID != "" || len(result.Deliveries) != 0 {
		t.Fatalf("live OAuth acquisition result=%#v", result)
	}
	credentialIDs := make(map[string]struct{}, len(result.Acquisitions))
	for _, acquisition := range result.Acquisitions {
		credentialIDs[acquisition.Credential.ID] = struct{}{}
		if acquisition.Credential.SiteID != "oauth-site" ||
			acquisition.Credential.ProfileRevisionID != job.ProfileRevisionID ||
			len(acquisition.Deliveries) != 1 || acquisition.Deliveries[0].SinkID != "sink-local" {
			t.Fatalf("live OAuth group acquisition=%#v", acquisition)
		}
	}
	if len(credentialIDs) != 2 {
		t.Fatalf("live OAuth credential IDs=%#v", credentialIDs)
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
	var state, consumedSite string
	if err := fixture.database.QueryRow(`
		SELECT state, json_extract(data_json, '$.consumedSiteId') FROM resources
		WHERE id = ?`, liveGitHubSessionID(job.ProfileRevisionID, "identity-live"),
	).Scan(&state, &consumedSite); err != nil || state != "active" || consumedSite != "oauth-site" {
		t.Fatalf("consumed session state=%q site=%q error=%v", state, consumedSite, err)
	}
}

func TestGitHubLiveOAuthAppliesOnlyClosedSessionLifecycleFailures(t *testing.T) {
	tests := []struct {
		name, action, state, category string
	}{
		{name: "login", action: "update", state: "login_required", category: "manual_required"},
		{name: "suspended", action: "quarantine", state: "suspended", category: "fatal"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			profileExtra := liveOAuthProfileExtra()
			profileExtra["sinks"] = map[string]any{
				"selected": []any{"sink-local"}, "sink-local": map[string]any{"directory": t.TempDir()},
			}
			fixture := newGitHubLivePipelineFixtureWithProfile(
				t, liveGitHubProductionConfig("direct"), profileExtra, nil, nil,
			)
			installLiveOAuthSite(t, fixture, liveOAuthSiteManifest())
			installCatalogConnector(t, fixture, "sink-local")
			fixture.seedLiveSession(t, "active")
			character := "f"
			job, attempt := fixture.newOAuthJob(t, character, func(request contracts.JobRequest) (contracts.JobResult, error) {
				return githubLiveWorkerResult(request, "failed", &contracts.JobError{
					Category: test.category, Message: "closed OAuth lifecycle fixture", Retryable: false,
					Details: map[string]any{"state": test.state},
				}, []contracts.ResourceUpdate{{
					ResourceType: "github-session",
					ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
					Action:       test.action, State: test.state,
					Data: map[string]any{
						"classifiedAt": time.Now().UTC().Format(time.RFC3339Nano),
						"reasonCode":   test.state,
					},
				}}), nil
			})
			if _, err := fixture.runner.Run(context.Background(), job, attempt); err == nil {
				t.Fatal("live OAuth lifecycle failure succeeded")
			}
			var state string
			if err := fixture.database.QueryRow(`SELECT state FROM resources WHERE id = ?`,
				liveGitHubSessionID(job.ProfileRevisionID, "identity-live")).Scan(&state); err != nil || state != test.state {
				t.Fatalf("live OAuth lifecycle state=%q error=%v", state, err)
			}
			fixture.assertNoActiveLeasesFor(t, attempt.ID)
		})
	}
}

func TestGitHubLiveOAuthRejectsSessionDamageWithoutExplicitLifecycleEvidence(t *testing.T) {
	tests := []struct {
		name    string
		updates func(contracts.JobRequest) []contracts.ResourceUpdate
	}{
		{name: "ordinary target failure"},
		{
			name: "forged suspension update",
			updates: func(request contracts.JobRequest) []contracts.ResourceUpdate {
				return []contracts.ResourceUpdate{{
					ResourceType: "github-session",
					ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
					Action:       "quarantine", State: "suspended",
					Data: map[string]any{
						"classifiedAt": time.Now().UTC().Format(time.RFC3339Nano),
						"reasonCode":   "suspended",
					},
				}}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			profileExtra := liveOAuthProfileExtra()
			profileExtra["sinks"] = map[string]any{
				"selected": []any{"sink-local"}, "sink-local": map[string]any{"directory": t.TempDir()},
			}
			fixture := newGitHubLivePipelineFixtureWithProfile(
				t, liveGitHubProductionConfig("direct"), profileExtra, nil, nil,
			)
			installLiveOAuthSite(t, fixture, liveOAuthSiteManifest())
			installCatalogConnector(t, fixture, "sink-local")
			fixture.seedLiveSession(t, "active")
			job, attempt := fixture.newOAuthJob(t, "f", func(request contracts.JobRequest) (contracts.JobResult, error) {
				var updates []contracts.ResourceUpdate
				if test.updates != nil {
					updates = test.updates(request)
				}
				return githubLiveWorkerResult(request, "failed", &contracts.JobError{
					Category: "transient_network", Message: "closed target failure", Retryable: true,
				}, updates), nil
			})

			if _, err := fixture.runner.Run(context.Background(), job, attempt); err == nil {
				t.Fatal("live OAuth target failure succeeded")
			}
			var state string
			if err := fixture.database.QueryRow(`SELECT state FROM resources WHERE id = ?`,
				liveGitHubSessionID(job.ProfileRevisionID, "identity-live")).Scan(&state); err != nil || state != "active" {
				t.Fatalf("live OAuth target failure session state=%q error=%v", state, err)
			}
			fixture.assertNoActiveLeasesFor(t, attempt.ID)
		})
	}
}

func TestGitHubLiveOAuthRejectsChangedProxyAffinityBeforeWorkerDispatch(t *testing.T) {
	githubSession := liveGitHubProductionConfig("required")
	browser := githubSession["browser"].(map[string]any)
	browser["proxyResourceId"] = "proxy-live"
	browser["proxySecretRef"] = "env://KEYPOOL_TEST_LIVE_PROXY"
	profileExtra := liveOAuthProfileExtra()
	profileExtra["sinks"] = map[string]any{
		"selected": []any{"sink-local"}, "sink-local": map[string]any{"directory": t.TempDir()},
	}
	fixture := newGitHubLivePipelineFixtureWithProfile(t, githubSession, profileExtra, nil, nil)
	installLiveOAuthSite(t, fixture, liveOAuthSiteManifest())
	installCatalogConnector(t, fixture, "sink-local")
	fixture.seedLiveSession(t, "active")
	sessionID := liveGitHubSessionID(fixture.job.ProfileRevisionID, "identity-live")
	if _, err := fixture.database.Exec(`
		UPDATE resources SET data_json = json_set(data_json, '$.proxyAffinityRef', 'proxy-other')
		WHERE id = ?`, sessionID); err != nil {
		t.Fatalf("change live OAuth proxy affinity: %v", err)
	}
	job, attempt := fixture.newOAuthJob(t, "f", nil)

	if _, err := fixture.runner.Run(context.Background(), job, attempt); err == nil {
		t.Fatal("live OAuth accepted changed proxy affinity")
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
}

func (fixture *githubLivePipelineFixture) newOAuthJob(
	t *testing.T,
	idempotencyCharacter string,
	handler liveWorkerHandler,
) (jobs.Job, jobs.Attempt) {
	t.Helper()
	if handler != nil {
		fixture.workerFactory.AddHandler(handler)
	}
	service := jobs.NewService(fixture.database, jobs.ServiceOptions{})
	job, err := service.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey: strings.Repeat(idempotencyCharacter, 64),
		Protocol:       "gh-session", JobType: "site.oauth.consume",
		ProfileRevisionID: fixture.job.ProfileRevisionID,
		ResolvedConfig: map[string]any{
			"targetId": "oauth-site", "config": fixture.profileConfig,
		},
	})
	if err != nil {
		t.Fatalf("create live OAuth job: %v", err)
	}
	attempt, err := service.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start live OAuth attempt: %v", err)
	}
	return job, attempt
}

func liveOAuthProfileExtra() map[string]any {
	return map[string]any{
		"sites": map[string]any{
			"selected": []any{"oauth-site"},
			"oauth-site": map[string]any{
				"selected_groups": []any{"group-default", "group-team"},
				"unlimited":       false,
				"quota":           float64(1000),
				"expires_at":      "2026-07-11T00:00:00Z",
				"models":          []any{"model-a", "model-b"},
			},
		},
		"sinks":  map[string]any{"selected": []any{"sink-local"}},
		"naming": map[string]any{"key_template": "key-{site}-{group}"},
	}
}

func liveOAuthSiteManifest() map[string]any {
	return map[string]any{
		"schemaVersion": "v1", "siteId": "oauth-site", "version": "1.2.3",
		"origins": map[string]any{
			"site": "https://oauth-site.invalid", "api": "https://api.oauth-site.invalid/v1",
		},
		"panelFamily": "new-api", "registration": map[string]any{"available": false},
		"authMethods": []any{"github-oauth"},
		"otp": map[string]any{
			"required": false, "stage": "none",
			"addressSourceCapabilities": []any{}, "messageSourceCapabilities": []any{},
			"senderDomains": []any{}, "subjectTerms": []any{},
		},
		"challenges": []any{},
		"endpoints": map[string]any{
			"oauthSignIn":   map[string]any{"method": "GET", "path": "/sign-in"},
			"oauthState":    map[string]any{"method": "GET", "path": "/api/oauth/state?aff="},
			"oauthCallback": map[string]any{"method": "GET", "path": "/api/oauth/github"},
			"currentUser":   map[string]any{"method": "GET", "path": "/api/user/self"},
			"listGroups":    map[string]any{"method": "GET", "path": "/api/user/self/groups"},
			"listKeys":      map[string]any{"method": "GET", "path": "/api/token/?p=1&size=100"},
			"createKey":     map[string]any{"method": "POST", "path": "/api/token/"},
			"revealKey":     map[string]any{"method": "POST", "path": "/api/token/{id}/key"},
		},
		"oauthConsumption": map[string]any{
			"adapter": "new-api-github-v1", "clientId": "fixture-client-id",
			"signInEndpoint": "oauthSignIn", "stateEndpoint": "oauthState",
			"callbackEndpoint": "oauthCallback", "callbackPathPrefix": "/oauth/github",
			"currentUserEndpoint": "currentUser", "groupsEndpoint": "listGroups",
			"listKeysEndpoint": "listKeys", "createKeyEndpoint": "createKey",
			"revealKeyEndpoint": "revealKey",
		},
		"keyOptions": map[string]any{
			"type": "object", "additionalProperties": false,
			"required": []any{"selected_groups"},
			"properties": map[string]any{
				"selected_groups": map[string]any{"type": "array", "minItems": float64(1), "items": map[string]any{"type": "string"}},
				"unlimited":       map[string]any{"type": "boolean"},
				"quota":           map[string]any{"type": "number", "minimum": float64(0)},
				"expires_at":      map[string]any{"type": "string"},
				"models":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			},
		},
		"probes": map[string]any{"groups": true, "models": false, "balance": false, "keyHealth": false},
		"evidence": []any{map[string]any{
			"source": "generated-artifact", "reference": "live OAuth controller fixture",
		}},
	}
}

func installLiveOAuthSite(
	t *testing.T,
	fixture *githubLivePipelineFixture,
	manifest map[string]any,
) {
	t.Helper()
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode live OAuth site: %v", err)
	}
	version, _ := manifest["version"].(string)
	if version == "" {
		version = "1.2.3"
	}
	if _, err := fixture.database.Exec(`
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('oauth-site', ?, ?, ?, ?)`,
		version, string(encoded), time.Now().UTC().Format(time.RFC3339Nano),
		time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("install live OAuth site: %v", err)
	}
}

func installCatalogConnector(
	t *testing.T,
	fixture *githubLivePipelineFixture,
	connectorID string,
) {
	t.Helper()
	manifest, err := catalogdata.Connector(connectorID)
	if err != nil {
		t.Fatalf("load catalog connector %q: %v", connectorID, err)
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode catalog connector %q: %v", connectorID, err)
	}
	manifestID, _ := manifest["connectorId"].(string)
	if _, err := fixture.database.Exec(`
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES (?, 'sink', ?, ?, ?, ?)`,
		manifestID, manifest["version"], string(encoded),
		time.Now().UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("install catalog connector %q: %v", connectorID, err)
	}
}

func asTypedError(err error, target **workflow.TypedError) bool {
	for err != nil {
		if typed, ok := err.(*workflow.TypedError); ok {
			*target = typed
			return true
		}
		unwrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = unwrapper.Unwrap()
	}
	return false
}
