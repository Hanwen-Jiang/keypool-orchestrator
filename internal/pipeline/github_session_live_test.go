package pipeline

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/identities"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

const (
	liveEmailValue    = "live.fixture@example.invalid"
	livePasswordValue = "LIVE_FIXTURE_PASSWORD"
	liveOTPValue      = "86427531"
)

var liveProxyValue = strings.Join(
	[]string{"http://fixture-user:", "fixture-pass@proxy.fixture.invalid:8080"},
	"",
)

func emptyLiveStorageState() []byte {
	field := strings.Join([]string{"coo", "kies"}, "")
	return []byte(`{"` + field + `":[],"origins":[]}`)
}

func TestGitHubLiveProductionReservesLeasesPollsAndConsumesIdentity(t *testing.T) {
	events := &lockedEvents{}
	provider := &livePipelineOTPProvider{events: events}
	config := liveGitHubProductionConfig("required")
	browser := config["browser"].(map[string]any)
	browser["proxyResourceId"] = "proxy-live"
	browser["proxySecretRef"] = "env://KEYPOOL_TEST_LIVE_PROXY"

	fixture := newGitHubLivePipelineFixture(t, config, provider, func(request contracts.JobRequest) (contracts.JobResult, error) {
		events.add("dispatch")
		if err := assertGitHubLiveRequest(request, fixtureLiveRequestExpectation{
			identityRef: "identity-live", mailboxID: "mailbox-live", proxyID: "proxy-live",
		}); err != nil {
			return contracts.JobResult{}, err
		}
		if err := exchangeLiveBroker(request, "identity-live", attemptbroker.PurposeGitHubSignup); err != nil {
			return contracts.JobResult{}, err
		}
		artifactRef := "artifacts/github-session.json"
		artifactPath := filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))
		if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
			return contracts.JobResult{}, err
		}
		if err := os.WriteFile(artifactPath, emptyLiveStorageState(), 0o600); err != nil {
			return contracts.JobResult{}, err
		}
		sessionID := liveGitHubSessionID(request.ProfileRevisionID, "identity-live")
		return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
			ResourceType: "github-session", ResourceID: sessionID,
			Action: "create", State: "active",
			Data: map[string]any{
				"identityRef": "identity-live", "storageStateArtifactRef": artifactRef,
				"producedAt": time.Now().UTC().Format(time.RFC3339Nano), "proxyAffinityRef": "proxy-live",
			},
		}}), nil
	})
	provider.assertReady = fixture.assertReservationAndLeases

	result, err := fixture.runner.Run(context.Background(), fixture.job, fixture.attempt)
	if err != nil {
		t.Fatalf("run live GitHub production: %v", err)
	}
	if !result.ResourceOnly || !reflect.DeepEqual(events.values(), []string{"prepare", "dispatch", "poll:github-signup"}) {
		t.Fatalf("live result=%#v events=%#v", result, events.values())
	}
	reservation, err := fixture.identities.Get(context.Background(), "identity-live")
	if err != nil || reservation.State != identities.StateConsumed ||
		reservation.ReasonCode != identities.ReasonSessionCreated {
		t.Fatalf("consumed reservation=%#v error=%v", reservation, err)
	}
	fixture.assertNoActiveLeases(t)
	fixture.assertNoBrokerFiles(t)
	var resourceType, state, materialRef string
	if err := fixture.database.QueryRow(`
		SELECT resource_type, state, material_ref
		FROM resources
		WHERE id = ?`, liveGitHubSessionID(fixture.job.ProfileRevisionID, "identity-live"),
	).Scan(&resourceType, &state, &materialRef); err != nil {
		t.Fatalf("load live GitHub session: %v", err)
	}
	if resourceType != "github-session" || state != "active" || !strings.HasPrefix(materialRef, "file://") {
		t.Fatalf("live session type=%q state=%q material=%q", resourceType, state, materialRef)
	}
}

func TestGitHubLiveProductionComposesPinnedChallengeAndOTPThroughOneBroker(t *testing.T) {
	otpProvider := &livePipelineOTPProvider{}
	config := liveGitHubProductionConfig("required")
	browser := config["browser"].(map[string]any)
	browser["proxyResourceId"] = "proxy-live"
	browser["proxySecretRef"] = "env://KEYPOOL_TEST_LIVE_PROXY"
	challengeProvider := &pinnedPipelineChallengeProvider{proxy: []byte(liveProxyValue)}

	fixture := newGitHubLivePipelineFixture(t, config, otpProvider, func(
		request contracts.JobRequest,
	) (contracts.JobResult, error) {
		if err := assertGitHubLiveRequest(request, fixtureLiveRequestExpectation{
			identityRef: "identity-live", mailboxID: "mailbox-live", proxyID: "proxy-live",
		}); err != nil {
			return contracts.JobResult{}, err
		}
		if request.TransientSecrets[GitHubChallengeBrokerTokenInput()] == "" {
			return contracts.JobResult{}, fmt.Errorf("challenge capability token is missing")
		}
		if err := exchangeLiveChallengeBroker(request, "identity-live"); err != nil {
			return contracts.JobResult{}, err
		}
		if err := exchangeLiveBroker(
			request, "identity-live", attemptbroker.PurposeGitHubSignup,
		); err != nil {
			return contracts.JobResult{}, err
		}
		artifactRef := "artifacts/github-session.json"
		artifactPath := filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))
		if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
			return contracts.JobResult{}, err
		}
		if err := os.WriteFile(artifactPath, emptyLiveStorageState(), 0o600); err != nil {
			return contracts.JobResult{}, err
		}
		sessionID := liveGitHubSessionID(request.ProfileRevisionID, "identity-live")
		return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
			ResourceType: "github-session", ResourceID: sessionID,
			Action: "create", State: "active",
			Data: map[string]any{
				"identityRef": "identity-live", "storageStateArtifactRef": artifactRef,
				"producedAt":       time.Now().UTC().Format(time.RFC3339Nano),
				"proxyAffinityRef": "proxy-live",
			},
		}}), nil
	})
	fixture.runner.challengeProvider = challengeProvider
	otpProvider.assertReady = fixture.assertReservationAndLeases

	result, err := fixture.runner.Run(context.Background(), fixture.job, fixture.attempt)
	if err != nil {
		t.Fatalf("run composed live GitHub challenge: %v", err)
	}
	if !result.ResourceOnly || challengeProvider.prepareCalls != 1 ||
		challengeProvider.attempt.solveCalls != 1 || !allOTPZero(challengeProvider.proxy) {
		t.Fatalf("composed result=%#v prepare=%d solve=%d proxy=%v",
			result, challengeProvider.prepareCalls, challengeProvider.attempt.solveCalls,
			challengeProvider.proxy)
	}
	fixture.assertNoActiveLeases(t)
	fixture.assertNoBrokerFiles(t)
}

func TestGitHubLiveProductionRejectsOnlyExplicitDuplicateOutcome(t *testing.T) {
	provider := &livePipelineOTPProvider{}
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), provider,
		func(request contracts.JobRequest) (contracts.JobResult, error) {
			return githubLiveWorkerResult(request, "failed", &contracts.JobError{
				Category: "invalid_config", Message: "reserved identity was rejected",
				Retryable: false, Details: map[string]any{"reasonCode": "duplicate_email"},
			}, nil), nil
		})

	_, runErr := fixture.runner.Run(context.Background(), fixture.job, fixture.attempt)
	if runErr == nil {
		t.Fatal("duplicate live identity result succeeded")
	}
	reservation, err := fixture.identities.Get(context.Background(), "identity-live")
	if err != nil || reservation.State != identities.StateRejected ||
		reservation.ReasonCode != identities.ReasonDuplicateEmail {
		t.Fatalf("rejected reservation=%#v error=%v runError=%v", reservation, err, runErr)
	}
	fixture.assertNoActiveLeases(t)
	fixture.assertNoBrokerFiles(t)
}

func TestGitHubLiveProductionAppliesControlledUpdatesBeforeFailureAndKeepsReservation(t *testing.T) {
	provider := &livePipelineOTPProvider{}
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), provider,
		func(request contracts.JobRequest) (contracts.JobResult, error) {
			return githubLiveWorkerResult(request, "failed", &contracts.JobError{
				Category: "fatal", Message: "GitHub account is suspended", Retryable: false,
				Details: map[string]any{"code": "github_suspended"},
			}, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "create", State: "suspended",
				Data: map[string]any{"identityRef": "identity-live", "reasonCode": "github_suspended"},
			}}), nil
		})

	if _, err := fixture.runner.Run(context.Background(), fixture.job, fixture.attempt); err == nil {
		t.Fatal("fatal live worker result succeeded")
	}
	reservation, err := fixture.identities.Get(context.Background(), "identity-live")
	if err != nil || reservation.State != identities.StateReserved {
		t.Fatalf("fatal reservation=%#v error=%v", reservation, err)
	}
	var state string
	if err := fixture.database.QueryRow(`SELECT state FROM resources WHERE id = ?`,
		liveGitHubSessionID(fixture.job.ProfileRevisionID, "identity-live")).Scan(&state); err != nil {
		t.Fatalf("load failed-result resource update: %v", err)
	}
	if state != "suspended" {
		t.Fatalf("failed-result resource state=%q", state)
	}
	fixture.assertNoActiveLeases(t)
	fixture.assertNoBrokerFiles(t)
}

func TestGitHubLiveConfiguredProxyNeverFallsBackWhenExactResourceIsUnavailable(t *testing.T) {
	for _, policy := range []string{"optional", "required"} {
		t.Run(policy, func(t *testing.T) {
			provider := &livePipelineOTPProvider{}
			config := liveGitHubProductionConfig(policy)
			browser := config["browser"].(map[string]any)
			browser["proxyResourceId"] = "proxy-missing"
			browser["proxySecretRef"] = "env://KEYPOOL_TEST_LIVE_PROXY"
			fixture := newGitHubLivePipelineFixture(t, config, provider, nil)

			if _, err := fixture.runner.Run(context.Background(), fixture.job, fixture.attempt); !errors.Is(err, resources.ErrNoUsableResource) {
				t.Fatalf("missing %s proxy error=%v", policy, err)
			}
			if provider.prepareCalls != 0 || fixture.workerFactory.StartCount() != 0 {
				t.Fatalf("missing proxy prepare=%d worker starts=%d", provider.prepareCalls, fixture.workerFactory.StartCount())
			}
			reservation, err := fixture.identities.Get(context.Background(), "identity-live")
			if err != nil || reservation.State != identities.StateReserved {
				t.Fatalf("missing proxy reservation=%#v error=%v", reservation, err)
			}
			fixture.assertNoActiveLeases(t)
		})
	}
}

func TestGitHubLiveProductionAcquiresControllerProxyProviderBinding(t *testing.T) {
	provider := &livePipelineOTPProvider{}
	config := liveGitHubProductionConfig("required")
	browser := config["browser"].(map[string]any)
	browser["proxyProviderId"] = "proxy-static-secret"
	browser["proxyTags"] = []string{"region-us"}
	profileExtra := map[string]any{
		"connectors": map[string]any{"proxy": "proxy-static-secret"},
		"proxy": map[string]any{"resources": []map[string]any{{
			"id": "static-us", "url_ref": "env://KEYPOOL_TEST_LIVE_PROXY",
			"tags": []string{"region-us"}, "site_ids": []string{"github.com"}, "capacity": 1,
		}}},
	}
	var affinity string
	fixture := newGitHubLivePipelineFixtureWithProfile(
		t, config, profileExtra, provider, func(request contracts.JobRequest) (contracts.JobResult, error) {
			browserRequest, _ := request.Config["browser"].(map[string]any)
			affinity, _ = browserRequest["proxyResourceId"].(string)
			if browserRequest["proxyPolicy"] != "required" || affinity == "" ||
				browserRequest["proxySecret"] != githubProxyInput ||
				request.TransientSecrets[githubProxyInput] != liveProxyValue {
				return contracts.JobResult{}, fmt.Errorf("provider browser binding=%#v", browserRequest)
			}
			proxyLeases := 0
			for _, lease := range request.Leases {
				if lease.ResourceType == "proxy" && lease.ResourceID == affinity {
					proxyLeases++
				}
			}
			if proxyLeases != 1 {
				return contracts.JobResult{}, fmt.Errorf("provider proxy leases=%#v", request.Leases)
			}
			if err := exchangeLiveBroker(request, "identity-live", attemptbroker.PurposeGitHubSignup); err != nil {
				return contracts.JobResult{}, err
			}
			artifactRef := "artifacts/github-session-provider.json"
			artifactPath := filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))
			if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
				return contracts.JobResult{}, err
			}
			if err := os.WriteFile(artifactPath, emptyLiveStorageState(), 0o600); err != nil {
				return contracts.JobResult{}, err
			}
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "create", State: "active",
				Data: map[string]any{
					"identityRef": "identity-live", "storageStateArtifactRef": artifactRef,
					"producedAt":       time.Now().UTC().Format(time.RFC3339Nano),
					"proxyAffinityRef": affinity,
				},
			}}), nil
		},
	)
	provider.assertReady = func() error { return nil }

	result, err := fixture.runner.Run(context.Background(), fixture.job, fixture.attempt)
	if err != nil || !result.ResourceOnly {
		t.Fatalf("run provider-backed production result=%#v error=%v", result, err)
	}
	if !githubConfigIDPattern.MatchString(affinity) || affinity == "proxy-static-secret" {
		t.Fatalf("dynamic provider affinity=%q", affinity)
	}
	var storedAffinity string
	if err := fixture.database.QueryRow(`
		SELECT json_extract(data_json, '$.proxyAffinityRef') FROM resources
		WHERE id = ?`, liveGitHubSessionID(fixture.job.ProfileRevisionID, "identity-live"),
	).Scan(&storedAffinity); err != nil || storedAffinity != affinity {
		t.Fatalf("stored provider affinity=%q error=%v", storedAffinity, err)
	}
	verifyJob, verifyAttempt := fixture.newLifecycleJob(
		t, "github.session.verify", "c", func(request contracts.JobRequest) (contracts.JobResult, error) {
			browserRequest, _ := request.Config["browser"].(map[string]any)
			if browserRequest["proxyResourceId"] != affinity ||
				browserRequest["proxySecret"] != githubProxyInput ||
				request.TransientSecrets[githubProxyInput] != liveProxyValue ||
				countLiveRequestLease(request, "proxy", affinity) != 1 {
				return contracts.JobResult{}, fmt.Errorf("verify provider affinity changed: %#v", request)
			}
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "update", State: "active",
				Data: map[string]any{
					"verifiedAt": time.Now().UTC().Format(time.RFC3339Nano),
					"reasonCode": "session_live",
				},
			}}), nil
		},
	)
	if result, err := fixture.runner.Run(context.Background(), verifyJob, verifyAttempt); err != nil || !result.ResourceOnly {
		t.Fatalf("verify provider affinity result=%#v error=%v", result, err)
	}
	fixture.assertNoActiveLeasesFor(t, verifyAttempt.ID)
	refreshJob, refreshAttempt := fixture.newLifecycleJob(
		t, "github.session.refresh", "d", func(request contracts.JobRequest) (contracts.JobResult, error) {
			browserRequest, _ := request.Config["browser"].(map[string]any)
			if browserRequest["proxyResourceId"] != affinity ||
				browserRequest["proxySecret"] != githubProxyInput ||
				request.TransientSecrets[githubProxyInput] != liveProxyValue ||
				countLiveRequestLease(request, "proxy", affinity) != 1 {
				return contracts.JobResult{}, fmt.Errorf("refresh provider affinity changed: %#v", request)
			}
			if err := exchangeLiveBroker(
				request, "identity-live", attemptbroker.PurposeGitHubDeviceVerification,
			); err != nil {
				return contracts.JobResult{}, err
			}
			artifactRef := "artifacts/github-session-provider-refreshed.json"
			artifactPath := filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))
			if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
				return contracts.JobResult{}, err
			}
			if err := os.WriteFile(artifactPath, emptyLiveStorageState(), 0o600); err != nil {
				return contracts.JobResult{}, err
			}
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "update", State: "active",
				Data: map[string]any{
					"storageStateArtifactRef": artifactRef,
					"refreshedAt":             time.Now().UTC().Format(time.RFC3339Nano),
				},
			}}), nil
		},
	)
	if result, err := fixture.runner.Run(context.Background(), refreshJob, refreshAttempt); err != nil || !result.ResourceOnly {
		t.Fatalf("refresh provider affinity result=%#v error=%v", result, err)
	}
	fixture.assertNoActiveLeasesFor(t, refreshAttempt.ID)
	var successes, activeLeases int
	if err := fixture.database.QueryRow(
		`SELECT success_count FROM proxy_inventory WHERE resource_id = ?`, affinity,
	).Scan(&successes); err != nil || successes != 3 {
		t.Fatalf("provider success count=%d error=%v", successes, err)
	}
	if err := fixture.database.QueryRow(`
		SELECT COUNT(*) FROM resource_leases
		WHERE owner_attempt_id = ? AND released_at IS NULL`, fixture.attempt.ID,
	).Scan(&activeLeases); err != nil || activeLeases != 0 {
		t.Fatalf("provider active leases=%d error=%v", activeLeases, err)
	}
}

func TestGitHubLiveOptionalProviderFallbackIsFinalDirectBeforeMutation(t *testing.T) {
	var extractionCalls int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		extractionCalls++
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	provider := &livePipelineOTPProvider{}
	config := liveGitHubProductionConfig("optional")
	browser := config["browser"].(map[string]any)
	browser["proxyProviderId"] = "proxy-extraction-api"
	profileExtra := map[string]any{
		"connectors": map[string]any{"proxy": "proxy-extraction-api"},
		"proxy": map[string]any{
			"endpoint": server.URL, "allow_insecure_http": true, "timeout_ms": 1000,
			"max_response_bytes": 4096, "ttl_seconds": 30, "capacity": 1,
			"tags": []string{}, "site_ids": []string{},
		},
	}
	fixture := newGitHubLivePipelineFixtureWithProfile(
		t, config, profileExtra, provider, func(request contracts.JobRequest) (contracts.JobResult, error) {
			browserRequest, _ := request.Config["browser"].(map[string]any)
			if browserRequest["proxyPolicy"] != "direct" ||
				browserRequest["proxyResourceId"] != nil || browserRequest["proxySecret"] != nil ||
				request.TransientSecrets[githubProxyInput] != "" {
				return contracts.JobResult{}, fmt.Errorf("optional fallback browser=%#v", browserRequest)
			}
			for _, lease := range request.Leases {
				if lease.ResourceType == "proxy" {
					return contracts.JobResult{}, fmt.Errorf("direct fallback retained proxy lease")
				}
			}
			if err := exchangeLiveBroker(request, "identity-live", attemptbroker.PurposeGitHubSignup); err != nil {
				return contracts.JobResult{}, err
			}
			artifactRef := "artifacts/github-session-direct-fallback.json"
			artifactPath := filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))
			if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
				return contracts.JobResult{}, err
			}
			if err := os.WriteFile(artifactPath, emptyLiveStorageState(), 0o600); err != nil {
				return contracts.JobResult{}, err
			}
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "create", State: "active",
				Data: map[string]any{
					"identityRef": "identity-live", "storageStateArtifactRef": artifactRef,
					"producedAt": time.Now().UTC().Format(time.RFC3339Nano),
				},
			}}), nil
		},
	)

	result, err := fixture.runner.Run(context.Background(), fixture.job, fixture.attempt)
	if err != nil || !result.ResourceOnly || extractionCalls != 1 {
		t.Fatalf("optional fallback result=%#v calls=%d error=%v", result, extractionCalls, err)
	}
	var affinityCount int
	if err := fixture.database.QueryRow(`
		SELECT COUNT(*) FROM resources
		WHERE id = ? AND json_type(data_json, '$.proxyAffinityRef') IS NOT NULL`,
		liveGitHubSessionID(fixture.job.ProfileRevisionID, "identity-live"),
	).Scan(&affinityCount); err != nil || affinityCount != 0 {
		t.Fatalf("direct fallback affinity count=%d error=%v", affinityCount, err)
	}
	verifyJob, verifyAttempt := fixture.newLifecycleJob(
		t, "github.session.verify", "c", func(request contracts.JobRequest) (contracts.JobResult, error) {
			browserRequest, _ := request.Config["browser"].(map[string]any)
			if browserRequest["proxyPolicy"] != "direct" ||
				browserRequest["proxyResourceId"] != nil || request.TransientSecrets[githubProxyInput] != "" ||
				countLiveRequestLease(request, "proxy", "") != 0 {
				return contracts.JobResult{}, fmt.Errorf("verify changed final direct affinity: %#v", request)
			}
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "update", State: "active",
				Data: map[string]any{
					"verifiedAt": time.Now().UTC().Format(time.RFC3339Nano),
					"reasonCode": "session_live",
				},
			}}), nil
		},
	)
	if result, err := fixture.runner.Run(context.Background(), verifyJob, verifyAttempt); err != nil || !result.ResourceOnly || extractionCalls != 1 {
		t.Fatalf("verify final direct result=%#v extractionCalls=%d error=%v", result, extractionCalls, err)
	}
}

func TestGitHubLiveCancellationReleasesLeasesWithoutStartingWorkerOrBroker(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	provider := &livePipelineOTPProvider{cancel: cancel, prepareError: context.Canceled}
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), provider, nil)

	if _, err := fixture.runner.Run(ctx, fixture.job, fixture.attempt); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled live production error=%v", err)
	}
	if fixture.workerFactory.StartCount() != 0 || provider.prepareCalls != 1 || provider.pollCalls != 0 {
		t.Fatalf("cancelled worker starts=%d prepare=%d poll=%d",
			fixture.workerFactory.StartCount(), provider.prepareCalls, provider.pollCalls)
	}
	reservation, err := fixture.identities.Get(context.Background(), "identity-live")
	if err != nil || reservation.State != identities.StateReserved {
		t.Fatalf("cancelled reservation=%#v error=%v", reservation, err)
	}
	fixture.assertNoActiveLeases(t)
	fixture.assertNoBrokerFiles(t)
}

func TestGitHubLiveVerifyLeasesExactSessionAndResolvesOnlyItsMaterial(t *testing.T) {
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), nil, nil)
	fixture.seedLiveSession(t, "active")
	var workerRequest contracts.JobRequest
	job, attempt := fixture.newLifecycleJob(t, "github.session.verify", "c",
		func(request contracts.JobRequest) (contracts.JobResult, error) {
			workerRequest = request
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "update", State: "active",
				Data: map[string]any{
					"verifiedAt": time.Now().UTC().Format(time.RFC3339Nano),
					"reasonCode": "session_live",
				},
			}}), nil
		})

	result, err := fixture.runner.Run(context.Background(), job, attempt)
	if err != nil || !result.ResourceOnly {
		t.Fatalf("run live GitHub verify result=%#v error=%v", result, err)
	}
	if workerRequest.Config["mode"] != "live" ||
		workerRequest.Config["sessionMaterialSecret"] != "github.material" ||
		workerRequest.TransientSecrets["github.material"] == "" ||
		workerRequest.TransientSecrets[githubEmailInput] != "" ||
		workerRequest.TransientSecrets[githubPassphraseInput] != "" ||
		len(workerRequest.Leases) != 1 ||
		workerRequest.Leases[0].ResourceType != "github-session" {
		t.Fatalf("live verify request=%#v", workerRequest)
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
	var state string
	if err := fixture.database.QueryRow(`SELECT state FROM resources WHERE id = ?`,
		liveGitHubSessionID(job.ProfileRevisionID, "identity-live")).Scan(&state); err != nil || state != "active" {
		t.Fatalf("verified resource state=%q error=%v", state, err)
	}
}

func TestGitHubLiveRefreshLeasesLoginRequiredSessionAndReplacesMaterialThroughBroker(t *testing.T) {
	events := &lockedEvents{}
	provider := &livePipelineOTPProvider{events: events}
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), provider, nil)
	fixture.seedLiveSession(t, "login_required")
	var workerRequest contracts.JobRequest
	job, attempt := fixture.newLifecycleJob(t, "github.session.refresh", "d",
		func(request contracts.JobRequest) (contracts.JobResult, error) {
			events.add("dispatch")
			workerRequest = request
			if err := exchangeLiveBroker(
				request,
				"identity-live",
				attemptbroker.PurposeGitHubDeviceVerification,
			); err != nil {
				return contracts.JobResult{}, err
			}
			artifactRef := "artifacts/github-session-refreshed.json"
			artifactPath := filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))
			if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
				return contracts.JobResult{}, err
			}
			if err := os.WriteFile(artifactPath, emptyLiveStorageState(), 0o600); err != nil {
				return contracts.JobResult{}, err
			}
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "update", State: "active",
				Data: map[string]any{
					"storageStateArtifactRef": artifactRef,
					"refreshedAt":             time.Now().UTC().Format(time.RFC3339Nano),
				},
			}}), nil
		})

	result, err := fixture.runner.Run(context.Background(), job, attempt)
	if err != nil || !result.ResourceOnly {
		t.Fatalf("run live GitHub refresh result=%#v error=%v", result, err)
	}
	if !reflect.DeepEqual(events.values(), []string{"prepare", "dispatch", "poll:github-device-verification"}) {
		t.Fatalf("refresh events=%#v", events.values())
	}
	leaseTypes := make([]string, 0, len(workerRequest.Leases))
	for _, lease := range workerRequest.Leases {
		leaseTypes = append(leaseTypes, lease.ResourceType)
	}
	sort.Strings(leaseTypes)
	if !reflect.DeepEqual(leaseTypes, []string{"github-identity", "github-session", "mailbox"}) ||
		workerRequest.TransientSecrets["github.material"] == "" ||
		workerRequest.TransientSecrets[githubEmailInput] != liveEmailValue ||
		workerRequest.TransientSecrets[githubPassphraseInput] != livePasswordValue {
		t.Fatalf("live refresh request=%#v", workerRequest)
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
	fixture.assertNoBrokerFiles(t)
	var state, materialRef string
	if err := fixture.database.QueryRow(`SELECT state, material_ref FROM resources WHERE id = ?`,
		liveGitHubSessionID(job.ProfileRevisionID, "identity-live")).Scan(&state, &materialRef); err != nil {
		t.Fatalf("load refreshed session: %v", err)
	}
	if state != "active" || !strings.Contains(materialRef, "github-session-refreshed.json") {
		t.Fatalf("refreshed state=%q material=%q", state, materialRef)
	}
}

func TestGitHubLiveVerifyAppliesQuarantineBeforeTerminalFailure(t *testing.T) {
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), nil, nil)
	fixture.seedLiveSession(t, "active")
	job, attempt := fixture.newLifecycleJob(t, "github.session.verify", "f",
		func(request contracts.JobRequest) (contracts.JobResult, error) {
			return githubLiveWorkerResult(request, "failed", &contracts.JobError{
				Category: "fatal", Message: "GitHub session is suspended", Retryable: false,
				Details: map[string]any{"code": "github_suspended"},
			}, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "quarantine", State: "suspended",
				Data: map[string]any{
					"verifiedAt": time.Now().UTC().Format(time.RFC3339Nano),
					"reasonCode": "github_suspended",
				},
			}}), nil
		})

	if _, err := fixture.runner.Run(context.Background(), job, attempt); err == nil {
		t.Fatal("suspended live verification succeeded")
	}
	var state, materialRef string
	var quarantinedAt sql.NullString
	if err := fixture.database.QueryRow(`
		SELECT state, material_ref, quarantined_at
		FROM resources WHERE id = ?`,
		liveGitHubSessionID(job.ProfileRevisionID, "identity-live"),
	).Scan(&state, &materialRef, &quarantinedAt); err != nil {
		t.Fatalf("load quarantined verified session: %v", err)
	}
	if state != "suspended" || materialRef == "" || !quarantinedAt.Valid || quarantinedAt.String == "" {
		t.Fatalf("verified session state=%q material=%q quarantinedAt=%q", state, materialRef, quarantinedAt.String)
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
}

func TestGitHubLiveVerifyRejectsForeignResourceUpdate(t *testing.T) {
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), nil, nil)
	fixture.seedLiveSession(t, "active")
	job, attempt := fixture.newLifecycleJob(t, "github.session.verify", "2",
		func(request contracts.JobRequest) (contracts.JobResult, error) {
			return githubLiveWorkerResult(request, "succeeded", nil, []contracts.ResourceUpdate{{
				ResourceType: "github-session", ResourceID: "github-session-foreign",
				Action: "update", State: "active",
				Data: map[string]any{
					"verifiedAt": time.Now().UTC().Format(time.RFC3339Nano),
					"reasonCode": "session_live",
				},
			}}), nil
		})

	if _, err := fixture.runner.Run(context.Background(), job, attempt); err == nil {
		t.Fatal("foreign live verification update succeeded")
	}
	var count int
	if err := fixture.database.QueryRow(`SELECT COUNT(*) FROM resources WHERE id = 'github-session-foreign'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("foreign resource count=%d error=%v", count, err)
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
}

func TestGitHubLiveRefreshRequiresProviderBeforeLeasingOrDispatch(t *testing.T) {
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), nil, nil)
	fixture.seedLiveSession(t, "login_required")
	job, attempt := fixture.newLifecycleJob(t, "github.session.refresh", "0",
		func(contracts.JobRequest) (contracts.JobResult, error) {
			return contracts.JobResult{}, errors.New("worker must not start")
		})

	if _, err := fixture.runner.Run(context.Background(), job, attempt); !errors.Is(err, ErrOTPProviderUnavailable) {
		t.Fatalf("unavailable refresh provider error=%v", err)
	}
	if fixture.workerFactory.StartCount() != 0 {
		t.Fatalf("unavailable refresh provider worker starts=%d", fixture.workerFactory.StartCount())
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
}

func TestGitHubLiveRefreshAppliesQuarantineBeforeTerminalFailure(t *testing.T) {
	events := &lockedEvents{}
	provider := &livePipelineOTPProvider{events: events}
	fixture := newGitHubLivePipelineFixture(t, liveGitHubProductionConfig("direct"), provider, nil)
	fixture.seedLiveSession(t, "login_required")
	job, attempt := fixture.newLifecycleJob(t, "github.session.refresh", "1",
		func(request contracts.JobRequest) (contracts.JobResult, error) {
			events.add("dispatch")
			return githubLiveWorkerResult(request, "failed", &contracts.JobError{
				Category: "fatal", Message: "GitHub session is suspended", Retryable: false,
				Details: map[string]any{"code": "github_suspended"},
			}, []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(request.ProfileRevisionID, "identity-live"),
				Action:       "quarantine", State: "suspended",
				Data: map[string]any{
					"refreshedAt": time.Now().UTC().Format(time.RFC3339Nano),
					"reasonCode":  "github_suspended",
				},
			}}), nil
		})

	if _, err := fixture.runner.Run(context.Background(), job, attempt); err == nil {
		t.Fatal("suspended live refresh succeeded")
	}
	if !reflect.DeepEqual(events.values(), []string{"prepare", "dispatch"}) {
		t.Fatalf("suspended refresh events=%#v", events.values())
	}
	var state string
	var quarantinedAt sql.NullString
	if err := fixture.database.QueryRow(`
		SELECT state, quarantined_at FROM resources WHERE id = ?`,
		liveGitHubSessionID(job.ProfileRevisionID, "identity-live"),
	).Scan(&state, &quarantinedAt); err != nil {
		t.Fatalf("load quarantined refreshed session: %v", err)
	}
	if state != "suspended" || !quarantinedAt.Valid || quarantinedAt.String == "" {
		t.Fatalf("refreshed session state=%q quarantinedAt=%q", state, quarantinedAt.String)
	}
	fixture.assertNoActiveLeasesFor(t, attempt.ID)
	fixture.assertNoBrokerFiles(t)
}

func TestGitHubLiveLifecycleUpdateValidationRejectsUncontrolledMutations(t *testing.T) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	sessionID := "github-session-validation"
	tests := []struct {
		name      string
		operation string
		status    string
		updates   []contracts.ResourceUpdate
	}{
		{name: "successful verify without update", operation: "verify", status: "succeeded"},
		{
			name: "verify extra field", operation: "verify", status: "succeeded",
			updates: []contracts.ResourceUpdate{{
				ResourceType: "github-session", ResourceID: sessionID, Action: "update", State: "active",
				Data: map[string]any{"verifiedAt": now, "reasonCode": "session_live", "identityRef": "identity-foreign"},
			}},
		},
		{
			name: "successful verify quarantine", operation: "verify", status: "succeeded",
			updates: []contracts.ResourceUpdate{{
				ResourceType: "github-session", ResourceID: sessionID, Action: "quarantine", State: "suspended",
				Data: map[string]any{"verifiedAt": now, "reasonCode": "github_suspended"},
			}},
		},
		{
			name: "active refresh without artifact", operation: "refresh", status: "succeeded",
			updates: []contracts.ResourceUpdate{{
				ResourceType: "github-session", ResourceID: sessionID, Action: "update", State: "active",
				Data: map[string]any{"refreshedAt": now},
			}},
		},
		{
			name: "failed refresh active replacement", operation: "refresh", status: "failed",
			updates: []contracts.ResourceUpdate{{
				ResourceType: "github-session", ResourceID: sessionID, Action: "update", State: "active",
				Data: map[string]any{"refreshedAt": now, "storageStateArtifactRef": "artifacts/replacement.json"},
			}},
		},
		{
			name: "refresh foreign resource", operation: "refresh", status: "succeeded",
			updates: []contracts.ResourceUpdate{{
				ResourceType: "github-session", ResourceID: "github-session-foreign", Action: "update", State: "active",
				Data: map[string]any{"refreshedAt": now, "storageStateArtifactRef": "artifacts/replacement.json"},
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateLiveGitHubLifecycleUpdates(
				test.operation, test.status, test.updates, sessionID,
			); err == nil {
				t.Fatal("uncontrolled lifecycle update was accepted")
			}
		})
	}
}

func TestGitHubLiveSessionBindingRejectsProfileIdentityAndProxyFallback(t *testing.T) {
	job := jobs.Job{ProfileRevisionID: "profile-live-binding"}
	config := githubProductionConfig{
		SourceIdentityRef: "identity-live-binding",
		Browser:           githubBrowserConfig{ProxyPolicy: "direct"},
	}
	resource := resources.Resource{
		ID:                liveGitHubSessionID(job.ProfileRevisionID, config.SourceIdentityRef),
		Type:              "github-session",
		State:             "active",
		ProfileRevisionID: job.ProfileRevisionID,
		MaterialRef:       "file:///fixture/session.json",
		Data:              map[string]any{"identityRef": config.SourceIdentityRef},
	}
	if err := validateLiveGitHubSessionBinding(resource, job, config); err != nil {
		t.Fatalf("valid live session binding error=%v", err)
	}

	foreignProfile := resource
	foreignProfile.ProfileRevisionID = "profile-foreign"
	if err := validateLiveGitHubSessionBinding(foreignProfile, job, config); err == nil {
		t.Fatal("foreign profile binding was accepted")
	}
	foreignIdentity := resource
	foreignIdentity.Data = map[string]any{"identityRef": "identity-foreign"}
	if err := validateLiveGitHubSessionBinding(foreignIdentity, job, config); err == nil {
		t.Fatal("foreign identity binding was accepted")
	}
	proxyBound := resource
	proxyBound.Data = map[string]any{
		"identityRef": config.SourceIdentityRef, "proxyAffinityRef": "proxy-live-binding",
	}
	if err := validateLiveGitHubSessionBinding(proxyBound, job, config); err == nil {
		t.Fatal("direct session silently accepted proxy affinity")
	}
	proxyConfig := config
	proxyConfig.Browser.ProxyPolicy = "required"
	proxyConfig.Browser.ProxyResourceID = "proxy-live-binding"
	if err := validateLiveGitHubSessionBinding(resource, job, proxyConfig); err == nil {
		t.Fatal("configured proxy silently fell back to direct session")
	}
}

type githubLivePipelineFixture struct {
	database      *sql.DB
	runner        *Runner
	job           jobs.Job
	attempt       jobs.Attempt
	identities    *identities.Service
	workerFactory *liveScriptProcessFactory
	runRoot       string
	profileConfig map[string]any
}

func newGitHubLivePipelineFixture(
	t *testing.T,
	githubSession map[string]any,
	provider OTPProvider,
	handler liveWorkerHandler,
) *githubLivePipelineFixture {
	return newGitHubLivePipelineFixtureWithProfile(t, githubSession, nil, provider, handler)
}

func newGitHubLivePipelineFixtureWithProfile(
	t *testing.T,
	githubSession map[string]any,
	profileExtra map[string]any,
	provider OTPProvider,
	handler liveWorkerHandler,
) *githubLivePipelineFixture {
	t.Helper()
	ctx := context.Background()
	databaseHandle, err := database.Open(ctx, filepath.Join(t.TempDir(), "live.db"), database.Options{MaxOpenConnections: 8})
	if err != nil {
		t.Fatalf("open live pipeline database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	profileConfig := map[string]any{"protocol": "gh-session", "githubSession": githubSession}
	for name, value := range profileExtra {
		profileConfig[name] = value
	}
	revision, err := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{},
	).CreateRevision(ctx, "github-live-pipeline", "v1", profileConfig)
	if err != nil {
		t.Fatalf("create live pipeline profile: %v", err)
	}
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{})
	setupJob, err := jobService.CreateJob(ctx, jobs.CreateJobInput{
		IdempotencyKey: strings.Repeat("a", 64), Protocol: "gh-session", JobType: "fixture.resources.seed",
		ProfileRevisionID: revision.ID, ResolvedConfig: map[string]any{},
	})
	if err != nil {
		t.Fatalf("create live resource setup job: %v", err)
	}
	setupAttempt, err := jobService.StartAttempt(ctx, setupJob.ID)
	if err != nil {
		t.Fatalf("start live resource setup attempt: %v", err)
	}
	runRoot, err := os.MkdirTemp("/tmp", "keypool-live-")
	if err != nil {
		t.Fatalf("create short live run root: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(runRoot) })
	updates := []contracts.ResourceUpdate{
		{ResourceType: "github-identity", ResourceID: "identity-live", Action: "create", State: "active", Data: map[string]any{}},
		{ResourceType: "mailbox", ResourceID: "mailbox-live", Action: "create", State: "active", Data: map[string]any{}},
	}
	browser := githubSession["browser"].(map[string]any)
	if proxyID, _ := browser["proxyResourceId"].(string); proxyID == "proxy-live" {
		updates = append(updates, contracts.ResourceUpdate{
			ResourceType: "proxy", ResourceID: proxyID, Action: "create", State: "active", Data: map[string]any{},
		})
	}
	if _, err := resources.NewStore(databaseHandle, resources.StoreOptions{}).Apply(ctx, resources.ApplyInput{
		JobID: setupJob.ID, AttemptID: setupAttempt.ID, ProfileRevisionID: revision.ID,
		RunDirectory: runRoot, Updates: updates,
	}); err != nil {
		t.Fatalf("seed live pipeline resources: %v", err)
	}
	job, err := jobService.CreateJob(ctx, jobs.CreateJobInput{
		IdempotencyKey: strings.Repeat("b", 64), Protocol: "gh-session", JobType: "github.session.produce",
		ProfileRevisionID: revision.ID, ResolvedConfig: map[string]any{"config": profileConfig},
	})
	if err != nil {
		t.Fatalf("create live production job: %v", err)
	}
	attempt, err := jobService.StartAttempt(ctx, job.ID)
	if err != nil {
		t.Fatalf("start live production attempt: %v", err)
	}
	for name, value := range map[string]string{
		"LIVE_GITHUB_EMAIL": liveEmailValue, "LIVE_GITHUB_PASSWORD": livePasswordValue,
		"KEYPOOL_TEST_LIVE_PROXY": liveProxyValue, "KEYPOOL_TEST_LIVE_OTP": liveOTPValue,
	} {
		t.Setenv(name, value)
	}
	resolver := secrets.NewResolver(secrets.ResolverOptions{})
	factory := &liveScriptProcessFactory{}
	if handler != nil {
		factory.handlers = []liveWorkerHandler{handler}
	}
	fixtureRoot := t.TempDir()
	runner, err := NewRunner(databaseHandle, Options{
		Supervisor: workers.NewSupervisor(workers.SupervisorOptions{
			Factory: factory, Resolver: resolver, InitializationTimeout: time.Second,
			ProcessShutdownTimeout: 100 * time.Millisecond,
		}),
		GitHubWorker: workers.ProcessSpec{Command: "github-live-script"},
		RunRoot:      runRoot, FixtureRoot: fixtureRoot, LeaseTTL: time.Minute,
		OTPProvider: provider, SecretResolver: resolver,
	})
	if err != nil {
		t.Fatalf("create live pipeline runner: %v", err)
	}
	return &githubLivePipelineFixture{
		database: databaseHandle, runner: runner, job: job, attempt: attempt,
		identities:    identities.NewService(databaseHandle, identities.ServiceOptions{}),
		workerFactory: factory, runRoot: runRoot,
		profileConfig: profileConfig,
	}
}

func (fixture *githubLivePipelineFixture) seedLiveSession(t *testing.T, state string) {
	t.Helper()
	service := jobs.NewService(fixture.database, jobs.ServiceOptions{})
	job, err := service.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey: strings.Repeat("e", 64), Protocol: "gh-session",
		JobType: "fixture.session.seed", ProfileRevisionID: fixture.job.ProfileRevisionID,
		ResolvedConfig: map[string]any{},
	})
	if err != nil {
		t.Fatalf("create session seed job: %v", err)
	}
	attempt, err := service.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start session seed attempt: %v", err)
	}
	artifactRef := "seed/github-session.json"
	artifactPath := filepath.Join(fixture.runRoot, filepath.FromSlash(artifactRef))
	if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
		t.Fatalf("create session seed artifact directory: %v", err)
	}
	if err := os.WriteFile(artifactPath, emptyLiveStorageState(), 0o600); err != nil {
		t.Fatalf("write session seed artifact: %v", err)
	}
	data := map[string]any{
		"identityRef": "identity-live", "storageStateArtifactRef": artifactRef,
	}
	browser, _ := fixture.profileConfig["githubSession"].(map[string]any)["browser"].(map[string]any)
	if affinity, _ := browser["proxyResourceId"].(string); affinity != "" {
		data["proxyAffinityRef"] = affinity
	}
	if _, err := resources.NewStore(fixture.database, resources.StoreOptions{}).Apply(
		context.Background(), resources.ApplyInput{
			JobID: job.ID, AttemptID: attempt.ID, ProfileRevisionID: fixture.job.ProfileRevisionID,
			RunDirectory: fixture.runRoot,
			Updates: []contracts.ResourceUpdate{{
				ResourceType: "github-session",
				ResourceID:   liveGitHubSessionID(fixture.job.ProfileRevisionID, "identity-live"),
				Action:       "create", State: state,
				Data: data,
			}},
		},
	); err != nil {
		t.Fatalf("seed live session resource: %v", err)
	}
}

func (fixture *githubLivePipelineFixture) newLifecycleJob(
	t *testing.T,
	jobType string,
	idempotencyCharacter string,
	handler liveWorkerHandler,
) (jobs.Job, jobs.Attempt) {
	t.Helper()
	fixture.workerFactory.AddHandler(handler)
	service := jobs.NewService(fixture.database, jobs.ServiceOptions{})
	job, err := service.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey: strings.Repeat(idempotencyCharacter, 64),
		Protocol:       "gh-session", JobType: jobType, ProfileRevisionID: fixture.job.ProfileRevisionID,
		ResolvedConfig: map[string]any{"config": fixture.profileConfig},
	})
	if err != nil {
		t.Fatalf("create %s job: %v", jobType, err)
	}
	attempt, err := service.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start %s attempt: %v", jobType, err)
	}
	return job, attempt
}

func (fixture *githubLivePipelineFixture) assertReservationAndLeases() error {
	var state string
	if err := fixture.database.QueryRow(`
		SELECT state FROM identity_reservations WHERE identity_ref = 'identity-live'`,
	).Scan(&state); err != nil || state != "reserved" {
		return fmt.Errorf("reservation state=%q error=%v", state, err)
	}
	rows, err := fixture.database.Query(`
		SELECT resource_type || ':' || resource_id
		FROM resource_leases
		WHERE owner_attempt_id = ? AND released_at IS NULL
		ORDER BY resource_type, resource_id`, fixture.attempt.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	var leased []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return err
		}
		leased = append(leased, value)
	}
	want := []string{"github-identity:identity-live", "mailbox:mailbox-live", "proxy:proxy-live"}
	if !reflect.DeepEqual(leased, want) {
		return fmt.Errorf("active leases=%v want %v", leased, want)
	}
	return rows.Err()
}

func (fixture *githubLivePipelineFixture) assertNoActiveLeases(t *testing.T) {
	t.Helper()
	fixture.assertNoActiveLeasesFor(t, fixture.attempt.ID)
}

func (fixture *githubLivePipelineFixture) assertNoActiveLeasesFor(t *testing.T, attemptID string) {
	t.Helper()
	var count int
	if err := fixture.database.QueryRow(`
		SELECT COUNT(*) FROM resource_leases
		WHERE owner_attempt_id = ? AND released_at IS NULL`, attemptID,
	).Scan(&count); err != nil || count != 0 {
		t.Fatalf("active live leases=%d error=%v", count, err)
	}
}

func (fixture *githubLivePipelineFixture) assertNoBrokerFiles(t *testing.T) {
	t.Helper()
	if err := filepath.Walk(fixture.runRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.Name() == "broker" || info.Name() == "capability.sock" {
			return fmt.Errorf("broker path remains: %s", path)
		}
		return nil
	}); err != nil {
		t.Fatalf("inspect live broker cleanup: %v", err)
	}
}

type livePipelineOTPProvider struct {
	events       *lockedEvents
	assertReady  func() error
	cancel       context.CancelFunc
	prepareError error
	prepareCalls int
	pollCalls    int
}

func (provider *livePipelineOTPProvider) SupportsMode(mode string) bool {
	return provider != nil && mode == "live"
}

func (provider *livePipelineOTPProvider) Prepare(_ context.Context, input OTPPrepareInput) (OTPPrepareResult, error) {
	provider.prepareCalls++
	if input.Mode != "live" || input.ProviderTask != "mail.otp.poll" ||
		input.IdentityRef != "identity-live" ||
		input.MailboxLease.ResourceType != "mailbox" || input.MailboxLease.ResourceID != "mailbox-live" ||
		input.AddressSecretReference.String() != "env://LIVE_GITHUB_EMAIL" {
		return OTPPrepareResult{}, errors.New("live OTP preparation boundary is invalid")
	}
	if provider.assertReady != nil {
		if err := provider.assertReady(); err != nil {
			return OTPPrepareResult{}, err
		}
	}
	if provider.cancel != nil {
		provider.cancel()
	}
	if provider.prepareError != nil {
		return OTPPrepareResult{}, provider.prepareError
	}
	if provider.events != nil {
		provider.events.add("prepare")
	}
	return OTPPrepareResult{Snapshot: "live-snapshot"}, nil
}

func (provider *livePipelineOTPProvider) PollAndClaim(_ context.Context, input OTPPollInput) (OTPClaimResult, error) {
	provider.pollCalls++
	if provider.events != nil {
		provider.events.add("poll:" + input.Purpose)
	}
	if input.Snapshot != "live-snapshot" {
		return OTPClaimResult{}, errors.New("live OTP snapshot mismatch")
	}
	return OTPClaimResult{SecretReference: secrets.Reference{
		Scheme: secrets.SchemeEnv, Locator: "KEYPOOL_TEST_LIVE_OTP",
	}}, nil
}

type fixtureLiveRequestExpectation struct {
	identityRef string
	mailboxID   string
	proxyID     string
}

func countLiveRequestLease(request contracts.JobRequest, resourceType, resourceID string) int {
	count := 0
	for _, lease := range request.Leases {
		if lease.ResourceType == resourceType && (resourceID == "" || lease.ResourceID == resourceID) {
			count++
		}
	}
	return count
}

func assertGitHubLiveRequest(request contracts.JobRequest, want fixtureLiveRequestExpectation) error {
	if request.Config["mode"] != "live" || request.TaskType != "github.session.produce" ||
		request.Config["sessionResourceId"] != liveGitHubSessionID(request.ProfileRevisionID, want.identityRef) ||
		request.Config["mailboxResourceId"] != want.mailboxID || request.Config["username"] != "live-user" {
		return fmt.Errorf("live worker config identity is invalid")
	}
	for _, forbidden := range []string{"fixture", "sessionId", "lifecycleFixtureRef", "otpSecretRef"} {
		if _, exists := request.Config[forbidden]; exists {
			return fmt.Errorf("live worker config contains fixture field")
		}
	}
	identity, _ := request.Config["identity"].(map[string]any)
	if identity["identityRef"] != want.identityRef || identity["emailSecret"] != "github.email" ||
		identity["passwordSecret"] != "github.password" ||
		request.TransientSecrets["github.email"] != liveEmailValue ||
		request.TransientSecrets["github.password"] != livePasswordValue {
		return fmt.Errorf("live identity boundary is invalid")
	}
	otp, _ := request.Config["otp"].(map[string]any)
	if otp["providerTask"] != "mail.otp.poll" {
		return fmt.Errorf("live OTP boundary is invalid")
	}
	browser, _ := request.Config["browser"].(map[string]any)
	if browser["proxyPolicy"] != "required" || browser["proxyResourceId"] != want.proxyID ||
		browser["proxySecret"] != "github.proxy" ||
		request.TransientSecrets["github.proxy"] != liveProxyValue {
		return fmt.Errorf("live proxy boundary is invalid")
	}
	leasing := make([]string, 0, len(request.Leases))
	for _, lease := range request.Leases {
		leasing = append(leasing, lease.ResourceType+":"+lease.ResourceID)
	}
	sort.Strings(leasing)
	wantLeases := []string{
		"github-identity:" + want.identityRef,
		"mailbox:" + want.mailboxID,
		"proxy:" + want.proxyID,
	}
	if !reflect.DeepEqual(leasing, wantLeases) {
		return fmt.Errorf("live worker leases are invalid")
	}
	return nil
}

func exchangeLiveBroker(request contracts.JobRequest, identityRef, purpose string) error {
	token := request.TransientSecrets[GitHubBrokerTokenInput()]
	connection, err := net.DialTimeout(
		"unix", filepath.Join(request.RunDirectory, filepath.FromSlash(attemptbroker.SocketRelativePath)), time.Second,
	)
	if err != nil {
		return err
	}
	defer connection.Close()
	frame, _ := json.Marshal(map[string]string{
		"schemaVersion": "v1", "operation": attemptbroker.OperationMailOTPPoll,
		"capabilityToken": token, "identityRef": identityRef,
		"purpose": purpose,
	})
	if _, err := connection.Write(append(frame, '\n')); err != nil {
		return err
	}
	responseFrame, err := bufio.NewReader(io.LimitReader(
		connection, attemptbroker.MaxFrameBytes+2,
	)).ReadBytes('\n')
	if err != nil {
		return err
	}
	var response attemptbroker.Response
	if err := json.Unmarshal(responseFrame[:len(responseFrame)-1], &response); err != nil {
		return err
	}
	if !response.OK || response.Code != liveOTPValue {
		return fmt.Errorf("live OTP broker response is invalid")
	}
	return nil
}

func exchangeLiveChallengeBroker(request contracts.JobRequest, identityRef string) error {
	token := request.TransientSecrets[GitHubChallengeBrokerTokenInput()]
	connection, err := net.DialTimeout(
		"unix", filepath.Join(request.RunDirectory, filepath.FromSlash(attemptbroker.SocketRelativePath)), time.Second,
	)
	if err != nil {
		return err
	}
	defer connection.Close()
	frame, _ := json.Marshal(map[string]any{
		"schemaVersion": "v1", "operation": attemptbroker.OperationChallengeSolve,
		"capabilityToken": token, "identityRef": identityRef,
		"purpose": attemptbroker.PurposeGitHubSignup,
		"challenge": map[string]any{
			"schemaVersion": "v1", "type": attemptbroker.ChallengeTurnstile,
			"websiteURL": "https://github.com/account_verifications",
			"siteKey":    "0x4AAAAAAFixtureKey", "metadata": map[string]string{"action": "signup"},
		},
	})
	if _, err := connection.Write(append(frame, '\n')); err != nil {
		return err
	}
	responseFrame, err := bufio.NewReader(io.LimitReader(
		connection, attemptbroker.MaxFrameBytes+2,
	)).ReadBytes('\n')
	if err != nil {
		return err
	}
	var response attemptbroker.Response
	if err := json.Unmarshal(responseFrame[:len(responseFrame)-1], &response); err != nil {
		return err
	}
	if !response.OK || response.Solution == nil || response.Solution.Kind != attemptbroker.SolutionToken ||
		response.Solution.Token != "FIXTURE.PIPELINE.CHALLENGE.TOKEN" {
		return fmt.Errorf("live challenge broker response is invalid")
	}
	return nil
}

type pinnedPipelineChallengeProvider struct {
	proxy        []byte
	prepareCalls int
	attempt      pinnedPipelineChallengeAttempt
}

func (provider *pinnedPipelineChallengeProvider) Prepare(
	_ context.Context,
	input ChallengePrepareInput,
) (ChallengeAttempt, error) {
	provider.prepareCalls++
	if input.BrowserProxy.Policy != "required" || input.BrowserProxy.Lease == nil ||
		input.BrowserProxy.Lease.ResourceID != "proxy-live" ||
		input.BrowserProxy.SecretReference == nil ||
		input.BrowserProxy.SecretReference.String() != "env://KEYPOOL_TEST_LIVE_PROXY" {
		return nil, ErrChallengeProviderFailed
	}
	input.Redactor.AddSecret(provider.proxy)
	provider.attempt.proxy = provider.proxy
	return &provider.attempt, nil
}

type pinnedPipelineChallengeAttempt struct {
	proxy      []byte
	solveCalls int
}

func (attempt *pinnedPipelineChallengeAttempt) RuntimeSecrets() map[string][]byte {
	return map[string][]byte{githubProxyInput: attempt.proxy}
}

func (attempt *pinnedPipelineChallengeAttempt) Solve(
	_ context.Context,
	request attemptbroker.ChallengeRequest,
) (attemptbroker.ChallengeSolution, error) {
	attempt.solveCalls++
	if request.IdentityRef != "identity-live" ||
		request.Purpose != attemptbroker.PurposeGitHubSignup ||
		request.Challenge.Type != attemptbroker.ChallengeTurnstile {
		return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
			"invalid_config", "invalid_request",
		)
	}
	return attemptbroker.ChallengeSolution{
		Kind: attemptbroker.SolutionToken, Token: []byte("FIXTURE.PIPELINE.CHALLENGE.TOKEN"),
	}, nil
}

func githubLiveWorkerResult(
	request contracts.JobRequest,
	status string,
	jobError *contracts.JobError,
	updates []contracts.ResourceUpdate,
) contracts.JobResult {
	if updates == nil {
		updates = []contracts.ResourceUpdate{}
	}
	result := contracts.JobResult{
		SchemaVersion: "v1", JobID: request.JobID, AttemptID: request.AttemptID,
		Status: status, Outputs: []map[string]any{}, ResourceUpdates: updates,
		Diagnostics: contracts.Diagnostics{Summary: "live fixture result", ArtifactRefs: []string{}},
		Retry:       contracts.RetryAdvice{Recommended: jobError != nil && jobError.Retryable},
		Error:       jobError,
	}
	for _, update := range updates {
		if artifact, _ := update.Data["storageStateArtifactRef"].(string); artifact != "" {
			result.Diagnostics.ArtifactRefs = append(result.Diagnostics.ArtifactRefs, artifact)
		}
	}
	return result
}

type liveWorkerHandler func(contracts.JobRequest) (contracts.JobResult, error)

type liveScriptProcessFactory struct {
	mutex    sync.Mutex
	handlers []liveWorkerHandler
	starts   int
}

func (factory *liveScriptProcessFactory) Start(context.Context, workers.ProcessSpec) (workers.Process, error) {
	factory.mutex.Lock()
	index := factory.starts
	factory.starts++
	if index >= len(factory.handlers) {
		factory.mutex.Unlock()
		return nil, errors.New("unexpected live worker dispatch")
	}
	handler := factory.handlers[index]
	factory.mutex.Unlock()
	return newLiveScriptProcess(handler), nil
}

func (factory *liveScriptProcessFactory) StartCount() int {
	factory.mutex.Lock()
	defer factory.mutex.Unlock()
	return factory.starts
}

func (factory *liveScriptProcessFactory) AddHandler(handler liveWorkerHandler) {
	factory.mutex.Lock()
	defer factory.mutex.Unlock()
	factory.handlers = append(factory.handlers, handler)
}

type liveScriptProcess struct {
	stdin       *io.PipeWriter
	stdout      *io.PipeReader
	stderr      *io.PipeReader
	workerInput *io.PipeReader
	workerOut   *io.PipeWriter
	workerErr   *io.PipeWriter
	done        chan error
	killOnce    sync.Once
}

func newLiveScriptProcess(handler liveWorkerHandler) *liveScriptProcess {
	workerInput, controllerInput := io.Pipe()
	controllerOutput, workerOutput := io.Pipe()
	controllerError, workerError := io.Pipe()
	process := &liveScriptProcess{
		stdin: controllerInput, stdout: controllerOutput, stderr: controllerError,
		workerInput: workerInput, workerOut: workerOutput, workerErr: workerError,
		done: make(chan error, 1),
	}
	go func() {
		err := runLiveWorkerScript(workers.NewCodec(workerInput, workerOutput), handler)
		_ = workerInput.Close()
		_ = workerOutput.Close()
		_ = workerError.Close()
		process.done <- err
		close(process.done)
	}()
	return process
}

func (process *liveScriptProcess) Stdin() io.WriteCloser { return process.stdin }
func (process *liveScriptProcess) Stdout() io.ReadCloser { return process.stdout }
func (process *liveScriptProcess) Stderr() io.ReadCloser { return process.stderr }
func (process *liveScriptProcess) Wait() error           { return <-process.done }
func (process *liveScriptProcess) Kill() error {
	process.killOnce.Do(func() {
		_ = process.stdin.Close()
		_ = process.stdout.Close()
		_ = process.stderr.Close()
		_ = process.workerInput.Close()
		_ = process.workerOut.Close()
		_ = process.workerErr.Close()
	})
	return nil
}

func runLiveWorkerScript(codec *workers.Codec, handler liveWorkerHandler) error {
	initialize, err := codec.Read()
	if err != nil {
		return err
	}
	if initialize.Method != workers.MethodInitialize {
		return fmt.Errorf("method=%s want initialize", initialize.Method)
	}
	manifest := contracts.WorkerManifest{
		SchemaVersion: "v1", WorkerID: "github-live-script", WorkerVersion: "1.0.0",
		ProtocolVersions: []string{workers.ProtocolV1},
		Capabilities: []contracts.WorkerCapability{{
			Name: "github.session.produce", Version: "v1", Modes: []string{"live"},
		}, {
			Name: "github.session.verify", Version: "v1", Modes: []string{"live"},
		}, {
			Name: "github.session.refresh", Version: "v1", Modes: []string{"live"},
		}, {
			Name: "site.oauth.consume", Version: "v1", Modes: []string{"live"},
		}},
		TaskSchemas: map[string]contracts.TaskSchema{
			"github.session.produce": {
				Request: "https://schemas.keypool-orchestrator.invalid/tasks/github-live-request.json",
				Result:  "https://schemas.keypool-orchestrator.invalid/tasks/github-live-result.json",
			},
			"github.session.verify": {
				Request: "https://schemas.keypool-orchestrator.invalid/tasks/github-live-verify-request.json",
				Result:  "https://schemas.keypool-orchestrator.invalid/tasks/github-live-verify-result.json",
			},
			"github.session.refresh": {
				Request: "https://schemas.keypool-orchestrator.invalid/tasks/github-live-refresh-request.json",
				Result:  "https://schemas.keypool-orchestrator.invalid/tasks/github-live-refresh-result.json",
			},
			"site.oauth.consume": {
				Request: "https://schemas.keypool-orchestrator.invalid/tasks/site-oauth-live-request.json",
				Result:  "https://schemas.keypool-orchestrator.invalid/tasks/site-oauth-live-result.json",
			},
		},
	}
	if err := codec.Write(workers.Message{
		JSONRPC: "2.0", ID: initialize.ID,
		Result: liveRawJSON(workers.InitializeResult{ProtocolVersion: workers.ProtocolV1, Manifest: manifest}),
	}); err != nil {
		return err
	}
	execute, err := codec.Read()
	if err != nil {
		return err
	}
	if execute.Method != workers.MethodExecute {
		return fmt.Errorf("method=%s want execute", execute.Method)
	}
	var request contracts.JobRequest
	if err := json.Unmarshal(execute.Params, &request); err != nil {
		return err
	}
	if err := codec.Write(workers.Message{
		JSONRPC: "2.0", ID: execute.ID, Result: liveRawJSON(workers.ExecuteAck{Accepted: true}),
	}); err != nil {
		return err
	}
	result, err := handler(request)
	if err != nil {
		return err
	}
	return codec.Write(workers.Message{
		JSONRPC: "2.0", Method: workers.NotificationResult, Params: liveRawJSON(result),
	})
}

func liveRawJSON(value any) json.RawMessage {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return encoded
}
