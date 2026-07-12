package proxy

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestNewManagerRejectsSymlinkSecretRootWithoutChangingTargetMode(t *testing.T) {
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "proxy.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open proxy database: %v", err)
	}
	defer databaseHandle.Close()
	target := filepath.Join(t.TempDir(), "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatalf("create proxy target: %v", err)
	}
	root := filepath.Join(t.TempDir(), "proxy-secrets")
	if err := os.Symlink(target, root); err != nil {
		t.Fatalf("link proxy secret root: %v", err)
	}
	_, err = NewManager(databaseHandle, ManagerOptions{
		Resolver: &countingResolver{}, SecretRoot: root,
	})
	if err == nil {
		t.Fatalf("symlink proxy secret root error=%v", err)
	}
	info, statErr := os.Stat(target)
	if statErr != nil {
		t.Fatalf("stat symlink target: %v", statErr)
	}
	if info.Mode().Perm() != 0o755 {
		t.Fatalf("symlink target mode=%#o", info.Mode().Perm())
	}
}

func TestRotatingGatewayHonorsCapacityAndKeepsResolvedURLTransient(t *testing.T) {
	fixture := newManagerFixture(t, map[string][]byte{
		"env://PROXY_GATEWAY": []byte(fixtureCredentialedProxyURL(
			"fixture-user", "fixture-pass", "127.0.0.1:8080",
		)),
	})
	config := proxyProfile(t, "proxy-rotating-gateway", map[string]any{
		"resource_id": "gateway-us", "gateway_url_ref": "env://PROXY_GATEWAY",
		"tags": []string{"region-us", "residential"}, "site_ids": []string{"github.com"},
		"capacity": 2,
	})
	owners := []managerOwner{fixture.newOwner(t), fixture.newOwner(t), fixture.newOwner(t)}
	input := func(owner managerOwner) AcquireInput {
		return AcquireInput{
			Policy: PolicyRequired, JobID: owner.job.ID, AttemptID: owner.attempt.ID,
			ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
			ProviderID: "proxy-rotating-gateway", SiteID: "github.com",
			RequiredTags: []string{"region-us"}, TTL: time.Minute,
		}
	}

	first, err := fixture.manager.Acquire(context.Background(), input(owners[0]))
	if err != nil {
		t.Fatalf("acquire first gateway slot: %v", err)
	}
	second, err := fixture.manager.Acquire(context.Background(), input(owners[1]))
	if err != nil {
		t.Fatalf("acquire second gateway slot: %v", err)
	}
	if first.Direct || second.Direct || first.ResourceID == "" || first.ResourceID != second.ResourceID ||
		first.Lease.ID == second.Lease.ID || first.LeaseSlot == second.LeaseSlot ||
		string(first.URL) != string(second.URL) {
		t.Fatalf("gateway bindings first=%#v second=%#v", first, second)
	}
	if _, err := fixture.manager.Acquire(context.Background(), input(owners[2])); !errors.Is(err, ErrNoUsableProxy) {
		t.Fatalf("exhausted gateway error=%v want ErrNoUsableProxy", err)
	}
	if fixture.resolver.calls() != 2 {
		t.Fatalf("resolver calls=%d want one per acquired binding", fixture.resolver.calls())
	}
	assertNoPersistedProxyValue(t, fixture.database, string(first.URL))

	if err := fixture.manager.Release(context.Background(), first, Outcome{
		Kind: OutcomeNeutral, ReasonCode: "attempt_complete",
	}); err != nil {
		t.Fatalf("release first gateway slot: %v", err)
	}
	reacquired, err := fixture.manager.Acquire(context.Background(), input(owners[2]))
	if err != nil {
		t.Fatalf("reacquire released gateway slot: %v", err)
	}
	if reacquired.ResourceID != second.ResourceID || reacquired.LeaseSlot != first.LeaseSlot {
		t.Fatalf("reacquired binding=%#v first=%#v", reacquired, first)
	}
	if !allZero(first.URL) {
		t.Fatalf("released proxy URL was not wiped: %q", first.URL)
	}
}

func TestStaticPoolFiltersTagsSitesAndOnlyAttributesExplicitFailures(t *testing.T) {
	fixture := newManagerFixture(t, map[string][]byte{
		"env://PROXY_US": []byte("http://127.0.0.1:8081"),
		"env://PROXY_EU": []byte("http://127.0.0.1:8082"),
	})
	config := proxyProfile(t, "proxy-static-secret", map[string]any{
		"resources": []map[string]any{
			{
				"id": "static-us", "url_ref": "env://PROXY_US", "capacity": 1,
				"tags": []string{"region-us", "residential"}, "site_ids": []string{"github.com"},
			},
			{
				"id": "static-eu", "url_ref": "env://PROXY_EU", "capacity": 1,
				"tags": []string{"region-eu"}, "site_ids": []string{"site-fixture"},
			},
		},
	})
	owner := fixture.newOwner(t)
	input := AcquireInput{
		Policy: PolicyRequired, JobID: owner.job.ID, AttemptID: owner.attempt.ID,
		ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
		ProviderID: "proxy-static-secret", SiteID: "github.com",
		RequiredTags: []string{"residential", "region-us"}, TTL: time.Minute,
	}
	binding, err := fixture.manager.Acquire(context.Background(), input)
	if err != nil {
		t.Fatalf("acquire tagged static proxy: %v", err)
	}
	if string(binding.URL) != "http://127.0.0.1:8081" {
		t.Fatalf("selected static proxy=%q", binding.URL)
	}
	if err := fixture.manager.Release(context.Background(), binding, Outcome{
		Kind: OutcomeFailure, ProxyAttributable: false, ReasonCode: "site_rejected",
	}); err != nil {
		t.Fatalf("release neutral site failure: %v", err)
	}
	state := fixture.proxyState(t, binding.ResourceID)
	if state.failureCount != 0 || state.failureStreak != 0 || state.cooldownUntil.Valid {
		t.Fatalf("neutral failure changed proxy health: %#v", state)
	}

	owner = fixture.newOwner(t)
	input.JobID, input.AttemptID = owner.job.ID, owner.attempt.ID
	binding, err = fixture.manager.Acquire(context.Background(), input)
	if err != nil {
		t.Fatalf("reacquire static proxy: %v", err)
	}
	if err := fixture.manager.Release(context.Background(), binding, Outcome{
		Kind: OutcomeFailure, ProxyAttributable: true, ReasonCode: "proxy_connect_failed",
	}); err != nil {
		t.Fatalf("release attributable proxy failure: %v", err)
	}
	state = fixture.proxyState(t, binding.ResourceID)
	if state.failureCount != 1 || state.failureStreak != 1 || !state.cooldownUntil.Valid {
		t.Fatalf("attributable failure state=%#v", state)
	}
	owner = fixture.newOwner(t)
	input.JobID, input.AttemptID = owner.job.ID, owner.attempt.ID
	if _, err := fixture.manager.Acquire(context.Background(), input); !errors.Is(err, ErrNoUsableProxy) {
		t.Fatalf("cooldown acquisition error=%v want ErrNoUsableProxy", err)
	}

	fixture.now = fixture.now.Add(31 * time.Second)
	binding, err = fixture.manager.Acquire(context.Background(), input)
	if err != nil {
		t.Fatalf("acquire after cooldown: %v", err)
	}
	if err := fixture.manager.Release(context.Background(), binding, Outcome{
		Kind: OutcomeSuccess, ProxyAttributable: true, ReasonCode: "browser_completed",
	}); err != nil {
		t.Fatalf("release successful proxy: %v", err)
	}
	state = fixture.proxyState(t, binding.ResourceID)
	if state.successCount != 1 || state.failureStreak != 0 || state.cooldownUntil.Valid {
		t.Fatalf("success did not reset proxy health: %#v", state)
	}
}

func TestGatewayConcurrentAcquisitionNeverExceedsDeclaredCapacity(t *testing.T) {
	fixture := newManagerFixture(t, map[string][]byte{
		"env://PROXY_GATEWAY": []byte("socks5://127.0.0.1:1080"),
	})
	config := proxyProfile(t, "proxy-rotating-gateway", map[string]any{
		"resource_id": "gateway-capacity", "gateway_url_ref": "env://PROXY_GATEWAY",
		"tags": []string{"shared"}, "site_ids": []string{}, "capacity": 3,
	})
	owners := make([]managerOwner, 0, 12)
	for range 12 {
		owners = append(owners, fixture.newOwner(t))
	}
	type result struct {
		binding *Binding
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, len(owners))
	for _, owner := range owners {
		owner := owner
		go func() {
			<-start
			binding, err := fixture.manager.Acquire(context.Background(), AcquireInput{
				Policy: PolicyRequired, JobID: owner.job.ID, AttemptID: owner.attempt.ID,
				ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
				ProviderID: "proxy-rotating-gateway", SiteID: "github.com",
				RequiredTags: []string{"shared"}, TTL: time.Minute,
			})
			results <- result{binding: binding, err: err}
		}()
	}
	close(start)
	successes := 0
	for range owners {
		result := <-results
		switch {
		case result.err == nil:
			successes++
		case errors.Is(result.err, ErrNoUsableProxy):
		default:
			t.Fatalf("concurrent acquisition error=%v", result.err)
		}
	}
	if successes != 3 {
		t.Fatalf("concurrent gateway successes=%d want capacity 3", successes)
	}
}

func TestExtractionAPIStagesBoundedOwnerOnlyReferencesAndUsesTTLCache(t *testing.T) {
	fixture := newManagerFixture(t, map[string][]byte{
		"env://EXTRACT_AUTH": []byte("FIXTURE_EXTRACTION_AUTH"),
	})
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls++
		if request.Method != http.MethodGet || request.Header.Get("Authorization") != "Bearer FIXTURE_EXTRACTION_AUTH" {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(writer, `{"proxies":[{"id":"extract-a","url":%q},{"id":"extract-b","url":"socks5://127.0.0.1:1081"}]}`,
			fixtureCredentialedProxyURL("fixture-user", "fixture-pass", "127.0.0.1:8011"))
	}))
	defer server.Close()
	config := proxyProfile(t, "proxy-extraction-api", map[string]any{
		"endpoint": server.URL, "allow_insecure_http": true, "auth_ref": "env://EXTRACT_AUTH",
		"timeout_ms": 1000, "max_response_bytes": 4096, "ttl_seconds": 30,
		"capacity": 1, "tags": []string{"region-us"}, "site_ids": []string{"github.com"},
	})
	firstOwner := fixture.newOwner(t)
	first, err := fixture.manager.Acquire(context.Background(), AcquireInput{
		Policy: PolicyRequired, JobID: firstOwner.job.ID, AttemptID: firstOwner.attempt.ID,
		ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
		ProviderID: "proxy-extraction-api", SiteID: "github.com",
		RequiredTags: []string{"region-us"}, TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("acquire extracted proxy: %v", err)
	}
	if calls != 1 || first.ProviderKind != "extraction-api" || first.ResourceID == "" ||
		(string(first.URL) != fixtureCredentialedProxyURL("fixture-user", "fixture-pass", "127.0.0.1:8011") &&
			string(first.URL) != "socks5://127.0.0.1:1081") {
		t.Fatalf("first extraction binding=%#v calls=%d", first, calls)
	}
	firstURL := string(first.URL)
	var materialRef string
	if err := fixture.database.QueryRow(`SELECT material_ref FROM resources WHERE id = ?`, first.ResourceID).Scan(&materialRef); err != nil {
		t.Fatalf("load extracted material reference: %v", err)
	}
	if !strings.HasPrefix(materialRef, "file://") {
		t.Fatalf("extracted proxy material reference=%q", materialRef)
	}
	info, err := os.Stat(strings.TrimPrefix(materialRef, "file://"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("extracted proxy material mode=%#o error=%v", info.Mode().Perm(), err)
	}
	if err := fixture.manager.Release(context.Background(), first, Outcome{
		Kind: OutcomeNeutral, ReasonCode: "attempt_complete",
	}); err != nil {
		t.Fatalf("release extracted proxy: %v", err)
	}
	assertNoPersistedProxyValue(t, fixture.database, firstURL)
	secondOwner := fixture.newOwner(t)
	second, err := fixture.manager.Acquire(context.Background(), AcquireInput{
		Policy: PolicyRequired, JobID: secondOwner.job.ID, AttemptID: secondOwner.attempt.ID,
		ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
		ProviderID: "proxy-extraction-api", SiteID: "github.com",
		RequiredTags: []string{"region-us"}, TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("reuse extracted proxy cache: %v", err)
	}
	if calls != 1 || second.ProviderKind != "extraction-api" || second.ResourceID == "" ||
		(string(second.URL) != fixtureCredentialedProxyURL("fixture-user", "fixture-pass", "127.0.0.1:8011") &&
			string(second.URL) != "socks5://127.0.0.1:1081") {
		t.Fatalf("cached extraction second=%#v calls=%d", second, calls)
	}
	if err := fixture.manager.Release(context.Background(), second, Outcome{
		Kind: OutcomeNeutral, ReasonCode: "attempt_complete",
	}); err != nil {
		t.Fatalf("release cached extracted proxy: %v", err)
	}
	fixture.now = fixture.now.Add(31 * time.Second)
	thirdOwner := fixture.newOwner(t)
	if _, err := fixture.manager.Acquire(context.Background(), AcquireInput{
		Policy: PolicyRequired, JobID: thirdOwner.job.ID, AttemptID: thirdOwner.attempt.ID,
		ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
		ProviderID: "proxy-extraction-api", SiteID: "github.com",
		RequiredTags: []string{"region-us"}, TTL: time.Minute,
	}); err != nil {
		t.Fatalf("refresh expired extraction cache: %v", err)
	}
	if calls != 2 {
		t.Fatalf("extraction calls after TTL=%d want 2", calls)
	}
}

func TestExtractionSecretStagingRemovesPartialFilesOnFailure(t *testing.T) {
	fixture := newManagerFixture(t, nil)
	_, err := fixture.manager.stageExtractionSecrets(providerSelection{
		providerKey: "proxy-extraction-api-fixture",
	}, []fetchedExtractionItem{
		{configuredID: "valid-first", value: []byte("http://127.0.0.1:8011")},
		{configuredID: "invalid-second", value: []byte("not-a-proxy-url")},
	})
	if !errors.Is(err, ErrInvalidConfiguration) {
		t.Fatalf("partial staging error=%v want ErrInvalidConfiguration", err)
	}
	entries, readErr := os.ReadDir(fixture.manager.secretRoot)
	if readErr != nil || len(entries) != 0 {
		t.Fatalf("partial staging left files=%v error=%v", entries, readErr)
	}
}

func TestExtractionRefreshDoesNotOverwriteMaterialUsedByActiveLease(t *testing.T) {
	fixture := newManagerFixture(t, nil)
	proxyURL := fixtureCredentialedProxyURL("fixture-user", "first", "127.0.0.1:8011")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(writer, `{"proxies":[{"id":"stable-id","url":%q}]}`, proxyURL)
	}))
	defer server.Close()
	config := proxyProfile(t, "proxy-extraction-api", map[string]any{
		"endpoint": server.URL, "allow_insecure_http": true, "timeout_ms": 1000,
		"max_response_bytes": 4096, "ttl_seconds": 1, "capacity": 2,
		"tags": []string{}, "site_ids": []string{},
	})
	acquire := func(owner managerOwner) *Binding {
		t.Helper()
		binding, err := fixture.manager.Acquire(context.Background(), AcquireInput{
			Policy: PolicyRequired, JobID: owner.job.ID, AttemptID: owner.attempt.ID,
			ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
			ProviderID: "proxy-extraction-api", SiteID: "github.com", TTL: time.Minute,
		})
		if err != nil {
			t.Fatalf("acquire extracted proxy: %v", err)
		}
		return binding
	}
	materialRef := func(resourceID string) string {
		t.Helper()
		var reference string
		if err := fixture.database.QueryRow(
			`SELECT material_ref FROM resources WHERE id = ?`, resourceID,
		).Scan(&reference); err != nil {
			t.Fatalf("load extracted material reference: %v", err)
		}
		return reference
	}

	first := acquire(fixture.newOwner(t))
	firstRef := materialRef(first.ResourceID)
	firstPath := strings.TrimPrefix(firstRef, "file://")
	fixture.now = fixture.now.Add(2 * time.Second)
	proxyURL = fixtureCredentialedProxyURL("fixture-user", "second", "127.0.0.1:8011")
	second := acquire(fixture.newOwner(t))
	secondRef := materialRef(second.ResourceID)
	if first.ResourceID != second.ResourceID || firstRef == secondRef {
		t.Fatalf("refresh resource/ref first=%q/%q second=%q/%q",
			first.ResourceID, firstRef, second.ResourceID, secondRef)
	}
	firstMaterial, err := os.ReadFile(firstPath)
	if err != nil || string(firstMaterial) != fixtureCredentialedProxyURL("fixture-user", "first", "127.0.0.1:8011") {
		t.Fatalf("active lease material=%q error=%v", firstMaterial, err)
	}
	if string(first.URL) != fixtureCredentialedProxyURL("fixture-user", "first", "127.0.0.1:8011") ||
		string(second.URL) != fixtureCredentialedProxyURL("fixture-user", "second", "127.0.0.1:8011") {
		t.Fatalf("pinned URLs first=%q second=%q", first.URL, second.URL)
	}
	if err := fixture.manager.Release(context.Background(), second, Outcome{
		Kind: OutcomeNeutral, ReasonCode: "attempt_complete",
	}); err != nil {
		t.Fatalf("release refreshed proxy: %v", err)
	}
	if _, err := os.Stat(firstPath); err != nil {
		t.Fatalf("old material removed while its lease is active: %v", err)
	}
	if err := fixture.manager.Release(context.Background(), first, Outcome{
		Kind: OutcomeNeutral, ReasonCode: "attempt_complete",
	}); err != nil {
		t.Fatalf("release original proxy: %v", err)
	}
	if _, err := os.Stat(firstPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphaned old material remains after leases release: %v", err)
	}
	if _, err := os.Stat(strings.TrimPrefix(secondRef, "file://")); err != nil {
		t.Fatalf("current material was removed: %v", err)
	}
}

func TestExtractionAPIRejectsRedirectOversizeAndMalformedResponsesWithoutPersisting(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{
			name: "redirect",
			handler: func(writer http.ResponseWriter, request *http.Request) {
				http.Redirect(writer, request, "http://127.0.0.1:1/forbidden", http.StatusFound)
			},
		},
		{
			name: "oversized",
			handler: func(writer http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(writer, `{"proxies":[{"id":"too-large","url":"http://127.0.0.1:8080"}]}`+strings.Repeat("x", 4096))
			},
		},
		{
			name: "duplicate identity",
			handler: func(writer http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(writer, `{"proxies":[{"id":"same","url":"http://127.0.0.1:8080"},{"id":"same","url":"http://127.0.0.1:8081"}]}`)
			},
		},
		{
			name: "unknown response field",
			handler: func(writer http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(writer, `{"proxies":[{"id":"valid","url":"http://127.0.0.1:8080","opaque":"forbidden"}]}`)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newManagerFixture(t, nil)
			server := httptest.NewServer(test.handler)
			defer server.Close()
			owner := fixture.newOwner(t)
			_, err := fixture.manager.Acquire(context.Background(), AcquireInput{
				Policy: PolicyRequired, JobID: owner.job.ID, AttemptID: owner.attempt.ID,
				ProfileRevisionID: fixture.profileID,
				ResolvedConfigJSON: proxyProfile(t, "proxy-extraction-api", map[string]any{
					"endpoint": server.URL, "allow_insecure_http": true, "timeout_ms": 1000,
					"max_response_bytes": 1024, "ttl_seconds": 30, "capacity": 1,
					"tags": []string{}, "site_ids": []string{},
				}),
				ProviderID: "proxy-extraction-api", SiteID: "github.com", TTL: time.Minute,
			})
			if !errors.Is(err, ErrProviderUnavailable) {
				t.Fatalf("invalid extraction response error=%v want ErrProviderUnavailable", err)
			}
			for _, table := range []string{"proxy_providers", "proxy_inventory", "resources"} {
				var count int
				if err := fixture.database.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
					t.Fatalf("count %s: %v", table, err)
				}
				if count != 0 {
					t.Fatalf("invalid extraction persisted %d %s rows", count, table)
				}
			}
			entries, err := os.ReadDir(fixture.manager.secretRoot)
			if err != nil || len(entries) != 0 {
				t.Fatalf("invalid extraction staged files=%v error=%v", entries, err)
			}
		})
	}
}

func TestExtractionCacheDatabaseFailureDoesNotCallProvider(t *testing.T) {
	fixture := newManagerFixture(t, nil)
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		calls++
		_, _ = io.WriteString(writer, `{"proxies":[{"id":"unused","url":"http://127.0.0.1:8080"}]}`)
	}))
	defer server.Close()
	owner := fixture.newOwner(t)
	if err := fixture.database.Close(); err != nil {
		t.Fatalf("close proxy database: %v", err)
	}
	_, err := fixture.manager.Acquire(context.Background(), AcquireInput{
		Policy: PolicyRequired, JobID: owner.job.ID, AttemptID: owner.attempt.ID,
		ProfileRevisionID: fixture.profileID,
		ResolvedConfigJSON: proxyProfile(t, "proxy-extraction-api", map[string]any{
			"endpoint": server.URL, "allow_insecure_http": true, "timeout_ms": 1000,
			"max_response_bytes": 1024, "ttl_seconds": 30, "capacity": 1,
			"tags": []string{}, "site_ids": []string{},
		}),
		ProviderID: "proxy-extraction-api", SiteID: "github.com", TTL: time.Minute,
	})
	if err == nil || calls != 0 {
		t.Fatalf("closed database acquisition error=%v provider calls=%d", err, calls)
	}
}

func TestOptionalProxyFallsBackOnlyBeforeBindingAndRequiredFailsClosed(t *testing.T) {
	fixture := newManagerFixture(t, nil)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	config := proxyProfile(t, "proxy-extraction-api", map[string]any{
		"endpoint": server.URL, "allow_insecure_http": true, "timeout_ms": 1000,
		"max_response_bytes": 1024, "ttl_seconds": 30, "capacity": 1,
		"tags": []string{}, "site_ids": []string{},
	})
	optionalOwner := fixture.newOwner(t)
	optional, err := fixture.manager.Acquire(context.Background(), AcquireInput{
		Policy: PolicyOptional, JobID: optionalOwner.job.ID, AttemptID: optionalOwner.attempt.ID,
		ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
		ProviderID: "proxy-extraction-api", SiteID: "github.com", TTL: time.Minute,
	})
	if err != nil || !optional.Direct || !optional.Fallback || optional.ResourceID != "" || len(optional.URL) != 0 {
		t.Fatalf("optional extraction fallback=%#v error=%v", optional, err)
	}
	requiredOwner := fixture.newOwner(t)
	if _, err := fixture.manager.Acquire(context.Background(), AcquireInput{
		Policy: PolicyRequired, JobID: requiredOwner.job.ID, AttemptID: requiredOwner.attempt.ID,
		ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
		ProviderID: "proxy-extraction-api", SiteID: "github.com", TTL: time.Minute,
	}); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatalf("required extraction error=%v want ErrProviderUnavailable", err)
	}
}

func TestAcquireRequiresExactSelectedProviderIdentity(t *testing.T) {
	fixture := newManagerFixture(t, map[string][]byte{
		"env://PROXY_GATEWAY": []byte("http://127.0.0.1:8080"),
	})
	config := proxyProfile(t, "proxy-rotating-gateway", map[string]any{
		"resource_id": "gateway-id", "gateway_url_ref": "env://PROXY_GATEWAY",
		"tags": []string{}, "site_ids": []string{}, "capacity": 1,
	})
	owner := fixture.newOwner(t)
	input := AcquireInput{
		Policy: PolicyRequired, JobID: owner.job.ID, AttemptID: owner.attempt.ID,
		ProfileRevisionID: fixture.profileID, ResolvedConfigJSON: config,
		SiteID: "github.com", TTL: time.Minute,
	}
	for _, providerID := range []string{"", "proxy-static-secret"} {
		input.ProviderID = providerID
		if _, err := fixture.manager.Acquire(context.Background(), input); !errors.Is(err, ErrInvalidConfiguration) {
			t.Fatalf("provider id %q error=%v want ErrInvalidConfiguration", providerID, err)
		}
	}
	if fixture.resolver.calls() != 0 {
		t.Fatalf("mismatched provider resolved secrets %d times", fixture.resolver.calls())
	}
	for _, table := range []string{"proxy_providers", "proxy_inventory"} {
		var count int
		if err := fixture.database.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if count != 0 {
			t.Fatalf("mismatched provider persisted %d %s rows", count, table)
		}
	}
	input.ProviderID = "proxy-rotating-gateway"
	if _, err := fixture.manager.Acquire(context.Background(), input); err != nil {
		t.Fatalf("acquire exact selected provider: %v", err)
	}
}

type managerFixture struct {
	database  *sql.DB
	manager   *Manager
	resolver  *countingResolver
	profileID string
	now       time.Time
	nextOwner int
}

type managerOwner struct {
	job     jobs.Job
	attempt jobs.Attempt
}

func newManagerFixture(t *testing.T, values map[string][]byte) *managerFixture {
	t.Helper()
	fixture := &managerFixture{
		profileID: "profile-proxy-fixture",
		now:       time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC),
		resolver:  &countingResolver{values: values},
	}
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "proxy.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open proxy database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	fixture.database = databaseHandle
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, 'proxy-fixture', 'v1', '{}', ?, ?)`,
		fixture.profileID, strings.Repeat("a", 64), fixture.now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("insert proxy profile: %v", err)
	}
	fixture.manager, err = NewManager(databaseHandle, ManagerOptions{
		Now: func() time.Time { return fixture.now }, Resolver: fixture.resolver,
		SecretRoot: filepath.Join(t.TempDir(), "proxy-secrets"),
	})
	if err != nil {
		t.Fatalf("create proxy manager: %v", err)
	}
	return fixture
}

func (fixture *managerFixture) newOwner(t *testing.T) managerOwner {
	t.Helper()
	fixture.nextOwner++
	service := jobs.NewService(fixture.database, jobs.ServiceOptions{Now: func() time.Time { return fixture.now }})
	job, err := service.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey: fmt.Sprintf("%064x", fixture.nextOwner), Protocol: "gh-session",
		JobType: "github.session.produce", ProfileRevisionID: fixture.profileID,
		ResolvedConfig: map[string]any{},
	})
	if err != nil {
		t.Fatalf("create proxy owner job: %v", err)
	}
	attempt, err := service.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start proxy owner attempt: %v", err)
	}
	return managerOwner{job: job, attempt: attempt}
}

type proxyHealthState struct {
	successCount  int
	failureCount  int
	failureStreak int
	cooldownUntil sql.NullString
}

func (fixture *managerFixture) proxyState(t *testing.T, resourceID string) proxyHealthState {
	t.Helper()
	var state proxyHealthState
	if err := fixture.database.QueryRow(`
		SELECT success_count, failure_count, failure_streak, cooldown_until
		FROM proxy_inventory WHERE resource_id = ?`, resourceID,
	).Scan(&state.successCount, &state.failureCount, &state.failureStreak, &state.cooldownUntil); err != nil {
		t.Fatalf("load proxy health state: %v", err)
	}
	return state
}

type countingResolver struct {
	mutex  sync.Mutex
	values map[string][]byte
	count  int
}

func (resolver *countingResolver) Resolve(
	ctx context.Context,
	reference secrets.Reference,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	resolver.count++
	if reference.Scheme == secrets.SchemeFile {
		return secrets.NewResolver(secrets.ResolverOptions{}).Resolve(ctx, reference)
	}
	value, exists := resolver.values[reference.String()]
	if !exists {
		return nil, errors.New("fixture secret unavailable")
	}
	return append([]byte(nil), value...), nil
}

func (resolver *countingResolver) calls() int {
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	return resolver.count
}

func proxyProfile(t *testing.T, connectorID string, config map[string]any) string {
	t.Helper()
	encoded, err := json.Marshal(map[string]any{"config": map[string]any{
		"connectors": map[string]any{"proxy": connectorID}, "proxy": config,
	}})
	if err != nil {
		t.Fatalf("encode proxy profile: %v", err)
	}
	return string(encoded)
}

func assertNoPersistedProxyValue(t *testing.T, databaseHandle *sql.DB, value string) {
	t.Helper()
	for _, table := range []string{"resources", "proxy_inventory", "proxy_providers", "resource_leases"} {
		rows, err := databaseHandle.Query("SELECT * FROM " + table)
		if err != nil {
			t.Fatalf("query %s: %v", table, err)
		}
		columns, _ := rows.Columns()
		for rows.Next() {
			values := make([]any, len(columns))
			pointers := make([]any, len(columns))
			for index := range values {
				pointers[index] = &values[index]
			}
			if err := rows.Scan(pointers...); err != nil {
				rows.Close()
				t.Fatalf("scan %s: %v", table, err)
			}
			for _, item := range values {
				if strings.Contains(fmt.Sprint(item), value) {
					rows.Close()
					t.Fatalf("resolved proxy value persisted in %s", table)
				}
			}
		}
		rows.Close()
	}
}

func allZero(value []byte) bool {
	for _, item := range value {
		if item != 0 {
			return false
		}
	}
	return true
}

func fixtureCredentialedProxyURL(user, pass, address string) string {
	return strings.Join([]string{"http://", user, ":", pass, "@", address}, "")
}
