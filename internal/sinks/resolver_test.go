package sinks

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/testserver"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestProfileResolverSelectsConfiguredSinkAndResolvesSecretsPerRequest(t *testing.T) {
	panelA := testserver.NewFakePanel(testserver.FakePanelOptions{
		AdminKey: "FIXTURE_RESOLVER_PANEL_A",
		Groups:   []testserver.PanelGroup{{ID: "11", Name: "Panel A", Platform: "openai"}},
	})
	defer panelA.Close()
	panelB := testserver.NewFakePanel(testserver.FakePanelOptions{
		AdminKey: "FIXTURE_RESOLVER_PANEL_B",
		Groups:   []testserver.PanelGroup{{ID: "22", Name: "Panel B", Platform: "openai"}},
	})
	defer panelB.Close()
	custom := testserver.NewFakeCustomSink(testserver.FakeCustomSinkOptions{
		AuthToken: "FIXTURE_RESOLVER_CUSTOM",
	})
	defer custom.Close()

	databaseHandle := openResolverTestDatabase(t)
	installResolverManifest(t, databaseHandle, "archive-local", "sink-local")
	installResolverManifest(t, databaseHandle, "panel-a", "sink-sub2api")
	installResolverManifest(t, databaseHandle, "panel-b", "sink-sub2api")
	installResolverManifest(t, databaseHandle, "custom-primary", "sink-custom")
	localDirectory := filepath.Join(t.TempDir(), "archive")
	profileRevisionID := "profile-revision-resolver"
	insertResolverProfile(t, databaseHandle, profileRevisionID, map[string]any{
		"sinks": map[string]any{
			"selected": []any{"archive-local", "panel-a", "panel-b", "custom-primary"},
			"archive-local": map[string]any{
				"directory": localDirectory,
			},
			"panel-a": sub2APIResolverConfig(panelA.URL(), "env://FIXTURE_PANEL_A"),
			"panel-b": sub2APIResolverConfig(panelB.URL(), "env://FIXTURE_PANEL_B"),
			"custom-primary": map[string]any{
				"endpoint": custom.URL(),
				"auth_ref": "env://FIXTURE_CUSTOM_AUTH",
				"mapping":  map[string]any{"contract": "fixture-custom/v1"},
			},
		},
	})
	secretResolver := &resolverCountingSecrets{values: map[string]string{
		"env://FIXTURE_PANEL_A":     "FIXTURE_RESOLVER_PANEL_A",
		"env://FIXTURE_PANEL_B":     "FIXTURE_RESOLVER_PANEL_B",
		"env://FIXTURE_CUSTOM_AUTH": "FIXTURE_RESOLVER_CUSTOM",
		"env://FIXTURE_UPSTREAM":    "FIXTURE_RESOLVER_UPSTREAM",
	}}
	resolver, err := NewProfileResolver(databaseHandle, ProfileResolverOptions{
		SecretResolver: secretResolver,
		Client:         &http.Client{Timeout: time.Second},
	})
	if err != nil {
		t.Fatalf("create profile sink resolver: %v", err)
	}

	resolved := make(map[string]Sink)
	for _, sinkID := range []string{"archive-local", "panel-a", "panel-b", "custom-primary"} {
		resolved[sinkID], err = resolver.Resolve(context.Background(), sinkID, profileRevisionID)
		if err != nil {
			t.Fatalf("resolve sink %s: %v", sinkID, err)
		}
	}
	if _, ok := resolved["archive-local"].(*LocalSink); !ok {
		t.Fatalf("local resolution type=%T", resolved["archive-local"])
	}
	if _, ok := resolved["panel-a"].(*Sub2APISink); !ok {
		t.Fatalf("panel A resolution type=%T", resolved["panel-a"])
	}
	if _, ok := resolved["panel-b"].(*Sub2APISink); !ok {
		t.Fatalf("panel B resolution type=%T", resolved["panel-b"])
	}
	if _, ok := resolved["custom-primary"].(*CustomHTTPSink); !ok {
		t.Fatalf("custom resolution type=%T", resolved["custom-primary"])
	}
	if calls := secretResolver.AllCalls(); calls != 0 {
		t.Fatalf("resolver construction resolved secrets: calls=%d", calls)
	}

	groupsA, err := resolved["panel-a"].(*Sub2APISink).DiscoverOptions(context.Background())
	if err != nil {
		t.Fatalf("discover panel A through resolved sink: %v", err)
	}
	groupsB, err := resolved["panel-b"].(*Sub2APISink).DiscoverOptions(context.Background())
	if err != nil {
		t.Fatalf("discover panel B through resolved sink: %v", err)
	}
	if err := resolved["custom-primary"].(*CustomHTTPSink).Health(context.Background()); err != nil {
		t.Fatalf("health custom sink through resolver: %v", err)
	}
	if !reflect.DeepEqual(groupsA, []SinkOption{{ID: "11", Name: "Panel A"}}) ||
		!reflect.DeepEqual(groupsB, []SinkOption{{ID: "22", Name: "Panel B"}}) {
		t.Fatalf("resolved panel groups A=%#v B=%#v", groupsA, groupsB)
	}
	credential := seedResolverDeliveryProvenance(t, databaseHandle, profileRevisionID)
	outbox := NewOutbox(databaseHandle, OutboxOptions{})
	mappingA, err := BuildSub2APIMapping(Sub2APIMappingOptions{
		UploadMode: "openai", Name: "fixture-panel-a", DestinationGroups: groupsA,
	})
	if err != nil {
		t.Fatalf("build panel A delivery mapping: %v", err)
	}
	mappingB, err := BuildSub2APIMapping(Sub2APIMappingOptions{
		UploadMode: "openai", Name: "fixture-panel-b", DestinationGroups: groupsB,
	})
	if err != nil {
		t.Fatalf("build panel B delivery mapping: %v", err)
	}
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, []DeliveryInput{
		{ID: "delivery-resolver-local", SinkID: "archive-local", Mapping: map[string]any{}, IdempotencyKey: strings.Repeat("1", 64)},
		{ID: "delivery-resolver-panel-a", SinkID: "panel-a", Mapping: mappingA, IdempotencyKey: strings.Repeat("2", 64)},
		{ID: "delivery-resolver-panel-b", SinkID: "panel-b", Mapping: mappingB, IdempotencyKey: strings.Repeat("3", 64)},
		{ID: "delivery-resolver-custom", SinkID: "custom-primary", Mapping: map[string]any{"route": "fixture"}, IdempotencyKey: strings.Repeat("4", 64)},
	})
	if err != nil {
		t.Fatalf("enqueue resolved sink deliveries: %v", err)
	}
	for _, delivery := range deliveries {
		if _, err := outbox.DeliverWithResolver(
			context.Background(), delivery.ID,
			func(ctx context.Context, claimed Delivery) (Sink, error) {
				return resolver.Resolve(ctx, claimed.SinkID, profileRevisionID)
			},
		); err != nil {
			t.Fatalf("deliver through resolved sink %s: %v", delivery.SinkID, err)
		}
	}
	localRecords, err := filepath.Glob(filepath.Join(localDirectory, "records", "*.json"))
	if err != nil || len(localRecords) != 1 {
		t.Fatalf("resolved local records=%v error=%v", localRecords, err)
	}
	if len(panelA.Accounts()) != 1 || len(panelB.Accounts()) != 1 || len(custom.Upserts()) != 1 {
		t.Fatalf(
			"resolved remote deliveries panelA=%d panelB=%d custom=%d",
			len(panelA.Accounts()), len(panelB.Accounts()), len(custom.Upserts()),
		)
	}
	for reference, want := range map[string]int{
		"env://FIXTURE_PANEL_A":     3,
		"env://FIXTURE_PANEL_B":     3,
		"env://FIXTURE_CUSTOM_AUTH": 3,
		"env://FIXTURE_UPSTREAM":    3,
	} {
		if got := secretResolver.Calls(reference); got != want {
			t.Errorf("secret calls %s=%d want %d", reference, got, want)
		}
	}
}

func TestProfileResolverKeepsAny2APIInstancesIsolated(t *testing.T) {
	panelA := newAny2APIFixture(t)
	panelB := newAny2APIFixture(t)
	panelB.password = "FIXTURE_ANY2API_ADMIN_PASSWORD_B"
	databaseHandle := openResolverTestDatabase(t)
	installResolverManifest(t, databaseHandle, "any2api-a", "sink-any2api")
	installResolverManifest(t, databaseHandle, "any2api-b", "sink-any2api")
	profileRevisionID := "profile-revision-any2api-instances"
	insertResolverProfile(t, databaseHandle, profileRevisionID, map[string]any{
		"sinks": map[string]any{
			"selected": []any{"any2api-a", "any2api-b"},
			"any2api-a": map[string]any{
				"base_url": panelA.URL(), "admin_password_ref": "env://FIXTURE_ANY2API_A",
				"delivery": map[string]any{
					"provider": "kiro", "cardinality": "collection",
					"name_template": "fixture-a-{site}-{group}", "activate": true,
				},
			},
			"any2api-b": map[string]any{
				"base_url": panelB.URL(), "admin_password_ref": "env://FIXTURE_ANY2API_B",
				"delivery": map[string]any{
					"provider": "chatgpt", "cardinality": "singleton",
					"singleton_policy": "merge",
				},
			},
		},
	})
	secretResolver := &resolverCountingSecrets{values: map[string]string{
		"env://FIXTURE_ANY2API_A": fixtureAny2APIPassword,
		"env://FIXTURE_ANY2API_B": panelB.password,
	}}
	resolver, err := NewProfileResolver(databaseHandle, ProfileResolverOptions{
		SecretResolver: secretResolver, Client: &http.Client{Timeout: time.Second},
	})
	if err != nil {
		t.Fatalf("create Any2API profile resolver: %v", err)
	}
	resolvedA, err := resolver.Resolve(context.Background(), "any2api-a", profileRevisionID)
	if err != nil {
		t.Fatalf("resolve Any2API A: %v", err)
	}
	resolvedB, err := resolver.Resolve(context.Background(), "any2api-b", profileRevisionID)
	if err != nil {
		t.Fatalf("resolve Any2API B: %v", err)
	}
	sinkA, okA := resolvedA.(*Any2APISink)
	sinkB, okB := resolvedB.(*Any2APISink)
	if !okA || !okB || sinkA == sinkB {
		t.Fatalf("Any2API resolved types A=%T B=%T", resolvedA, resolvedB)
	}
	if secretResolver.AllCalls() != 0 {
		t.Fatal("Any2API resolver resolved a password during construction")
	}
	if err := sinkA.Health(context.Background()); err != nil {
		t.Fatalf("Any2API A health: %v", err)
	}
	if err := sinkB.Health(context.Background()); err != nil {
		t.Fatalf("Any2API B health: %v", err)
	}
	if got := panelA.snapshot().loginPasswords; !reflect.DeepEqual(got, []string{fixtureAny2APIPassword}) {
		t.Fatalf("Any2API A login passwords=%#v", got)
	}
	if got := panelB.snapshot().loginPasswords; !reflect.DeepEqual(got, []string{panelB.password}) {
		t.Fatalf("Any2API B login passwords=%#v", got)
	}
	if secretResolver.Calls("env://FIXTURE_ANY2API_A") != 1 ||
		secretResolver.Calls("env://FIXTURE_ANY2API_B") != 1 {
		t.Fatalf("Any2API instance secret calls A=%d B=%d",
			secretResolver.Calls("env://FIXTURE_ANY2API_A"),
			secretResolver.Calls("env://FIXTURE_ANY2API_B"),
		)
	}
}

func seedResolverDeliveryProvenance(
	t *testing.T,
	databaseHandle *sql.DB,
	profileRevisionID string,
) CredentialRecord {
	t.Helper()
	now := outboxTestTime.Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('site-resolver', '1.0.0', '{}', ?, ?)`, now, now); err != nil {
		t.Fatalf("insert resolver delivery site: %v", err)
	}
	if _, err := databaseHandle.Exec(`
		INSERT INTO jobs
			(id, idempotency_key, protocol, job_type, profile_revision_id, state,
			 resolved_config_json, created_at, updated_at)
		VALUES ('job-resolver', ?, 'mail-register', 'site.register', ?,
			'delivery_pending', '{}', ?, ?)`,
		strings.Repeat("5", 64), profileRevisionID, now, now); err != nil {
		t.Fatalf("insert resolver delivery job: %v", err)
	}
	if _, err := databaseHandle.Exec(`
		INSERT INTO attempts
			(id, job_id, attempt_number, state, created_at, started_at, finished_at)
		VALUES ('attempt-resolver', 'job-resolver', 1, 'succeeded', ?, ?, ?)`, now, now, now); err != nil {
		t.Fatalf("insert resolver delivery attempt: %v", err)
	}
	return CredentialRecord{
		ID: "credential-resolver", DedupeKey: strings.Repeat("6", 64),
		SiteID: "site-resolver", Protocol: "mail-register", Platform: "openai",
		APIBaseURL: "https://api.site.invalid", SecretRef: "env://FIXTURE_UPSTREAM",
		Payload: map[string]any{}, SourceIdentityRef: "identity-resolver",
		SourceJobID: "job-resolver", SourceAttemptID: "attempt-resolver",
		ProfileRevisionID: profileRevisionID,
	}
}

func TestProfileResolverHTTPDriversDoNotFollowCredentialedRedirects(t *testing.T) {
	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		redirected.Add(1)
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"schemaVersion":"keypool.sink-http/v1","ok":true,"result":{}}`))
	}))
	defer target.Close()
	redirect := func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("location", target.URL+"/captured")
		writer.WriteHeader(http.StatusTemporaryRedirect)
	}
	panelSource := httptest.NewServer(http.HandlerFunc(redirect))
	defer panelSource.Close()
	customSource := httptest.NewServer(http.HandlerFunc(redirect))
	defer customSource.Close()

	databaseHandle := openResolverTestDatabase(t)
	installResolverManifest(t, databaseHandle, "panel-redirect", "sink-sub2api")
	installResolverManifest(t, databaseHandle, "custom-redirect", "sink-custom")
	profileRevisionID := "profile-revision-redirect"
	insertResolverProfile(t, databaseHandle, profileRevisionID, map[string]any{
		"sinks": map[string]any{
			"selected":       []any{"panel-redirect", "custom-redirect"},
			"panel-redirect": sub2APIResolverConfig(panelSource.URL, "env://FIXTURE_PANEL_REDIRECT"),
			"custom-redirect": map[string]any{
				"endpoint": customSource.URL,
				"auth_ref": "env://FIXTURE_CUSTOM_REDIRECT",
				"mapping":  map[string]any{"contract": "fixture-custom/v1"},
			},
		},
	})
	secretResolver := &resolverCountingSecrets{values: map[string]string{
		"env://FIXTURE_PANEL_REDIRECT":  "FIXTURE_PANEL_ADMIN",
		"env://FIXTURE_CUSTOM_REDIRECT": "FIXTURE_CUSTOM_AUTH",
		"env://FIXTURE_UPSTREAM":        "FIXTURE_UPSTREAM_VALUE",
	}}
	resolver, err := NewProfileResolver(databaseHandle, ProfileResolverOptions{
		SecretResolver: secretResolver,
		Client:         &http.Client{Timeout: time.Second},
	})
	if err != nil {
		t.Fatalf("create redirect-safe profile resolver: %v", err)
	}
	panelSink, err := resolver.Resolve(context.Background(), "panel-redirect", profileRevisionID)
	if err != nil {
		t.Fatalf("resolve redirecting panel sink: %v", err)
	}
	customSink, err := resolver.Resolve(context.Background(), "custom-redirect", profileRevisionID)
	if err != nil {
		t.Fatalf("resolve redirecting custom sink: %v", err)
	}
	mapping, err := BuildSub2APIMapping(Sub2APIMappingOptions{
		UploadMode: "openai", Name: "fixture-redirect",
		DestinationGroups: []SinkOption{{ID: "group-redirect", Name: "Redirect Group"}},
	})
	if err != nil {
		t.Fatalf("build redirect fixture mapping: %v", err)
	}
	delivery := Delivery{
		ID: "delivery-redirect", IdempotencyKey: strings.Repeat("b", 64),
		Credential: CredentialRecord{
			ID: "credential-redirect", SiteID: "site-fixture", Protocol: "mail-register",
			Platform: "openai", APIBaseURL: "https://api.site.invalid",
			SecretRef: "env://FIXTURE_UPSTREAM", Payload: map[string]any{},
		},
	}
	delivery.Mapping = mapping
	if err := panelSink.UpsertCredential(context.Background(), delivery); err == nil {
		t.Fatal("Sub2API credentialed redirect was accepted")
	}
	delivery.Mapping = map[string]any{"contract": "fixture-custom/v1"}
	if err := customSink.UpsertCredential(context.Background(), delivery); err == nil {
		t.Fatal("custom credentialed redirect was accepted")
	}
	if got := redirected.Load(); got != 0 {
		t.Fatalf("credentialed redirects reached target %d times", got)
	}
}

func TestProfileResolverOutboxRetrySurvivesRestart(t *testing.T) {
	var mutex sync.Mutex
	operationCalls := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("authorization") != "Bearer FIXTURE_RETRY_AUTH" {
			t.Errorf("retry custom sink authorization=%q", request.Header.Get("authorization"))
		}
		var envelope struct {
			SchemaVersion string         `json:"schemaVersion"`
			Operation     string         `json:"operation"`
			Params        map[string]any `json:"params"`
		}
		if err := json.NewDecoder(request.Body).Decode(&envelope); err != nil {
			t.Errorf("decode retry custom sink request: %v", err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		mutex.Lock()
		operationCalls[envelope.Operation]++
		call := operationCalls[envelope.Operation]
		mutex.Unlock()
		writer.Header().Set("content-type", "application/json")
		if envelope.Operation == "upsert" && call == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			_, _ = writer.Write([]byte(`{"error":"fixture unavailable"}`))
			return
		}
		result := map[string]any{}
		if envelope.Operation == "lookup" {
			result["exists"] = false
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"schemaVersion": customSinkHTTPVersion, "ok": true, "result": result,
		})
	}))
	defer server.Close()

	databaseHandle := openResolverTestDatabase(t)
	installResolverManifest(t, databaseHandle, "custom-retry", "sink-custom")
	profileRevisionID := "profile-revision-retry"
	insertResolverProfile(t, databaseHandle, profileRevisionID, map[string]any{
		"sinks": map[string]any{
			"selected": []any{"custom-retry"},
			"custom-retry": map[string]any{
				"endpoint": server.URL,
				"auth_ref": "env://FIXTURE_RETRY_AUTH",
				"mapping":  map[string]any{"contract": "fixture-retry/v1"},
			},
		},
	})
	credential := seedResolverDeliveryProvenance(t, databaseHandle, profileRevisionID)
	secretResolver := &resolverCountingSecrets{values: map[string]string{
		"env://FIXTURE_RETRY_AUTH": "FIXTURE_RETRY_AUTH",
		"env://FIXTURE_UPSTREAM":   "FIXTURE_RETRY_UPSTREAM",
	}}
	clock := &outboxClock{current: outboxTestTime}
	newOutbox := func() *Outbox {
		return NewOutbox(databaseHandle, OutboxOptions{
			Now: clock.Now, RetryDelay: time.Minute, MaxAttempts: 3,
		})
	}
	newResolver := func() *ProfileResolver {
		resolver, err := NewProfileResolver(databaseHandle, ProfileResolverOptions{
			SecretResolver: secretResolver,
		})
		if err != nil {
			t.Fatalf("create retry profile resolver: %v", err)
		}
		return resolver
	}
	outbox := newOutbox()
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, []DeliveryInput{{
		ID: "delivery-resolver-retry", SinkID: "custom-retry",
		Mapping: map[string]any{"route": "retry"}, IdempotencyKey: strings.Repeat("7", 64),
	}})
	if err != nil {
		t.Fatalf("enqueue resolver retry delivery: %v", err)
	}
	deliver := func(currentOutbox *Outbox, resolver *ProfileResolver) (Delivery, error) {
		return currentOutbox.DeliverWithResolver(
			context.Background(), deliveries[0].ID,
			func(ctx context.Context, claimed Delivery) (Sink, error) {
				return resolver.Resolve(ctx, claimed.SinkID, claimed.Credential.ProfileRevisionID)
			},
		)
	}
	failed, err := deliver(outbox, newResolver())
	if !errors.Is(err, ErrDeliveryFailed) || failed.State != DeliveryStateRetryWait ||
		failed.AttemptCount != 1 {
		t.Fatalf("first resolver retry delivery=%#v error=%v", failed, err)
	}

	clock.Advance(time.Minute)
	restartedOutbox := newOutbox()
	if recovered, err := restartedOutbox.Recover(context.Background()); err != nil || recovered != 0 {
		t.Fatalf("recover resolver retry outbox count=%d error=%v", recovered, err)
	}
	delivered, err := deliver(restartedOutbox, newResolver())
	if err != nil || delivered.State != DeliveryStateDelivered || delivered.AttemptCount != 2 {
		t.Fatalf("restarted resolver delivery=%#v error=%v", delivered, err)
	}
	mutex.Lock()
	lookupCalls := operationCalls["lookup"]
	upsertCalls := operationCalls["upsert"]
	mutex.Unlock()
	if lookupCalls != 2 || upsertCalls != 2 {
		t.Fatalf("resolver retry HTTP calls lookup=%d upsert=%d", lookupCalls, upsertCalls)
	}
	if got := secretResolver.Calls("env://FIXTURE_RETRY_AUTH"); got != 4 {
		t.Fatalf("resolver retry auth secret calls=%d want 4", got)
	}
	if got := secretResolver.Calls("env://FIXTURE_UPSTREAM"); got != 2 {
		t.Fatalf("resolver retry upstream secret calls=%d want 2", got)
	}
	assertTableCount(t, databaseHandle, "credentials", 1)
	assertTableCount(t, databaseHandle, "sink_deliveries", 1)
}

func TestProfileResolverFailsClosedForUnknownOrMalformedConfiguration(t *testing.T) {
	tests := []struct {
		name      string
		profile   map[string]any
		mutate    func(*testing.T, *sql.DB)
		want      workflow.ErrorCategory
		wantField string
	}{
		{
			name: "sink is not selected",
			profile: map[string]any{"sinks": map[string]any{
				"selected":   []any{"another-sink"},
				"sink-local": map[string]any{"directory": "/tmp/unused"},
			}},
			want: workflow.ErrorInvalidConfig, wantField: "sinks.selected",
		},
		{
			name: "required field is missing",
			profile: map[string]any{"sinks": map[string]any{
				"selected": []any{"sink-local"}, "sink-local": map[string]any{},
			}},
			want: workflow.ErrorInvalidConfig, wantField: "sinks.sink-local",
		},
		{
			name: "driver is unknown",
			profile: map[string]any{"sinks": map[string]any{
				"selected":   []any{"sink-local"},
				"sink-local": map[string]any{"directory": "/tmp/unused"},
			}},
			mutate: func(t *testing.T, databaseHandle *sql.DB) {
				updateResolverManifest(t, databaseHandle, "sink-local", func(manifest map[string]any) {
					manifest["implementation"].(map[string]any)["driver"] = "manifest-selected-code"
				})
			},
			want: workflow.ErrorUnsupportedCapability, wantField: "implementation.driver",
		},
		{
			name: "local encryption is unsupported",
			profile: map[string]any{"sinks": map[string]any{
				"selected": []any{"sink-local"},
				"sink-local": map[string]any{
					"directory": "/tmp/unused", "encryption_key_ref": "env://FIXTURE_LOCAL_ENCRYPTION",
				},
			}},
			want:      workflow.ErrorUnsupportedCapability,
			wantField: "sinks.sink-local.encryption_key_ref",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			databaseHandle := openResolverTestDatabase(t)
			installResolverManifest(t, databaseHandle, "sink-local", "sink-local")
			if test.mutate != nil {
				test.mutate(t, databaseHandle)
			}
			insertResolverProfile(t, databaseHandle, "profile-revision-invalid", test.profile)
			secretResolver := &resolverCountingSecrets{values: map[string]string{
				"env://FIXTURE_LOCAL_ENCRYPTION": "FIXTURE_LOCAL_ENCRYPTION_VALUE",
			}}
			resolver, err := NewProfileResolver(databaseHandle, ProfileResolverOptions{
				SecretResolver: secretResolver,
			})
			if err != nil {
				t.Fatalf("create invalid profile resolver: %v", err)
			}
			_, err = resolver.Resolve(context.Background(), "sink-local", "profile-revision-invalid")
			var typed *workflow.TypedError
			if !errors.As(err, &typed) || typed.Category != test.want || typed.Field != test.wantField {
				t.Fatalf("closed resolver error=%v typed=%#v", err, typed)
			}
			if calls := secretResolver.AllCalls(); calls != 0 {
				t.Fatalf("invalid sink configuration resolved secrets: calls=%d", calls)
			}
		})
	}
}

func TestProfileResolverRejectsRelativeLocalDirectory(t *testing.T) {
	databaseHandle := openResolverTestDatabase(t)
	installResolverManifest(t, databaseHandle, "sink-local", "sink-local")
	workingDirectory, err := os.Getwd()
	if err != nil {
		t.Fatalf("load resolver test working directory: %v", err)
	}
	relativeDirectory, err := filepath.Rel(workingDirectory, t.TempDir())
	if err != nil || filepath.IsAbs(relativeDirectory) {
		t.Fatalf("derive relative local sink directory=%q error=%v", relativeDirectory, err)
	}
	insertResolverProfile(t, databaseHandle, "profile-revision-relative", map[string]any{
		"sinks": map[string]any{
			"selected":   []any{"sink-local"},
			"sink-local": map[string]any{"directory": relativeDirectory},
		},
	})
	resolver, err := NewProfileResolver(databaseHandle, ProfileResolverOptions{
		SecretResolver: &resolverCountingSecrets{},
	})
	if err != nil {
		t.Fatalf("create relative path resolver: %v", err)
	}
	_, err = resolver.Resolve(context.Background(), "sink-local", "profile-revision-relative")
	var typed *workflow.TypedError
	if !errors.As(err, &typed) || typed.Category != workflow.ErrorInvalidConfig ||
		typed.Field != "sinks.sink-local.directory" {
		t.Fatalf("relative local sink error=%v typed=%#v", err, typed)
	}
}

func openResolverTestDatabase(t *testing.T) *sql.DB {
	t.Helper()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "resolver.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open resolver test database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	return databaseHandle
}

func installResolverManifest(t *testing.T, databaseHandle *sql.DB, instanceID, catalogID string) {
	t.Helper()
	manifest, err := catalogdata.Connector(catalogID)
	if err != nil {
		t.Fatalf("load resolver catalog manifest %s: %v", catalogID, err)
	}
	manifest["connectorId"] = instanceID
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode resolver manifest %s: %v", instanceID, err)
	}
	now := outboxTestTime.Format(time.RFC3339Nano)
	if _, err := databaseHandle.Exec(`
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES (?, 'sink', '1.0.0', ?, ?, ?)`, instanceID, string(encoded), now, now); err != nil {
		t.Fatalf("install resolver manifest %s: %v", instanceID, err)
	}
}

func updateResolverManifest(
	t *testing.T,
	databaseHandle *sql.DB,
	instanceID string,
	mutate func(map[string]any),
) {
	t.Helper()
	var encoded string
	if err := databaseHandle.QueryRow(
		"SELECT manifest_json FROM connectors WHERE id = ?", instanceID,
	).Scan(&encoded); err != nil {
		t.Fatalf("load resolver manifest %s: %v", instanceID, err)
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(encoded), &manifest); err != nil {
		t.Fatalf("decode resolver manifest %s: %v", instanceID, err)
	}
	mutate(manifest)
	updated, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode updated resolver manifest %s: %v", instanceID, err)
	}
	if _, err := databaseHandle.Exec(
		"UPDATE connectors SET manifest_json = ? WHERE id = ?", string(updated), instanceID,
	); err != nil {
		t.Fatalf("update resolver manifest %s: %v", instanceID, err)
	}
}

func insertResolverProfile(
	t *testing.T,
	databaseHandle *sql.DB,
	revisionID string,
	config map[string]any,
) {
	t.Helper()
	encoded, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("encode resolver profile: %v", err)
	}
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES (?, 'resolver', 'v1', ?, ?, ?)`,
		revisionID, string(encoded), strings.Repeat("a", 64), outboxTestTime.Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("insert resolver profile: %v", err)
	}
}

func sub2APIResolverConfig(baseURL, adminKeyRef string) map[string]any {
	return map[string]any{
		"base_url":          baseURL,
		"admin_key_ref":     adminKeyRef,
		"upload_mode":       "openai",
		"name_template":     "fixture-{{credentialId}}",
		"destination_group": "fixture-group",
	}
}

type resolverCountingSecrets struct {
	mutex  sync.Mutex
	values map[string]string
	calls  map[string]int
}

func (resolver *resolverCountingSecrets) Resolve(
	ctx context.Context,
	reference secrets.Reference,
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := reference.String()
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	if resolver.calls == nil {
		resolver.calls = make(map[string]int)
	}
	resolver.calls[key]++
	value, exists := resolver.values[key]
	if !exists {
		return nil, fmt.Errorf("fixture secret reference is unavailable")
	}
	return []byte(value), nil
}

func (resolver *resolverCountingSecrets) Calls(reference string) int {
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	return resolver.calls[reference]
}

func (resolver *resolverCountingSecrets) AllCalls() int {
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	total := 0
	for _, calls := range resolver.calls {
		total += calls
	}
	return total
}
