package sinks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const (
	fixtureAny2APIPassword = "FIXTURE_ANY2API_ADMIN_PASSWORD"
	fixtureAny2APISecret   = "FIXTURE_ANY2API_UPSTREAM_MATERIAL"
)

func TestAny2APICollectionRetryReconcilesDeterministicTarget(t *testing.T) {
	fixture := newAny2APIFixture(t)
	fixture.failNextCollectionCreateAfterCommit = true
	resolver := any2APIResolver(map[string]string{
		"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
		"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
	})
	sink := newAny2APITestSink(t, fixture.URL(), resolver)
	activate := true
	mapping, err := BuildAny2APIMapping(Any2APIMappingOptions{
		Provider: "kiro", Cardinality: "collection", Name: "fixture-kiro", Activate: &activate,
	})
	if err != nil {
		t.Fatalf("build Any2API mapping: %v", err)
	}

	outbox, databaseHandle, clock := openOutboxTest(t)
	credential := fixtureCredential()
	inputs := fixtureDeliveries()[:1]
	inputs[0].Mapping = mapping
	_, deliveries, err := outbox.Enqueue(context.Background(), credential, inputs)
	if err != nil {
		t.Fatalf("enqueue Any2API delivery: %v", err)
	}
	if _, err := outbox.Deliver(context.Background(), deliveries[0].ID, sink); !errors.Is(err, ErrDeliveryFailed) {
		t.Fatalf("ambiguous Any2API create error=%v", err)
	}
	failed := loadDeliveryForTest(t, databaseHandle, deliveries[0].ID)
	if failed.State != DeliveryStateRetryWait || failed.LastErrorCategory != workflow.ErrorTransientNetwork {
		t.Fatalf("ambiguous Any2API delivery=%#v", failed)
	}

	clock.Advance(time.Minute)
	restarted := NewOutbox(databaseHandle, OutboxOptions{Now: clock.Now, RetryDelay: time.Minute, MaxAttempts: 3})
	delivered, err := restarted.Deliver(context.Background(), deliveries[0].ID, newAny2APITestSink(t, fixture.URL(), resolver))
	if err != nil {
		t.Fatalf("reconcile Any2API delivery: %v", err)
	}
	if delivered.State != DeliveryStateDelivered || delivered.AttemptCount != 2 {
		t.Fatalf("reconciled Any2API delivery=%#v", delivered)
	}

	state := fixture.snapshot()
	if state.kiroCreateCalls != 1 || state.kiroDetailCalls != 2 || len(state.kiroAccounts) != 1 {
		t.Fatalf("Any2API collection calls/state=%#v", state)
	}
	if len(state.kiroDetailIDs) != 2 || state.kiroDetailIDs[0] != state.kiroDetailIDs[1] {
		t.Fatalf("Any2API deterministic detail IDs=%#v", state.kiroDetailIDs)
	}
	created := state.kiroAccounts[state.kiroDetailIDs[0]]
	if created["id"] != state.kiroDetailIDs[0] || created["accessToken"] != fixtureAny2APISecret ||
		created["name"] != "fixture-kiro" || created["active"] != true {
		t.Fatalf("Any2API Kiro payload=%#v", created)
	}
	if matched, _ := regexp.MatchString(`^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`, state.kiroDetailIDs[0]); !matched {
		t.Fatalf("Any2API deterministic target ID=%q", state.kiroDetailIDs[0])
	}
}

func TestAny2APICollectionLookupRejectsOccupiedDeterministicTarget(t *testing.T) {
	fixture := newAny2APIFixture(t)
	activate := true
	mapping, err := BuildAny2APIMapping(Any2APIMappingOptions{
		Provider: "grok", Cardinality: "collection", Name: "fixture-grok", Activate: &activate,
	})
	if err != nil {
		t.Fatalf("build Grok mapping: %v", err)
	}
	delivery := any2APIDelivery(mapping, strings.Repeat("7", 64))
	targetID := any2APIDeterministicID("grok", delivery.IdempotencyKey)
	fixture.grokTokens[targetID] = map[string]any{
		"id": targetID, "name": "occupied", "cookieToken": "DIFFERENT_FIXTURE_MATERIAL",
		"active": false, "updatedAt": "2026-07-12T00:00:00Z",
	}
	sink := newAny2APITestSink(t, fixture.URL(), any2APIResolver(map[string]string{
		"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
		"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
	}))

	exists, err := sink.LookupDelivery(context.Background(), delivery)

	if exists || typedErrorCategory(err) != workflow.ErrorFatal {
		t.Fatalf("occupied deterministic target exists=%v error=%v", exists, err)
	}
	if fixture.snapshot().grokCreateCalls != 0 {
		t.Fatal("occupied deterministic target reached create")
	}
}

func TestAny2APISingletonPoliciesAreExplicitAndReconciled(t *testing.T) {
	tests := []struct {
		name          string
		provider      string
		policy        string
		initial       map[string]any
		credentialKey string
		preservedKey  string
		preserved     string
		wantValue     string
		wantPreserved string
	}{
		{
			name: "cursor merge", provider: "cursor", policy: "merge",
			initial: map[string]any{
				"apiUrl": "https://cursor.fixture/chat", "scriptUrl": "https://cursor.fixture/script.js",
				"cookie": "old-cookie", "xIsHuman": "fixture-human", "userAgent": "Fixture UA",
				"referer": "https://cursor.fixture/", "webglVendor": "Fixture", "webglRenderer": "Renderer",
			},
			credentialKey: "cookie", preservedKey: "apiUrl", preserved: "https://cursor.fixture/chat",
			wantValue: "WorkosCursorSessionToken=" + fixtureAny2APISecret, wantPreserved: "https://cursor.fixture/chat",
		},
		{
			name: "chatgpt replace", provider: "chatgpt", policy: "replace",
			initial: map[string]any{
				"baseUrl": "https://chatgpt.fixture", "token": previousAny2APIMaterial("chatgpt"),
			},
			credentialKey: "token", preservedKey: "baseUrl", preserved: "https://chatgpt.fixture",
			wantValue: fixtureAny2APISecret, wantPreserved: "",
		},
		{
			name: "blink merge", provider: "blink", policy: "merge",
			initial: map[string]any{
				"baseUrl": "https://blink.fixture", "firebaseRefreshUrl": "https://firebase.fixture/token",
				"refreshToken":  previousAny2APIMaterial("refresh"),
				"idToken":       previousAny2APIMaterial("id"),
				"sessionToken":  previousAny2APIMaterial("session"),
				"workspaceSlug": "workspace-fixture", "projectId": "project-fixture", "proxyUrl": "",
			},
			credentialKey: "refreshToken", preservedKey: "workspaceSlug", preserved: "workspace-fixture",
			wantValue: fixtureAny2APISecret, wantPreserved: "workspace-fixture",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newAny2APIFixture(t)
			fixture.singletonConfigs[test.provider] = cloneAnyMap(test.initial)
			mapping, err := BuildAny2APIMapping(Any2APIMappingOptions{
				Provider: test.provider, Cardinality: "singleton", SingletonPolicy: test.policy,
			})
			if err != nil {
				t.Fatalf("build singleton mapping: %v", err)
			}
			delivery := any2APIDelivery(mapping, strings.Repeat("6", 64))
			sink := newAny2APITestSink(t, fixture.URL(), any2APIResolver(map[string]string{
				"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
				"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
			}))

			exists, err := sink.LookupDelivery(context.Background(), delivery)
			if err != nil || exists {
				t.Fatalf("initial singleton lookup exists=%v error=%v", exists, err)
			}
			if err := sink.UpsertCredential(context.Background(), delivery); err != nil {
				t.Fatalf("singleton upsert: %v", err)
			}
			exists, err = sink.LookupDelivery(context.Background(), delivery)
			if err != nil || !exists {
				t.Fatalf("reconciled singleton lookup exists=%v error=%v", exists, err)
			}
			got := fixture.snapshot().singletonConfigs[test.provider]
			if got[test.credentialKey] != test.wantValue || got[test.preservedKey] != test.wantPreserved {
				t.Fatalf("singleton config=%#v", got)
			}
			if test.initial[test.preservedKey] != test.preserved {
				t.Fatalf("fixture input mutated=%#v", test.initial)
			}
		})
	}
}

func TestAny2APIMappingRejectsUnverifiedOrAmbiguousSemantics(t *testing.T) {
	activate := true
	inactive := false
	valid := []Any2APIMappingOptions{
		{Provider: "kiro", Cardinality: "collection", Name: "Kiro", Activate: &activate},
		{Provider: "grok", Cardinality: "collection", Name: "Grok", Activate: &activate},
		{Provider: "cursor", Cardinality: "singleton", SingletonPolicy: "merge"},
		{Provider: "chatgpt", Cardinality: "singleton", SingletonPolicy: "replace"},
		{Provider: "blink", Cardinality: "singleton", SingletonPolicy: "merge"},
	}
	for _, options := range valid {
		if _, err := BuildAny2APIMapping(options); err != nil {
			t.Errorf("valid Any2API mapping %#v: %v", options, err)
		}
	}
	invalid := []Any2APIMappingOptions{
		{Provider: "kiro", Cardinality: "collection", Name: "Kiro", Activate: &inactive},
		{Provider: "windsurf", Cardinality: "collection", Name: "Windsurf", Activate: &activate},
		{Provider: "kiro", Cardinality: "singleton", SingletonPolicy: "merge"},
		{Provider: "grok", Cardinality: "collection", Name: "Grok"},
		{Provider: "cursor", Cardinality: "collection", Name: "Cursor", Activate: &activate},
		{Provider: "chatgpt", Cardinality: "singleton"},
		{Provider: "blink", Cardinality: "singleton", SingletonPolicy: "append"},
	}
	for _, options := range invalid {
		if _, err := BuildAny2APIMapping(options); err == nil {
			t.Errorf("invalid Any2API mapping accepted: %#v", options)
		}
	}
	malformed, err := BuildAny2APIMapping(valid[0])
	if err != nil {
		t.Fatalf("build mapping fixture: %v", err)
	}
	malformed["unverifiedField"] = true
	delivery := any2APIDelivery(malformed, strings.Repeat("5", 64))
	fixture := newAny2APIFixture(t)
	sink := newAny2APITestSink(t, fixture.URL(), any2APIResolver(map[string]string{
		"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
		"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
	}))
	if _, err := sink.LookupDelivery(context.Background(), delivery); typedErrorCategory(err) != workflow.ErrorInvalidConfig {
		t.Fatalf("unknown Any2API mapping field error=%v", err)
	}
	if fixture.snapshot().loginCalls != 0 {
		t.Fatal("malformed Any2API mapping reached authentication")
	}
}

func TestAny2APIReauthenticatesOnlyOncePerProviderRequest(t *testing.T) {
	activate := true
	mapping, err := BuildAny2APIMapping(Any2APIMappingOptions{
		Provider: "kiro", Cardinality: "collection", Name: "fixture", Activate: &activate,
	})
	if err != nil {
		t.Fatalf("build authentication mapping: %v", err)
	}
	for _, test := range []struct {
		name         string
		failures     int
		wantCategory workflow.ErrorCategory
		wantLogins   int
		wantDetails  int
	}{
		{name: "one 401", failures: 1, wantLogins: 2, wantDetails: 2},
		{name: "second 401", failures: 2, wantCategory: workflow.ErrorInvalidConfig, wantLogins: 2, wantDetails: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newAny2APIFixture(t)
			fixture.forcedUnauthorized["/admin/api/providers/kiro/accounts/detail/"] = test.failures
			sink := newAny2APITestSink(t, fixture.URL(), any2APIResolver(map[string]string{
				"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
				"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
			}))
			exists, err := sink.LookupDelivery(context.Background(), any2APIDelivery(mapping, strings.Repeat("4", 64)))
			if exists || typedErrorCategory(err) != test.wantCategory {
				t.Fatalf("reauth lookup exists=%v category=%q error=%v", exists, typedErrorCategory(err), err)
			}
			state := fixture.snapshot()
			if state.loginCalls != test.wantLogins || state.kiroDetailCalls != test.wantDetails {
				t.Fatalf("reauth calls logins=%d details=%d", state.loginCalls, state.kiroDetailCalls)
			}
		})
	}
}

func TestAny2APIHTTPResponsesFailClosed(t *testing.T) {
	activate := true
	mapping, err := BuildAny2APIMapping(Any2APIMappingOptions{
		Provider: "kiro", Cardinality: "collection", Name: "fixture", Activate: &activate,
	})
	if err != nil {
		t.Fatalf("build response mapping: %v", err)
	}
	delivery := any2APIDelivery(mapping, strings.Repeat("3", 64))
	targetID := any2APIDeterministicID("kiro", delivery.IdempotencyKey)
	validAccount := fmt.Sprintf(`{"account":{"id":%q,"name":"fixture","accessToken":%q,"machineId":"machine","preferredEndpoint":"","active":false,"updatedAt":"2026-07-12T00:00:00Z"}}`, targetID, fixtureAny2APISecret)
	tests := []struct {
		name        string
		status      int
		contentType string
		body        string
		want        workflow.ErrorCategory
	}{
		{name: "non json", status: 200, contentType: "text/plain", body: "not-json", want: workflow.ErrorFatal},
		{name: "trailing json", status: 200, contentType: "application/json", body: validAccount + `{}`, want: workflow.ErrorFatal},
		{name: "duplicate top-level key", status: 200, contentType: "application/json", body: strings.TrimSuffix(validAccount, "}") + `,"account":null}`, want: workflow.ErrorFatal},
		{name: "duplicate nested key", status: 200, contentType: "application/json", body: strings.Replace(validAccount, `"accessToken":`, `"accessToken":"first","accessToken":`, 1), want: workflow.ErrorFatal},
		{name: "unknown shape", status: 200, contentType: "application/json", body: strings.Replace(validAccount, `"updatedAt"`, `"unexpected":true,"updatedAt"`, 1), want: workflow.ErrorFatal},
		{name: "business failure", status: 200, contentType: "application/json", body: `{"ok":false}`, want: workflow.ErrorFatal},
		{name: "oversize", status: 200, contentType: "application/json", body: `{"padding":"` + strings.Repeat("x", maxAny2APIResponseBytes) + `"}`, want: workflow.ErrorFatal},
		{name: "bad request", status: 400, contentType: "application/json", body: `{"error":"invalid"}`, want: workflow.ErrorFatal},
		{name: "request timeout", status: 408, contentType: "application/json", body: `{"error":"timeout"}`, want: workflow.ErrorTransientNetwork},
		{name: "too early", status: 425, contentType: "application/json", body: `{"error":"retry"}`, want: workflow.ErrorTransientNetwork},
		{name: "rate limit", status: 429, contentType: "application/json", body: `{"error":"busy"}`, want: workflow.ErrorTransientNetwork},
		{name: "server failure", status: 503, contentType: "application/json", body: `{"error":"busy"}`, want: workflow.ErrorTransientNetwork},
		{name: "unverified status", status: 600, contentType: "application/json", body: `{"error":"unknown"}`, want: workflow.ErrorFatal},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := newAny2APIRawServer(t, func(writer http.ResponseWriter, _ *http.Request) {
				writer.Header().Set("content-type", test.contentType)
				writer.WriteHeader(test.status)
				_, _ = writer.Write([]byte(test.body))
			})
			sink := newAny2APITestSink(t, server.URL, any2APIResolver(map[string]string{
				"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
				"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
			}))
			_, err := sink.LookupDelivery(context.Background(), delivery)
			if typedErrorCategory(err) != test.want {
				t.Fatalf("response error category=%q want %q error=%v", typedErrorCategory(err), test.want, err)
			}
		})
	}

	redirectCalls := 0
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirectCalls++ }))
	defer target.Close()
	redirector := newAny2APIRawServer(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("location", target.URL)
		writer.WriteHeader(http.StatusTemporaryRedirect)
	})
	sink := newAny2APITestSink(t, redirector.URL, any2APIResolver(map[string]string{
		"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
		"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
	}))
	if _, err := sink.LookupDelivery(context.Background(), delivery); typedErrorCategory(err) != workflow.ErrorFatal {
		t.Fatalf("redirect lookup error=%v", err)
	}
	if redirectCalls != 0 {
		t.Fatalf("Any2API client followed redirect %d times", redirectCalls)
	}
}

func TestAny2APIResolvedSecretsAreRequestScopedAndWiped(t *testing.T) {
	fixture := newAny2APIFixture(t)
	resolver := &recordingAny2APIResolver{values: map[string]string{
		"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
		"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
	}}
	sink := newAny2APITestSink(t, fixture.URL(), resolver)
	activate := true
	mapping, err := BuildAny2APIMapping(Any2APIMappingOptions{
		Provider: "grok", Cardinality: "collection", Name: "fixture-grok", Activate: &activate,
	})
	if err != nil {
		t.Fatalf("build secret lifecycle mapping: %v", err)
	}
	delivery := any2APIDelivery(mapping, strings.Repeat("2", 64))
	if exists, err := sink.LookupDelivery(context.Background(), delivery); err != nil || exists {
		t.Fatalf("secret lifecycle lookup exists=%v error=%v", exists, err)
	}
	if err := sink.UpsertCredential(context.Background(), delivery); err != nil {
		t.Fatalf("secret lifecycle upsert: %v", err)
	}
	if !resolver.allReturnedValuesWiped() || resolver.resolveCount("FIXTURE_ANY2API_ADMIN") != 1 ||
		resolver.resolveCount("EXAMPLE_UPSTREAM_KEY") != 1 {
		t.Fatalf("resolved secret lifecycle counts=%#v wiped=%v", resolver.counts, resolver.allReturnedValuesWiped())
	}
	state := fixture.snapshot()
	if state.loginPasswords[0] != fixtureAny2APIPassword ||
		state.grokTokens[state.grokDetailIDs[0]]["cookieToken"] != fixtureAny2APISecret {
		t.Fatalf("fixture did not receive expected request-scoped material: %#v", state)
	}
}

func TestAny2APIJSONTokenWalkBoundsDepth(t *testing.T) {
	body := []byte(strings.Repeat("[", 65) + "0" + strings.Repeat("]", 65))
	if err := rejectDuplicateAny2APIJSONKeys(body); err == nil {
		t.Fatal("deep Any2API JSON response was accepted")
	}
}

func TestAny2APILoginRejectsUnsafeSessionTokenBeforeProviderRequest(t *testing.T) {
	for _, token := range []string{"unsafe\nheader", strings.Repeat("x", 4097)} {
		t.Run(fmt.Sprintf("length-%d", len(token)), func(t *testing.T) {
			providerCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				writer.Header().Set("content-type", "application/json")
				if request.URL.Path == "/admin/api/login" {
					_ = json.NewEncoder(writer).Encode(map[string]any{"ok": true, "token": token})
					return
				}
				providerCalls++
				writeAny2APIJSON(writer, http.StatusNotFound, map[string]any{"error": "not found"})
			}))
			defer server.Close()
			sink := newAny2APITestSink(t, server.URL, any2APIResolver(map[string]string{
				"FIXTURE_ANY2API_ADMIN": fixtureAny2APIPassword,
				"EXAMPLE_UPSTREAM_KEY":  fixtureAny2APISecret,
			}))
			activate := true
			mapping, err := BuildAny2APIMapping(Any2APIMappingOptions{
				Provider: "kiro", Cardinality: "collection", Name: "fixture", Activate: &activate,
			})
			if err != nil {
				t.Fatalf("build unsafe-token mapping: %v", err)
			}
			_, err = sink.LookupDelivery(
				context.Background(), any2APIDelivery(mapping, strings.Repeat("1", 64)),
			)
			if typedErrorCategory(err) != workflow.ErrorFatal || providerCalls != 0 {
				t.Fatalf("unsafe token error=%v providerCalls=%d", err, providerCalls)
			}
		})
	}
}

func newAny2APITestSink(t *testing.T, baseURL string, resolver secrets.Resolver) *Any2APISink {
	t.Helper()
	sink, err := NewAny2APISink(Any2APIOptions{
		BaseURL: baseURL, AdminPasswordRef: "env://FIXTURE_ANY2API_ADMIN",
		SecretResolver: resolver, Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("create Any2API sink: %v", err)
	}
	return sink
}

func any2APIDelivery(mapping map[string]any, key string) Delivery {
	credential := fixtureCredential()
	return Delivery{
		ID: "delivery-any2api", CredentialID: credential.ID, SinkID: "sink-any2api",
		Mapping: mapping, IdempotencyKey: key, Credential: credential,
	}
}

func any2APIResolver(values map[string]string) secrets.Resolver {
	return secrets.NewResolver(secrets.ResolverOptions{LookupEnv: func(name string) (string, bool) {
		value, exists := values[name]
		return value, exists
	}})
}

func typedErrorCategory(err error) workflow.ErrorCategory {
	if err == nil {
		return ""
	}
	var typed *workflow.TypedError
	if errors.As(err, &typed) {
		return typed.Category
	}
	return ""
}

type recordingAny2APIResolver struct {
	mutex    sync.Mutex
	values   map[string]string
	returned [][]byte
	counts   map[string]int
}

func (resolver *recordingAny2APIResolver) Resolve(_ context.Context, reference secrets.Reference) ([]byte, error) {
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	value, exists := resolver.values[reference.Locator]
	if !exists {
		return nil, fmt.Errorf("fixture secret is unavailable")
	}
	resolved := []byte(value)
	resolver.returned = append(resolver.returned, resolved)
	if resolver.counts == nil {
		resolver.counts = map[string]int{}
	}
	resolver.counts[reference.Locator]++
	return resolved, nil
}

func (resolver *recordingAny2APIResolver) resolveCount(name string) int {
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	return resolver.counts[name]
}

func (resolver *recordingAny2APIResolver) allReturnedValuesWiped() bool {
	resolver.mutex.Lock()
	defer resolver.mutex.Unlock()
	if len(resolver.returned) == 0 {
		return false
	}
	for _, value := range resolver.returned {
		for _, item := range value {
			if item != 0 {
				return false
			}
		}
	}
	return true
}

type any2APIFixture struct {
	t                                   *testing.T
	server                              *httptest.Server
	mutex                               sync.Mutex
	password                            string
	loginCalls                          int
	loginPasswords                      []string
	sessionToken                        string
	forcedUnauthorized                  map[string]int
	failNextCollectionCreateAfterCommit bool
	kiroDetailCalls                     int
	kiroCreateCalls                     int
	grokDetailCalls                     int
	grokCreateCalls                     int
	kiroDetailIDs                       []string
	grokDetailIDs                       []string
	kiroAccounts                        map[string]map[string]any
	grokTokens                          map[string]map[string]any
	singletonConfigs                    map[string]map[string]any
}

type any2APIFixtureState struct {
	loginCalls       int
	loginPasswords   []string
	kiroDetailCalls  int
	kiroCreateCalls  int
	grokDetailCalls  int
	grokCreateCalls  int
	kiroDetailIDs    []string
	grokDetailIDs    []string
	kiroAccounts     map[string]map[string]any
	grokTokens       map[string]map[string]any
	singletonConfigs map[string]map[string]any
}

func newAny2APIFixture(t *testing.T) *any2APIFixture {
	t.Helper()
	fixture := &any2APIFixture{
		t: t, password: fixtureAny2APIPassword, forcedUnauthorized: map[string]int{},
		kiroAccounts: map[string]map[string]any{}, grokTokens: map[string]map[string]any{},
		singletonConfigs: map[string]map[string]any{
			"cursor": {
				"apiUrl": "", "scriptUrl": "", "cookie": "", "xIsHuman": "", "userAgent": "",
				"referer": "", "webglVendor": "", "webglRenderer": "",
			},
			"chatgpt": {"baseUrl": "", "token": ""},
			"blink": {
				"baseUrl": "", "firebaseRefreshUrl": "", "refreshToken": "", "idToken": "",
				"sessionToken": "", "workspaceSlug": "", "projectId": "", "proxyUrl": "",
			},
		},
	}
	fixture.server = httptest.NewServer(http.HandlerFunc(fixture.serveHTTP))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func (fixture *any2APIFixture) URL() string { return fixture.server.URL }

func (fixture *any2APIFixture) serveHTTP(writer http.ResponseWriter, request *http.Request) {
	fixture.mutex.Lock()
	defer fixture.mutex.Unlock()
	writer.Header().Set("content-type", "application/json")
	if request.URL.Path == "/admin/api/login" {
		fixture.loginCalls++
		var payload struct {
			Password string `json:"password"`
		}
		if json.NewDecoder(request.Body).Decode(&payload) != nil {
			writeAny2APIJSON(writer, http.StatusBadRequest, map[string]any{"error": "invalid json"})
			return
		}
		fixture.loginPasswords = append(fixture.loginPasswords, payload.Password)
		if payload.Password != fixture.password {
			writeAny2APIJSON(writer, http.StatusUnauthorized, map[string]any{"error": "invalid admin password"})
			return
		}
		fixture.sessionToken = fmt.Sprintf("fixture-session-%d", fixture.loginCalls)
		writeAny2APIJSON(writer, http.StatusOK, map[string]any{"ok": true, "token": fixture.sessionToken})
		return
	}

	forcedPrefix := ""
	for prefix, remaining := range fixture.forcedUnauthorized {
		if strings.HasPrefix(request.URL.Path, prefix) && remaining > 0 {
			forcedPrefix = prefix
			break
		}
	}
	if forcedPrefix != "" {
		fixture.forcedUnauthorized[forcedPrefix]--
		fixture.recordDetailCall(request.URL.Path)
		writeAny2APIJSON(writer, http.StatusUnauthorized, map[string]any{"error": "admin login required"})
		return
	}
	if request.Header.Get("authorization") != "Bearer "+fixture.sessionToken || fixture.sessionToken == "" {
		writeAny2APIJSON(writer, http.StatusUnauthorized, map[string]any{"error": "admin login required"})
		return
	}

	switch {
	case strings.HasPrefix(request.URL.Path, "/admin/api/providers/kiro/accounts/detail/"):
		fixture.serveCollectionDetail(writer, request, "kiro")
	case request.URL.Path == "/admin/api/providers/kiro/accounts/create":
		fixture.serveCollectionCreate(writer, request, "kiro")
	case strings.HasPrefix(request.URL.Path, "/admin/api/providers/grok/tokens/detail/"):
		fixture.serveCollectionDetail(writer, request, "grok")
	case request.URL.Path == "/admin/api/providers/grok/tokens/create":
		fixture.serveCollectionCreate(writer, request, "grok")
	case request.URL.Path == "/admin/api/providers/cursor/config":
		fixture.serveSingleton(writer, request, "cursor")
	case request.URL.Path == "/admin/api/providers/chatgpt/config":
		fixture.serveSingleton(writer, request, "chatgpt")
	case request.URL.Path == "/admin/api/providers/blink/config":
		fixture.serveSingleton(writer, request, "blink")
	case request.URL.Path == "/api/admin/auth/session" && request.Method == http.MethodGet:
		writeAny2APIJSON(writer, http.StatusOK, map[string]any{
			"authenticated": true,
			"user":          map[string]any{"id": "local-admin", "name": "Admin", "role": "admin"},
			"expiresAt":     "2026-07-13T00:00:00Z",
		})
	default:
		writeAny2APIJSON(writer, http.StatusNotFound, map[string]any{"error": "not found"})
	}
}

func (fixture *any2APIFixture) recordDetailCall(path string) {
	switch {
	case strings.HasPrefix(path, "/admin/api/providers/kiro/accounts/detail/"):
		fixture.kiroDetailCalls++
	case strings.HasPrefix(path, "/admin/api/providers/grok/tokens/detail/"):
		fixture.grokDetailCalls++
	}
}

func (fixture *any2APIFixture) serveCollectionDetail(writer http.ResponseWriter, request *http.Request, provider string) {
	if request.Method != http.MethodGet {
		writeAny2APIJSON(writer, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	var prefix string
	var items map[string]map[string]any
	if provider == "kiro" {
		prefix = "/admin/api/providers/kiro/accounts/detail/"
		items = fixture.kiroAccounts
		fixture.kiroDetailCalls++
	} else {
		prefix = "/admin/api/providers/grok/tokens/detail/"
		items = fixture.grokTokens
		fixture.grokDetailCalls++
	}
	id, err := url.PathUnescape(strings.TrimPrefix(request.URL.Path, prefix))
	if err != nil {
		writeAny2APIJSON(writer, http.StatusBadRequest, map[string]any{"error": "invalid id"})
		return
	}
	if provider == "kiro" {
		fixture.kiroDetailIDs = append(fixture.kiroDetailIDs, id)
	} else {
		fixture.grokDetailIDs = append(fixture.grokDetailIDs, id)
	}
	item, exists := items[id]
	if !exists {
		writeAny2APIJSON(writer, http.StatusNotFound, map[string]any{"error": "not found"})
		return
	}
	key := "account"
	if provider == "grok" {
		key = "token"
	}
	writeAny2APIJSON(writer, http.StatusOK, map[string]any{key: item})
}

func (fixture *any2APIFixture) serveCollectionCreate(writer http.ResponseWriter, request *http.Request, provider string) {
	if request.Method != http.MethodPost {
		writeAny2APIJSON(writer, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}
	var payload map[string]any
	if json.NewDecoder(request.Body).Decode(&payload) != nil {
		writeAny2APIJSON(writer, http.StatusBadRequest, map[string]any{"error": "invalid json"})
		return
	}
	id, _ := payload["id"].(string)
	if provider == "kiro" {
		fixture.kiroCreateCalls++
		payload["preferredEndpoint"] = ""
		payload["updatedAt"] = "2026-07-12T00:00:00Z"
		fixture.kiroAccounts[id] = cloneAnyMap(payload)
	} else {
		fixture.grokCreateCalls++
		payload["updatedAt"] = "2026-07-12T00:00:00Z"
		fixture.grokTokens[id] = cloneAnyMap(payload)
	}
	if fixture.failNextCollectionCreateAfterCommit {
		fixture.failNextCollectionCreateAfterCommit = false
		writeAny2APIJSON(writer, http.StatusServiceUnavailable, map[string]any{"error": "fixture response lost"})
		return
	}
	key := "account"
	if provider == "grok" {
		key = "token"
	}
	writeAny2APIJSON(writer, http.StatusOK, map[string]any{key: payload})
}

func (fixture *any2APIFixture) serveSingleton(writer http.ResponseWriter, request *http.Request, provider string) {
	switch request.Method {
	case http.MethodGet:
		writeAny2APIJSON(writer, http.StatusOK, map[string]any{"config": fixture.singletonConfigs[provider]})
	case http.MethodPut:
		var payload struct {
			Config map[string]any `json:"config"`
		}
		if json.NewDecoder(request.Body).Decode(&payload) != nil || payload.Config == nil {
			writeAny2APIJSON(writer, http.StatusBadRequest, map[string]any{"error": "invalid json"})
			return
		}
		fixture.singletonConfigs[provider] = cloneAnyMap(payload.Config)
		writeAny2APIJSON(writer, http.StatusOK, map[string]any{"config": fixture.singletonConfigs[provider]})
	default:
		writeAny2APIJSON(writer, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
	}
}

func (fixture *any2APIFixture) snapshot() any2APIFixtureState {
	fixture.mutex.Lock()
	defer fixture.mutex.Unlock()
	return any2APIFixtureState{
		loginCalls: fixture.loginCalls, loginPasswords: append([]string(nil), fixture.loginPasswords...),
		kiroDetailCalls: fixture.kiroDetailCalls, kiroCreateCalls: fixture.kiroCreateCalls,
		grokDetailCalls: fixture.grokDetailCalls, grokCreateCalls: fixture.grokCreateCalls,
		kiroDetailIDs: append([]string(nil), fixture.kiroDetailIDs...),
		grokDetailIDs: append([]string(nil), fixture.grokDetailIDs...),
		kiroAccounts:  cloneNestedAnyMap(fixture.kiroAccounts), grokTokens: cloneNestedAnyMap(fixture.grokTokens),
		singletonConfigs: cloneNestedAnyMap(fixture.singletonConfigs),
	}
}

func newAny2APIRawServer(t *testing.T, providerHandler http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/admin/api/login" {
			writer.Header().Set("content-type", "application/json")
			_, _ = writer.Write([]byte(`{"ok":true,"token":"fixture-session"}`))
			return
		}
		if request.Header.Get("authorization") != "Bearer fixture-session" {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		providerHandler(writer, request)
	}))
	t.Cleanup(server.Close)
	return server
}

func writeAny2APIJSON(writer http.ResponseWriter, status int, value any) {
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func cloneAnyMap(value map[string]any) map[string]any {
	cloned := make(map[string]any, len(value))
	for key, item := range value {
		cloned[key] = item
	}
	return cloned
}

func previousAny2APIMaterial(kind string) string {
	return "FIXTURE_PREVIOUS_ANY2API_" + strings.ToUpper(kind)
}

func cloneNestedAnyMap(value map[string]map[string]any) map[string]map[string]any {
	cloned := make(map[string]map[string]any, len(value))
	for key, item := range value {
		cloned[key] = cloneAnyMap(item)
	}
	return cloned
}

func TestAny2APIFixtureCloneHelpers(t *testing.T) {
	input := map[string]map[string]any{"fixture": {"value": "one"}}
	cloned := cloneNestedAnyMap(input)
	cloned["fixture"]["value"] = "two"
	if reflect.DeepEqual(input, cloned) || input["fixture"]["value"] != "one" {
		t.Fatalf("fixture clone mutated input: input=%#v clone=%#v", input, cloned)
	}
}
