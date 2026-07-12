package siteoptions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestDiscovererUsesAuthenticatedNewAPISessionForGroups(t *testing.T) {
	const sessionCookie = "session=fixture-site-session"
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		if request.Method != http.MethodGet || request.URL.RequestURI() != "/api/user/self/groups" {
			t.Errorf("group discovery request=%s %s", request.Method, request.URL.RequestURI())
		}
		for name, want := range map[string]string{
			"Accept":       "application/json",
			"Cookie":       sessionCookie,
			"new-api-user": "42",
			"Origin":       serverURLFromRequest(request),
			"Referer":      serverURLFromRequest(request) + "/keys",
		} {
			if got := request.Header.Get(name); got != want {
				t.Errorf("group discovery header %s=%q want %q", name, got, want)
			}
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"success":true,"data":{"premium":{"label":"Premium"},"default":{"desc":"Default","ratio":1}}}`))
	}))
	defer server.Close()

	discoverer := newFixtureDiscoverer(t, server, sessionCookie, "fixture-bootstrap-key")
	options, err := discoverer.Discover(
		context.Background(), "sites.fixture.groups", fixtureValues(),
	)
	if err != nil {
		t.Fatalf("discover authenticated site groups: %v", err)
	}
	want := []keyconfig.Option{{ID: "default", Name: "Default"}, {ID: "premium", Name: "Premium"}}
	if requests != 1 || !reflect.DeepEqual(options, want) {
		t.Fatalf("group options=%#v requests=%d want=%#v", options, requests, want)
	}
	if strings.Contains(toJSON(t, options), sessionCookie) {
		t.Fatalf("group options leaked session material: %#v", options)
	}
}

func TestDiscovererUsesBearerCredentialForOpenAIModels(t *testing.T) {
	const apiKey = "fixture-bootstrap-key"
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		if request.Method != http.MethodGet || request.URL.RequestURI() != "/v1/models" {
			t.Errorf("model discovery request=%s %s", request.Method, request.URL.RequestURI())
		}
		if got := request.Header.Get("Authorization"); got != "Bearer "+apiKey {
			t.Errorf("model discovery authorization=%q", got)
		}
		if got := request.Header.Get("Accept"); got != "application/json" {
			t.Errorf("model discovery accept=%q", got)
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"object":"list","data":[{"id":"model-z"},{"id":"model-a"}]}`))
	}))
	defer server.Close()

	discoverer := newFixtureDiscoverer(t, server, "session=fixture-site-session", apiKey)
	options, err := discoverer.Discover(
		context.Background(), "sites.fixture.models", fixtureValues(),
	)
	if err != nil {
		t.Fatalf("discover authenticated site models: %v", err)
	}
	want := []keyconfig.Option{{ID: "model-a", Name: "model-a"}, {ID: "model-z", Name: "model-z"}}
	if requests != 1 || !reflect.DeepEqual(options, want) {
		t.Fatalf("model options=%#v requests=%d want=%#v", options, requests, want)
	}
	if strings.Contains(toJSON(t, options), apiKey) {
		t.Fatalf("model options leaked API credential: %#v", options)
	}
}

func TestDiscovererUsesManifestSelectedEndpointOrigin(t *testing.T) {
	const sessionCookie = "session=fixture-origin-session"
	var siteRequests, apiRequests int
	siteServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		siteRequests++
		if request.URL.Path != "/api/user/self/groups" {
			t.Errorf("site-origin request path=%q", request.URL.Path)
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"success":true,"data":{"default":{"desc":"Default"}}}`))
	}))
	defer siteServer.Close()
	apiServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		apiRequests++
		if request.URL.Path != "/v1/models" {
			t.Errorf("API-origin request path=%q", request.URL.Path)
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"data":[{"id":"model-origin"}]}`))
	}))
	defer apiServer.Close()

	discoverer := newFixtureDiscovererWithOrigins(
		t, siteServer.URL, apiServer.URL, siteServer.Client(), sessionCookie, "fixture-bootstrap-key",
	)
	if _, err := discoverer.Discover(context.Background(), "sites.fixture.groups", fixtureValues()); err != nil {
		t.Fatalf("discover site-origin groups: %v", err)
	}
	if _, err := discoverer.Discover(context.Background(), "sites.fixture.models", fixtureValues()); err != nil {
		t.Fatalf("discover API-origin models: %v", err)
	}
	if siteRequests != 1 || apiRequests != 1 {
		t.Fatalf("site-origin requests site=%d api=%d", siteRequests, apiRequests)
	}
}

func TestDiscovererRejectsRedirectWithoutForwardingSiteCredential(t *testing.T) {
	const sessionCookie = "session=fixture-redirect-session"
	redirectedRequests := 0
	target := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		redirectedRequests++
		if request.Header.Get("Cookie") != "" || request.Header.Get("new-api-user") != "" {
			t.Errorf("redirect target received site authentication headers")
		}
		writer.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, target.URL+"/groups", http.StatusTemporaryRedirect)
	}))
	defer source.Close()

	discoverer := newFixtureDiscoverer(t, source, sessionCookie, "fixture-bootstrap-key")
	_, err := discoverer.Discover(context.Background(), "sites.fixture.groups", fixtureValues())
	if err == nil {
		t.Fatal("site option discovery accepted a redirect")
	}
	if redirectedRequests != 0 {
		t.Fatalf("site option discovery followed %d redirects", redirectedRequests)
	}
	if strings.Contains(err.Error(), sessionCookie) {
		t.Fatalf("site option discovery error leaked session material: %v", err)
	}
}

func TestDiscovererRejectsCredentialReflectedByRemoteOption(t *testing.T) {
	apiKey := strings.Join([]string{"fixture", "reflected", "credential"}, "-")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"data":[{"id":` + quotedTestJSON(t, apiKey) + `}]}`))
	}))
	defer server.Close()

	discoverer := newFixtureDiscoverer(t, server, "session=fixture-site-session", apiKey)
	_, err := discoverer.Discover(context.Background(), "sites.fixture.models", fixtureValues())
	if err == nil {
		t.Fatal("site option discovery accepted a reflected credential")
	}
	if strings.Contains(err.Error(), apiKey) {
		t.Fatalf("site option reflection error leaked credential: %v", err)
	}
}

func TestDiscovererRejectsControlCharactersInRemoteOption(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"data":[{"id":"model-safe","name":"\u001b[31minjected"}]}`))
	}))
	defer server.Close()

	discoverer := newFixtureDiscoverer(
		t, server, "session=fixture-site-session", "fixture-bootstrap-key",
	)
	if _, err := discoverer.Discover(context.Background(), "sites.fixture.models", fixtureValues()); err == nil {
		t.Fatal("site option discovery accepted terminal control characters")
	}
}

func TestDiscovererClassifiesKnownNewAPIRejectionAsFatal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"success":false,"message":"untrusted remote detail"}`))
	}))
	defer server.Close()

	discoverer := newFixtureDiscoverer(
		t, server, "session=fixture-site-session", "fixture-bootstrap-key",
	)
	_, err := discoverer.Discover(context.Background(), "sites.fixture.groups", fixtureValues())
	var failure *workflow.TypedError
	if !errors.As(err, &failure) || failure.Category != workflow.ErrorFatal ||
		failure.Field != "sites.fixture.groups" {
		t.Fatalf("new-api rejection error=%#v", err)
	}
	if strings.Contains(err.Error(), "untrusted remote detail") {
		t.Fatalf("new-api rejection error included remote detail: %v", err)
	}
}

func newFixtureDiscoverer(
	t *testing.T,
	server *httptest.Server,
	sessionCookie string,
	apiKey string,
) *Discoverer {
	t.Helper()
	return newFixtureDiscovererWithOrigins(
		t, server.URL, server.URL, server.Client(), sessionCookie, apiKey,
	)
}

func newFixtureDiscovererWithOrigins(
	t *testing.T,
	siteOrigin string,
	apiOrigin string,
	client *http.Client,
	sessionCookie string,
	apiKey string,
) *Discoverer {
	t.Helper()
	manifest := map[string]any{
		"schemaVersion": "v1",
		"siteId":        "fixture-site",
		"version":       "1.0.0",
		"origins":       map[string]any{"site": siteOrigin, "api": apiOrigin},
		"panelFamily":   "new-api",
		"endpoints": map[string]any{
			"listGroups": map[string]any{"method": "GET", "path": "/api/user/self/groups"},
			"listModels": map[string]any{"method": "GET", "path": "/v1/models"},
		},
		"optionDiscovery": map[string]any{
			"groups": map[string]any{
				"endpoint": "listGroups", "origin": "site", "adapter": "new-api-session-groups",
				"credentialField": "discovery.session_ref", "identityField": "discovery.user_id",
			},
			"models": map[string]any{
				"endpoint": "listModels", "origin": "api", "adapter": "openai-bearer-models",
				"credentialField": "discovery.api_key_ref",
			},
		},
	}
	resolver := secrets.NewResolver(secrets.ResolverOptions{
		LookupEnv: func(name string) (string, bool) {
			switch name {
			case "FIXTURE_SITE_SESSION":
				return sessionCookie, true
			case "FIXTURE_SITE_API_KEY":
				return apiKey, true
			default:
				return "", false
			}
		},
	})
	discoverer, err := NewDiscoverer(manifest, "sites.fixture", Options{
		SecretResolver: resolver,
		Client:         client,
		Timeout:        time.Second,
	})
	if err != nil {
		t.Fatalf("create site option discoverer: %v", err)
	}
	return discoverer
}

func fixtureValues() map[string]any {
	return map[string]any{"sites": map[string]any{"fixture": map[string]any{
		"discovery": map[string]any{
			"session_ref": "env://FIXTURE_SITE_SESSION",
			"user_id":     "42",
			"api_key_ref": "env://FIXTURE_SITE_API_KEY",
		},
	}}}
}

func serverURLFromRequest(request *http.Request) string {
	return "http://" + request.Host
}

func toJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode test value: %v", err)
	}
	return string(encoded)
}

func quotedTestJSON(t *testing.T, value string) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("quote test JSON: %v", err)
	}
	return string(encoded)
}
