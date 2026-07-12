package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestDatabaseOptionDiscovererReturnsRegistryAndConfiguredSub2APIOptions(t *testing.T) {
	var requestCount int
	panel := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requestCount++
		if request.URL.Path != "/api/v1/admin/groups" || request.URL.Query().Get("page_size") != "50" {
			t.Errorf("option discovery request URL=%s", request.URL.String())
		}
		if request.Header.Get("x-api-key") != "fixture-admin-key" {
			t.Errorf("option discovery credential=%q", request.Header.Get("x-api-key"))
		}
		writer.Header().Set("content-type", "application/json")
		_, _ = writer.Write([]byte(`{"data":{"items":[{"id":"group-b","name":"Beta"},{"id":"group-a","name":"Alpha"}]}}`))
	}))
	defer panel.Close()

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "options.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open option-discovery database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	installedAt := "2026-07-11T23:50:00Z"
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('site-b', '1.0.0', '{}', ?, ?), ('site-a', '1.0.0', '{}', ?, ?);
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES ('sink-b', 'sink', '1.0.0', '{}', ?, ?),
		       ('mail-source', 'mail-message', '1.0.0', '{}', ?, ?),
		       ('sink-a', 'sink', '1.0.0', '{}', ?, ?);`,
		installedAt, installedAt, installedAt, installedAt,
		installedAt, installedAt, installedAt, installedAt, installedAt, installedAt,
	); err != nil {
		t.Fatalf("seed installed registry options: %v", err)
	}
	resolver := secrets.NewResolver(secrets.ResolverOptions{
		LookupEnv: func(name string) (string, bool) {
			if name == "FIXTURE_PANEL_KEY" {
				return "fixture-admin-key", true
			}
			return "", false
		},
	})
	now := time.Date(2026, 7, 11, 23, 55, 0, 0, time.UTC)
	discoverer, err := NewDatabaseOptionDiscoverer(databaseHandle, DatabaseOptionDiscoveryOptions{
		Now: func() time.Time { return now }, SecretResolver: resolver, Client: panel.Client(),
	})
	if err != nil {
		t.Fatalf("create database option discoverer: %v", err)
	}
	configJSON, err := json.Marshal(map[string]any{
		"sinks": map[string]any{
			"selected": []any{"panel_a"},
			"panel_a": map[string]any{
				"base_url": panel.URL, "admin_key_ref": "env://FIXTURE_PANEL_KEY",
			},
		},
	})
	if err != nil {
		t.Fatalf("encode option-discovery profile: %v", err)
	}
	snapshots, err := discoverer.Discover(context.Background(), profiles.Snapshot{ConfigJSON: string(configJSON)})
	if err != nil {
		t.Fatalf("discover database-backed options: %v", err)
	}
	if requestCount != 1 || len(snapshots) != 3 {
		t.Fatalf("option snapshots=%#v panelRequests=%d", snapshots, requestCount)
	}
	want := map[string][]keyconfig.Option{
		"registry.sites": {
			{ID: "site-a", Name: "site-a"}, {ID: "site-b", Name: "site-b"},
		},
		"registry.sinks": {
			{ID: "sink-a", Name: "sink-a"}, {ID: "sink-b", Name: "sink-b"},
		},
		"sinks.panel_a.groups": {
			{ID: "group-a", Name: "Alpha"}, {ID: "group-b", Name: "Beta"},
		},
	}
	for _, snapshot := range snapshots {
		if err := keyconfig.ValidateOptionSnapshot(snapshot, snapshot.Source); err != nil {
			t.Fatalf("validate option snapshot %q: %v", snapshot.Source, err)
		}
		if snapshot.FetchedAt != now || !reflect.DeepEqual(snapshot.Options, want[snapshot.Source]) {
			t.Fatalf("option snapshot=%#v want options=%#v", snapshot, want[snapshot.Source])
		}
		if strings.Contains(snapshot.RevisionSHA256, "fixture-admin-key") {
			t.Fatalf("option snapshot hash leaked secret: %#v", snapshot)
		}
		delete(want, snapshot.Source)
	}
	if len(want) != 0 {
		t.Fatalf("missing option sources=%#v", want)
	}
}

func TestDatabaseOptionDiscovererReturnsSelectedAuthenticatedSiteOptions(t *testing.T) {
	const (
		sessionValue = "session=fixture-database-site-session"
		apiKeyValue  = "fixture-database-site-api-key"
	)
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests = append(requests, request.URL.RequestURI())
		writer.Header().Set("content-type", "application/json")
		switch request.URL.RequestURI() {
		case "/api/user/self/groups":
			if request.Header.Get("Cookie") != sessionValue || request.Header.Get("new-api-user") != "42" {
				t.Errorf("database site group headers=%#v", request.Header)
			}
			_, _ = writer.Write([]byte(`{"success":true,"data":{"group-b":{"desc":"Beta"},"group-a":{"desc":"Alpha"}}}`))
		case "/v1/models":
			if request.Header.Get("Authorization") != "Bearer "+apiKeyValue {
				t.Errorf("database site model headers=%#v", request.Header)
			}
			_, _ = writer.Write([]byte(`{"data":[{"id":"model-b","name":"Model Beta"},{"id":"model-a","name":"Model Alpha"}]}`))
		default:
			t.Errorf("unexpected database site option request %s", request.URL.RequestURI())
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "site-options.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open site option database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	manifest, err := catalogdata.Site("fixture-site")
	if err != nil {
		t.Fatalf("load site option manifest: %v", err)
	}
	manifest["origins"].(map[string]any)["site"] = server.URL
	manifest["origins"].(map[string]any)["api"] = server.URL
	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode site option manifest: %v", err)
	}
	installedAt := "2026-07-12T05:00:00Z"
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('fixture-site', '1.2.0', ?, ?, ?)`,
		string(manifestJSON), installedAt, installedAt,
	); err != nil {
		t.Fatalf("install site option manifest: %v", err)
	}
	resolver := secrets.NewResolver(secrets.ResolverOptions{
		LookupEnv: func(name string) (string, bool) {
			switch name {
			case "FIXTURE_DATABASE_SITE_SESSION":
				return sessionValue, true
			case "FIXTURE_DATABASE_SITE_API_KEY":
				return apiKeyValue, true
			default:
				return "", false
			}
		},
	})
	now := time.Date(2026, 7, 12, 5, 5, 0, 0, time.UTC)
	discoverer, err := NewDatabaseOptionDiscoverer(databaseHandle, DatabaseOptionDiscoveryOptions{
		Now: func() time.Time { return now }, SecretResolver: resolver, Client: server.Client(),
	})
	if err != nil {
		t.Fatalf("create database site option discoverer: %v", err)
	}
	configJSON, err := json.Marshal(map[string]any{
		"sites": map[string]any{
			"selected": []any{"fixture-site"},
			"fixture-site": map[string]any{
				"discovery": map[string]any{
					"session_ref": "env://FIXTURE_DATABASE_SITE_SESSION",
					"user_id":     "42",
					"api_key_ref": "env://FIXTURE_DATABASE_SITE_API_KEY",
				},
				"selected_groups": []any{"group-old"},
				"models":          []any{"model-old"},
			},
		},
	})
	if err != nil {
		t.Fatalf("encode database site option profile: %v", err)
	}
	snapshots, err := discoverer.Discover(context.Background(), profiles.Snapshot{ConfigJSON: string(configJSON)})
	if err != nil {
		t.Fatalf("discover database-backed site options: %v", err)
	}
	if !reflect.DeepEqual(requests, []string{"/api/user/self/groups", "/v1/models"}) {
		t.Fatalf("database site option requests=%#v", requests)
	}
	want := map[string][]keyconfig.Option{
		"registry.sites": {{ID: "fixture-site", Name: "fixture-site"}},
		"registry.sinks": nil,
		"sites.fixture-site.groups": {
			{ID: "group-a", Name: "Alpha"}, {ID: "group-b", Name: "Beta"},
		},
		"sites.fixture-site.models": {
			{ID: "model-a", Name: "Model Alpha"}, {ID: "model-b", Name: "Model Beta"},
		},
	}
	if len(snapshots) != len(want) {
		t.Fatalf("database site option snapshots=%#v", snapshots)
	}
	encodedSnapshots, err := json.Marshal(snapshots)
	if err != nil {
		t.Fatalf("encode database site option snapshots: %v", err)
	}
	if strings.Contains(string(encodedSnapshots), sessionValue) || strings.Contains(string(encodedSnapshots), apiKeyValue) {
		t.Fatalf("database site option snapshots leaked authentication: %s", encodedSnapshots)
	}
	for _, snapshot := range snapshots {
		if snapshot.FetchedAt != now || !reflect.DeepEqual(snapshot.Options, want[snapshot.Source]) {
			t.Errorf("database site option snapshot=%#v want=%#v", snapshot, want[snapshot.Source])
		}
		delete(want, snapshot.Source)
	}
	if len(want) != 0 {
		t.Fatalf("missing database site option snapshots=%#v", want)
	}
}

func TestDatabaseOptionDiscovererDoesNotForwardSecretHeadersAcrossRedirects(t *testing.T) {
	var redirectedRequests int
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		redirectedRequests++
		if request.Header.Get("x-api-key") != "" {
			t.Errorf("redirect target received secret header")
		}
		writer.WriteHeader(http.StatusOK)
	}))
	defer redirectTarget.Close()
	redirectSource := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, redirectTarget.URL+"/groups", http.StatusTemporaryRedirect)
	}))
	defer redirectSource.Close()

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "redirect-options.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open redirect option database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	discoverer, err := NewDatabaseOptionDiscoverer(databaseHandle, DatabaseOptionDiscoveryOptions{
		SecretResolver: secrets.NewResolver(secrets.ResolverOptions{
			LookupEnv: func(name string) (string, bool) { return "fixture-redirect-value", true },
		}),
		Client: redirectSource.Client(),
	})
	if err != nil {
		t.Fatalf("create redirect option discoverer: %v", err)
	}
	configJSON, err := json.Marshal(map[string]any{
		"sinks": map[string]any{"panel": map[string]any{
			"base_url": redirectSource.URL, "admin_key_ref": "env://FIXTURE_REDIRECT_KEY",
		}},
	})
	if err != nil {
		t.Fatalf("encode redirect option profile: %v", err)
	}
	if _, err := discoverer.Discover(context.Background(), profiles.Snapshot{ConfigJSON: string(configJSON)}); err == nil {
		t.Fatal("option discovery accepted a redirect response")
	}
	if redirectedRequests != 0 {
		t.Fatalf("option discovery followed redirect %d times", redirectedRequests)
	}
}
