package catalog_test

import (
	"testing"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

func TestProxyConnectorManifestsAreGoOwnedAndClosed(t *testing.T) {
	tests := []struct {
		name             string
		redactedQuestion string
		config           map[string]any
	}{
		{
			name:             "proxy-static-secret",
			redactedQuestion: "proxy.resources",
			config: map[string]any{
				"resources": []any{map[string]any{
					"id": "static-us", "url_ref": "env://PROXY_STATIC_US",
					"tags": []any{"region-us"}, "site_ids": []any{"github.com"}, "capacity": 2,
				}},
			},
		},
		{
			name:             "proxy-extraction-api",
			redactedQuestion: "proxy.auth_ref",
			config: map[string]any{
				"endpoint": "https://proxy.invalid/extract", "allow_insecure_http": false,
				"auth_ref": "env://PROXY_EXTRACTION_TOKEN", "timeout_ms": 1000,
				"max_response_bytes": 4096, "ttl_seconds": 30, "capacity": 1,
				"tags": []any{"region-us"}, "site_ids": []any{"github.com"},
			},
		},
		{
			name:             "proxy-rotating-gateway",
			redactedQuestion: "proxy.gateway_url_ref",
			config: map[string]any{
				"resource_id": "gateway-us", "gateway_url_ref": "env://PROXY_GATEWAY_US",
				"tags": []any{"region-us"}, "site_ids": []any{"github.com"}, "capacity": 4,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			manifest, err := catalogdata.Connector(test.name)
			if err != nil {
				t.Fatalf("load proxy connector: %v", err)
			}
			if err := contracts.ValidateV1("connector-manifest", manifest); err != nil {
				t.Fatalf("validate proxy connector manifest: %v", err)
			}
			implementation, _ := manifest["implementation"].(map[string]any)
			if manifest["connectorId"] != test.name || manifest["kind"] != "proxy" ||
				implementation["type"] != "go" || implementation["endpoint"] != nil ||
				implementation["driver"] != nil {
				t.Fatalf("proxy connector ownership is not closed: %#v", manifest)
			}
			contribution, err := keyconfig.ContributionFromConnector("proxy", manifest)
			if err != nil {
				t.Fatalf("create proxy contribution: %v", err)
			}
			questions, err := keyconfig.GenerateQuestions([]keyconfig.Contribution{contribution})
			if err != nil {
				t.Fatalf("generate proxy questions: %v", err)
			}
			secret := false
			for _, question := range questions {
				if question.ID == test.redactedQuestion {
					secret = question.Secret
				}
			}
			if !secret {
				t.Fatalf("redacted question %q was not generated", test.redactedQuestion)
			}
			values := map[string]any{"proxy": test.config}
			if err := keyconfig.ValidateContributionValues(
				[]keyconfig.Contribution{contribution}, values,
			); err != nil {
				t.Fatalf("valid proxy config rejected: %v", err)
			}
			test.config["unknown_fixture_field"] = true
			if err := keyconfig.ValidateContributionValues(
				[]keyconfig.Contribution{contribution}, values,
			); err == nil {
				t.Fatal("proxy config with unknown field accepted")
			}
		})
	}
}

func TestAny2APIConnectorManifestDeclaresOnlyVerifiedHTTPCapabilities(t *testing.T) {
	manifest, err := catalogdata.Connector("sink-any2api")
	if err != nil {
		t.Fatalf("load Any2API connector: %v", err)
	}
	if err := contracts.ValidateV1("connector-manifest", manifest); err != nil {
		t.Fatalf("validate Any2API connector: %v", err)
	}
	implementation, _ := manifest["implementation"].(map[string]any)
	if manifest["kind"] != "sink" || implementation["type"] != "http" ||
		implementation["driver"] != "any2api" {
		t.Fatalf("Any2API connector implementation=%#v", implementation)
	}
	wantCapabilities := map[string]bool{
		"sink.health": true, "sink.lookup-idempotency": true, "sink.upsert-credential": true,
		"sink.any2api.kiro.collection": true, "sink.any2api.grok.collection": true,
		"sink.any2api.cursor.singleton": true, "sink.any2api.chatgpt.singleton": true,
		"sink.any2api.blink.singleton": true,
	}
	for _, raw := range manifest["capabilities"].([]any) {
		capability, _ := raw.(string)
		delete(wantCapabilities, capability)
		if capability == "sink.any2api.windsurf.collection" || capability == "sink.discover-options" {
			t.Fatalf("Any2API connector advertises unverified capability %q", capability)
		}
	}
	if len(wantCapabilities) != 0 {
		t.Fatalf("Any2API connector missing capabilities=%#v", wantCapabilities)
	}
	contribution, err := keyconfig.ContributionFromConnector("sinks.any2api", manifest)
	if err != nil {
		t.Fatalf("create Any2API contribution: %v", err)
	}
	values := map[string]any{"sinks": map[string]any{"any2api": map[string]any{
		"base_url": "https://any2api.invalid", "admin_password_ref": "env://ANY2API_ADMIN_PASSWORD",
		"delivery": map[string]any{
			"provider": "kiro", "cardinality": "collection",
			"name_template": "keypool-{site}-{group}", "activate": true,
		},
	}}}
	if err := keyconfig.ValidateContributionValues([]keyconfig.Contribution{contribution}, values); err != nil {
		t.Fatalf("valid Any2API config rejected: %v", err)
	}
	questions, err := keyconfig.GenerateQuestions([]keyconfig.Contribution{contribution})
	if err != nil {
		t.Fatalf("generate Any2API questions: %v", err)
	}
	secretFound := false
	for _, question := range questions {
		if question.ID == "sinks.any2api.admin_password_ref" {
			secretFound = question.Secret && question.Required
		}
	}
	if !secretFound {
		t.Fatal("Any2API admin password question is not a required secret reference")
	}
}

func TestProfileCoreProxyPoliciesMatchRuntimeChoices(t *testing.T) {
	manifest, err := catalogdata.Connector("profile-core")
	if err != nil {
		t.Fatalf("load profile core: %v", err)
	}
	configSchema := manifest["configSchema"].(map[string]any)
	githubSession := configSchema["properties"].(map[string]any)["githubSession"].(map[string]any)
	browser := githubSession["properties"].(map[string]any)["browser"].(map[string]any)
	contribution := keyconfig.Contribution{
		Prefix: "browser", SourceID: "profile-core-browser", Schema: browser,
	}
	valid := []map[string]any{
		{"headless": true, "proxyPolicy": "direct"},
		{"headless": true, "proxyPolicy": "optional"},
		{
			"headless": true, "proxyPolicy": "optional",
			"proxyProviderId": "proxy-static-secret", "proxyTags": []any{"region-us"},
		},
		{
			"headless": true, "proxyPolicy": "optional",
			"proxyResourceId": "proxy-legacy", "proxySecretRef": "env://PROXY_LEGACY",
		},
		{
			"headless": true, "proxyPolicy": "required",
			"proxyProviderId": "proxy-extraction-api",
		},
		{
			"headless": true, "proxyPolicy": "required",
			"proxyResourceId": "proxy-legacy", "proxySecretRef": "env://PROXY_LEGACY",
		},
	}
	for index, browserConfig := range valid {
		if err := keyconfig.ValidateContributionValues(
			[]keyconfig.Contribution{contribution}, map[string]any{"browser": browserConfig},
		); err != nil {
			t.Errorf("valid proxy policy case %d rejected: %v", index, err)
		}
	}
	invalid := []map[string]any{
		{"headless": true, "proxyPolicy": "direct", "proxyProviderId": "proxy-static-secret"},
		{"headless": true, "proxyPolicy": "direct", "proxyTags": []any{"region-us"}},
		{"headless": true, "proxyPolicy": "optional", "proxyResourceId": "proxy-legacy"},
		{"headless": true, "proxyPolicy": "optional", "proxySecretRef": "env://PROXY_LEGACY"},
		{"headless": true, "proxyPolicy": "optional", "proxyTags": []any{"region-us"}},
		{
			"headless": true, "proxyPolicy": "optional",
			"proxyProviderId": "proxy-static-secret",
			"proxyResourceId": "proxy-legacy", "proxySecretRef": "env://PROXY_LEGACY",
		},
		{"headless": true, "proxyPolicy": "required"},
		{
			"headless": true, "proxyPolicy": "required",
			"proxyProviderId": "proxy-static-secret", "proxyTags": []any{"region-us", "region-us"},
		},
	}
	for index, browserConfig := range invalid {
		if err := keyconfig.ValidateContributionValues(
			[]keyconfig.Contribution{contribution}, map[string]any{"browser": browserConfig},
		); err == nil {
			t.Errorf("invalid proxy policy case %d accepted: %#v", index, browserConfig)
		}
	}
}
