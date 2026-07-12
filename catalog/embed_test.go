package catalog_test

import (
	"reflect"
	"sort"
	"testing"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

func TestMailAddressConnectorManifestsAreModeSpecific(t *testing.T) {
	tests := []struct {
		connectorID   string
		source        string
		wantFields    []string
		forbidden     []string
		redactedField string
		config        map[string]any
	}{
		{
			connectorID: "mail-address-static-pool", source: "static-pool",
			wantFields:    []string{"allowed_domains", "pool_ref", "retrieval_providers", "source"},
			forbidden:     []string{"allocation_url", "domain", "local_part_template"},
			redactedField: "pool_ref",
			config: map[string]any{
				"source": "static-pool", "pool_ref": "file:///run/keypool/mail-pool.json",
				"allowed_domains":     []any{"example.invalid"},
				"retrieval_providers": map[string]any{"example.invalid": "mail-message-api"},
			},
		},
		{
			connectorID: "mail-address-catch-all-domain", source: "catch-all-domain",
			wantFields: []string{"allowed_domains", "domain", "local_part_template", "retrieval_providers", "source"},
			forbidden:  []string{"allocation_url", "pool_ref", "response_address_path"},
			config: map[string]any{
				"source": "catch-all-domain", "domain": "example.invalid",
				"local_part_template": "keypool-{random}",
				"allowed_domains":     []any{"example.invalid"},
				"retrieval_providers": map[string]any{"example.invalid": "mail-message-imap"},
			},
		},
		{
			connectorID: "mail-address-allocation-api", source: "allocation-api",
			wantFields: []string{
				"allocation_url", "allowed_domains", "request_method",
				"response_address_path", "retrieval_providers", "source",
			},
			forbidden: []string{"domain", "local_part_template", "pool_ref"},
			config: map[string]any{
				"source": "allocation-api", "allocation_url": "https://mail.invalid/allocate",
				"request_method": "POST", "response_address_path": "data.address",
				"allowed_domains":     []any{"example.invalid"},
				"retrieval_providers": map[string]any{"example.invalid": "mail-message-api"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.connectorID, func(t *testing.T) {
			manifest, err := catalogdata.Connector(test.connectorID)
			if err != nil {
				t.Fatalf("load mail address connector: %v", err)
			}
			if err := contracts.ValidateV1("connector-manifest", manifest); err != nil {
				t.Fatalf("validate mail address connector: %v", err)
			}
			if manifest["kind"] != "mail-address" {
				t.Fatalf("mail address connector kind=%#v", manifest["kind"])
			}
			contribution, err := keyconfig.ContributionFromConnector("mail.address", manifest)
			if err != nil {
				t.Fatalf("create mail address contribution: %v", err)
			}
			questions, err := keyconfig.GenerateQuestions([]keyconfig.Contribution{contribution})
			if err != nil {
				t.Fatalf("generate mail address questions: %v", err)
			}
			fields := make([]string, 0, len(questions))
			secret := false
			for _, question := range questions {
				fields = append(fields, question.ID[len("mail.address."):])
				if question.ID == "mail.address."+test.redactedField {
					secret = question.Secret
				}
				if question.ID == "mail.address.source" &&
					!reflect.DeepEqual(question.Options, []keyconfig.Option{{ID: test.source, Name: test.source}}) {
					t.Fatalf("source options=%#v", question.Options)
				}
			}
			sort.Strings(fields)
			if !reflect.DeepEqual(fields, test.wantFields) {
				t.Fatalf("mail address fields=%#v want %#v", fields, test.wantFields)
			}
			for _, forbidden := range test.forbidden {
				for _, field := range fields {
					if field == forbidden {
						t.Fatalf("mode %q exposed forbidden field %q", test.source, forbidden)
					}
				}
			}
			if test.redactedField != "" && !secret {
				t.Fatalf("mail address secret field %q is not redacted", test.redactedField)
			}
			if err := keyconfig.ValidateContributionValues(
				[]keyconfig.Contribution{contribution},
				map[string]any{"mail": map[string]any{"address": test.config}},
			); err != nil {
				t.Fatalf("valid mode-specific mail address config rejected: %v", err)
			}
		})
	}
}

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
