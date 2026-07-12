package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateQuestionsCoversApprovedWizardCapabilities(t *testing.T) {
	connectorSources := []struct {
		file   string
		prefix string
	}{
		{file: "profile-core.json", prefix: ""},
		{file: "llm.json", prefix: "llm"},
		{file: "mail-address-allocation-api.json", prefix: "mail.address"},
		{file: "mail-message-api.json", prefix: "mail.message"},
		{file: "proxy-extraction-api.json", prefix: "proxy"},
		{file: "solver.json", prefix: "solver"},
		{file: "sink-local.json", prefix: "sinks.local"},
		{file: "sink-sub2api.json", prefix: "sinks.panel_a"},
		{file: "sink-sub2api.json", prefix: "sinks.panel_b"},
		{file: "sink-any2api.json", prefix: "sinks.any2api"},
		{file: "sink-custom.json", prefix: "sinks.custom"},
	}
	contributions := make([]Contribution, 0, len(connectorSources)+1)
	for _, source := range connectorSources {
		manifest := readCatalogDocument(t, "connectors", source.file)
		contribution, err := ContributionFromConnector(source.prefix, manifest)
		if err != nil {
			t.Fatalf("connector contribution %s: %v", source.file, err)
		}
		contributions = append(contributions, contribution)
	}
	siteContribution, err := ContributionFromSite(
		"sites.fixture",
		readCatalogDocument(t, "sites", "fixture-site.json"),
	)
	if err != nil {
		t.Fatalf("site contribution: %v", err)
	}
	contributions = append(contributions, siteContribution)

	questions, err := GenerateQuestions(contributions)
	if err != nil {
		t.Fatalf("generate questions: %v", err)
	}
	byID := make(map[string]Question, len(questions))
	for _, question := range questions {
		if _, duplicate := byID[question.ID]; duplicate {
			t.Fatalf("duplicate question ID %q", question.ID)
		}
		byID[question.ID] = question
	}
	for _, id := range []string{
		"protocol",
		"sites.selected",
		"sinks.selected",
		"naming.key_template",
		"llm.protocol",
		"llm.base_url",
		"llm.model",
		"llm.headers",
		"llm.timeout_ms",
		"llm.api_key_ref",
		"mail.address.source",
		"mail.address.allocation_url",
		"mail.address.request_method",
		"mail.address.response_address_path",
		"mail.address.allowed_domains",
		"mail.address.retrieval_provider_ids",
		"mail.message.source",
		"mail.message.auth_ref",
		"mail.message.api.method",
		"mail.message.api.url",
		"mail.message.api.allow_insecure_http",
		"mail.message.api.headers",
		"mail.message.api.request_body",
		"mail.message.api.items_path",
		"mail.message.api.next_cursor_path",
		"mail.message.api.cursor_request_field",
		"mail.message.api.timeout_ms",
		"mail.message.api.poll_interval_ms",
		"mail.message.api.max_pages",
		"mail.message.api.max_response_bytes",
		"mail.message.api.max_messages",
		"mail.message.api.success_status_codes",
		"mail.message.api.fields.message_id",
		"mail.message.api.fields.sender",
		"mail.message.api.fields.subject",
		"mail.message.api.fields.body_text",
		"mail.message.api.fields.body_html",
		"mail.message.api.fields.received_at",
		"proxy.endpoint",
		"proxy.allow_insecure_http",
		"proxy.auth_ref",
		"proxy.timeout_ms",
		"proxy.max_response_bytes",
		"proxy.ttl_seconds",
		"proxy.tags",
		"proxy.site_ids",
		"proxy.capacity",
		"solver.provider",
		"solver.token_ref",
		"solver.capabilities",
		"solver.create_endpoint",
		"solver.poll_endpoint",
		"solver.cancel_endpoint",
		"solver.allow_insecure_http",
		"solver.timeout_ms",
		"solver.poll_interval_ms",
		"solver.max_polls",
		"solver.max_response_bytes",
		"solver.proxy_policy",
		"sites.fixture.discovery.api_key_ref",
		"sites.fixture.discovery.session_ref",
		"sites.fixture.discovery.user_id",
		"sites.fixture.selected_groups",
		"sites.fixture.name",
		"sites.fixture.group",
		"sites.fixture.unlimited",
		"sites.fixture.expires_at",
		"sites.fixture.quota",
		"sites.fixture.models",
		"sinks.local.directory",
		"sinks.local.encryption_key_ref",
		"sinks.panel_a.base_url",
		"sinks.panel_a.admin_key_ref",
		"sinks.panel_a.upload_mode",
		"sinks.panel_a.name_template",
		"sinks.panel_a.destination_group",
		"sinks.panel_a.concurrency",
		"sinks.panel_a.priority",
		"sinks.panel_a.rate",
		"sinks.panel_a.load_factor",
		"sinks.panel_a.proxy_policy",
		"sinks.panel_a.model_mapping",
		"sinks.panel_a.schedulable",
		"sinks.panel_b.destination_group",
		"sinks.any2api.base_url",
		"sinks.any2api.admin_password_ref",
		"sinks.any2api.delivery.provider",
		"sinks.any2api.delivery.cardinality",
		"sinks.any2api.delivery.name_template",
		"sinks.any2api.delivery.activate",
		"sinks.any2api.delivery.singleton_policy",
		"sinks.custom.endpoint",
		"sinks.custom.auth_ref",
		"sinks.custom.mapping",
		"triggers.mode",
		"triggers.random_window.min_seconds",
		"triggers.random_window.max_seconds",
		"triggers.random_window.quiet_start",
		"triggers.random_window.quiet_end",
		"triggers.random_window.quiet_timezone",
		"triggers.random_window.concurrency",
		"triggers.api.enabled",
		"triggers.pool_demand.sink_id",
		"triggers.pool_demand.minimum_usable",
		"triggers.pool_demand.target",
		"triggers.pool_demand.lookahead_seconds",
		"triggers.pool_demand.burst_cap",
		"triggers.pool_demand.snapshot_window",
		"triggers.pool_demand.concurrency",
		"triggers.pool_demand.stock_policy",
		"github_stock.enabled",
		"github_stock.target",
		"github_stock.trigger_mode",
		"github_stock.random_window.min_seconds",
		"github_stock.random_window.max_seconds",
		"github_stock.random_window.quiet_start",
		"github_stock.random_window.quiet_end",
		"github_stock.random_window.quiet_timezone",
		"github_stock.lookahead_seconds",
		"github_stock.burst_cap",
		"github_stock.snapshot_window",
		"github_stock.concurrency",
		"githubSession.mode",
		"githubSession.sourceIdentityRef",
		"githubSession.username",
		"githubSession.emailSecretRef",
		"githubSession.passwordSecretRef",
		"githubSession.mailboxResourceId",
		"githubSession.otp.providerTask",
		"githubSession.browser.headless",
		"githubSession.browser.locale",
		"githubSession.browser.timezoneId",
		"githubSession.browser.proxyPolicy",
		"githubSession.browser.proxyResourceId",
		"githubSession.browser.proxySecretRef",
	} {
		if _, ok := byID[id]; !ok {
			t.Errorf("approved wizard question %q was not generated", id)
		}
	}

	secret := byID["llm.api_key_ref"]
	if !secret.Secret || !secret.UnsetAllowed || secret.Required {
		t.Fatalf("optional LLM secret metadata=%#v", secret)
	}
	groups := byID["sinks.panel_a.destination_group"]
	if groups.OptionSource != "sinks.panel_a.groups" || groups.Label == "" || groups.Help == "" {
		t.Fatalf("panel group metadata=%#v", groups)
	}
	for _, id := range []string{
		"sites.fixture.discovery.api_key_ref",
		"sites.fixture.discovery.session_ref",
	} {
		if question := byID[id]; !question.Secret || !question.Required {
			t.Fatalf("site discovery secret metadata %s=%#v", id, question)
		}
	}
	siteGroups := byID["sites.fixture.selected_groups"]
	if siteGroups.OptionSource != "sites.fixture.groups" || !siteGroups.Multiple {
		t.Fatalf("site group metadata=%#v", siteGroups)
	}
	siteModels := byID["sites.fixture.models"]
	if siteModels.OptionSource != "sites.fixture.models" || !siteModels.Multiple {
		t.Fatalf("site model metadata=%#v", siteModels)
	}
	selectedSites := byID["sites.selected"]
	if selectedSites.OptionSource != "registry.sites" || !selectedSites.Multiple {
		t.Fatalf("site selection metadata=%#v", selectedSites)
	}
	capabilities := byID["solver.capabilities"]
	if !capabilities.Multiple || len(capabilities.Options) != 3 {
		t.Fatalf("solver capability metadata=%#v", capabilities)
	}
	for _, id := range []string{
		"githubSession.emailSecretRef",
		"githubSession.passwordSecretRef",
		"githubSession.browser.proxySecretRef",
	} {
		if question := byID[id]; !question.Secret {
			t.Fatalf("GitHub secret question metadata %s=%#v", id, question)
		}
	}
}

func TestSupervisedLocalSolverConnectorGeneratesOnlyClosedRuntimeQuestions(t *testing.T) {
	contribution, err := ContributionFromConnector(
		"solver", readCatalogDocument(t, "connectors", "solver-local.json"),
	)
	if err != nil {
		t.Fatalf("load local solver contribution: %v", err)
	}
	questions, err := GenerateQuestions([]Contribution{contribution})
	if err != nil {
		t.Fatalf("generate local solver questions: %v", err)
	}
	byID := make(map[string]Question, len(questions))
	for _, question := range questions {
		byID[question.ID] = question
	}
	for _, id := range []string{
		"solver.executable_path", "solver.config_path", "solver.arguments",
		"solver.capabilities", "solver.readiness_timeout_ms", "solver.shutdown_timeout_ms",
		"solver.poll_interval_ms", "solver.max_polls", "solver.max_start_attempts",
		"solver.proxy_policy",
	} {
		if _, exists := byID[id]; !exists {
			t.Errorf("missing local solver question %q", id)
		}
	}
	capabilities := byID["solver.capabilities"]
	if !capabilities.Multiple || len(capabilities.Options) != 1 ||
		capabilities.Options[0].ID != "turnstile" {
		t.Fatalf("local solver capability metadata=%#v", capabilities)
	}
	if byID["solver.config_path"].Secret {
		t.Fatal("local solver config path was treated as resolved secret material")
	}
}

func TestConnectorSecretFieldsSupportExistingCamelCaseSchema(t *testing.T) {
	path := filepath.Join("..", "..", "contracts", "examples", "v1", "valid", "connector-manifest.json")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read existing connector example: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(content, &manifest); err != nil {
		t.Fatalf("decode existing connector example: %v", err)
	}
	contribution, err := ContributionFromConnector("fixture", manifest)
	if err != nil {
		t.Fatalf("load existing connector contribution: %v", err)
	}
	questions, err := GenerateQuestions([]Contribution{contribution})
	if err != nil {
		t.Fatalf("generate existing connector questions: %v", err)
	}
	for _, question := range questions {
		if question.ID == "fixture.encryptionKeyRef" {
			if !question.Secret {
				t.Fatalf("manifest secretFields did not mark question secret: %#v", question)
			}
			return
		}
	}
	t.Fatalf("camelCase secret question was not generated: %#v", questions)
}

func TestMailTransportCatalogsExposeDisjointExplicitFields(t *testing.T) {
	tests := []struct {
		file   string
		prefix string
		want   []string
		other  string
	}{
		{
			file: "mail-message-imap.json", prefix: "mail.imap",
			want: []string{
				"mail.imap.auth_ref", "mail.imap.imap.host", "mail.imap.imap.port",
				"mail.imap.imap.tls_mode", "mail.imap.imap.folder",
				"mail.imap.imap.timeout_ms", "mail.imap.imap.max_messages",
				"mail.imap.imap.max_message_bytes",
			},
			other: "mail.imap.pop3.host",
		},
		{
			file: "mail-message-pop3.json", prefix: "mail.pop3",
			want: []string{
				"mail.pop3.auth_ref", "mail.pop3.pop3.host", "mail.pop3.pop3.port",
				"mail.pop3.pop3.tls_mode", "mail.pop3.pop3.timeout_ms",
				"mail.pop3.pop3.max_messages", "mail.pop3.pop3.max_message_bytes",
			},
			other: "mail.pop3.imap.folder",
		},
	}
	for _, test := range tests {
		t.Run(test.file, func(t *testing.T) {
			contribution, err := ContributionFromConnector(
				test.prefix,
				readCatalogDocument(t, "connectors", test.file),
			)
			if err != nil {
				t.Fatalf("load mail transport contribution: %v", err)
			}
			questions, err := GenerateQuestions([]Contribution{contribution})
			if err != nil {
				t.Fatalf("generate mail transport questions: %v", err)
			}
			byID := make(map[string]Question, len(questions))
			for _, question := range questions {
				byID[question.ID] = question
			}
			for _, id := range test.want {
				if _, exists := byID[id]; !exists {
					t.Errorf("missing mail transport question %q", id)
				}
			}
			if _, exists := byID[test.other]; exists {
				t.Errorf("mail transport exposed foreign question %q", test.other)
			}
			if question := byID[test.prefix+".auth_ref"]; !question.Secret || !question.Required {
				t.Errorf("mail transport auth metadata=%#v", question)
			}
		})
	}
}

func TestSiteOptionDiscoveryForcesCredentialReferenceQuestionsSecret(t *testing.T) {
	manifest := readCatalogDocument(t, "sites", "fixture-site.json")
	keyOptions := manifest["keyOptions"].(map[string]any)
	discovery := keyOptions["properties"].(map[string]any)["discovery"].(map[string]any)
	properties := discovery["properties"].(map[string]any)
	for _, field := range []string{"api_key_ref", "session_ref"} {
		delete(properties[field].(map[string]any)["x-keypool-ui"].(map[string]any), "secret")
	}
	contribution, err := ContributionFromSite("sites.fixture", manifest)
	if err != nil {
		t.Fatalf("load site discovery contribution: %v", err)
	}
	questions, err := GenerateQuestions([]Contribution{contribution})
	if err != nil {
		t.Fatalf("generate site discovery questions: %v", err)
	}
	want := map[string]bool{
		"sites.fixture.discovery.api_key_ref": false,
		"sites.fixture.discovery.session_ref": false,
	}
	for _, question := range questions {
		if _, tracked := want[question.ID]; tracked {
			want[question.ID] = question.Secret
		}
	}
	for id, secret := range want {
		if !secret {
			t.Errorf("site option credential question %q was not forced secret", id)
		}
	}
}

func TestSiteOptionDiscoveryRejectsMissingCredentialReferenceField(t *testing.T) {
	manifest := readCatalogDocument(t, "sites", "fixture-site.json")
	keyOptions := manifest["keyOptions"].(map[string]any)
	discovery := keyOptions["properties"].(map[string]any)["discovery"].(map[string]any)
	delete(discovery["properties"].(map[string]any), "session_ref")
	if _, err := ContributionFromSite("sites.fixture", manifest); err == nil {
		t.Fatal("site option discovery accepted a missing credential-reference field")
	}
}

func readCatalogDocument(t *testing.T, group, name string) map[string]any {
	t.Helper()
	path := filepath.Join("..", "..", "catalog", group, name)
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read catalog %s: %v", path, err)
	}
	var document map[string]any
	if err := json.Unmarshal(content, &document); err != nil {
		t.Fatalf("decode catalog %s: %v", path, err)
	}
	return document
}
