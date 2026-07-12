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
		{file: "proxy.json", prefix: "proxy"},
		{file: "solver.json", prefix: "solver"},
		{file: "sink-local.json", prefix: "sinks.local"},
		{file: "sink-sub2api.json", prefix: "sinks.panel_a"},
		{file: "sink-sub2api.json", prefix: "sinks.panel_b"},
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
		"mail.message.base_url",
		"mail.message.auth_ref",
		"mail.message.request.list_path",
		"mail.message.request.detail_path",
		"mail.message.pagination.cursor_request_field",
		"mail.message.pagination.next_cursor_path",
		"mail.message.poll.interval_ms",
		"mail.message.poll.timeout_ms",
		"mail.message.fields.message_id",
		"mail.message.fields.sender",
		"mail.message.fields.subject",
		"mail.message.fields.body_text",
		"mail.message.fields.body_html",
		"mail.message.fields.received_at",
		"mail.message.otp.pattern",
		"mail.message.snapshot.enabled",
		"mail.message.claim.enabled",
		"mail.message.claim.ttl_seconds",
		"mail.message.resend.enabled",
		"mail.message.resend.after_seconds",
		"mail.message.resend.max_attempts",
		"mail.message.stale.min_received_at",
		"mail.message.stale.reject_reused_message_ids",
		"proxy.lease_endpoint",
		"proxy.release_endpoint",
		"proxy.tags",
		"proxy.capacity",
		"solver.provider",
		"solver.token_ref",
		"solver.capabilities",
		"solver.create_endpoint",
		"solver.poll_endpoint",
		"solver.cancel_endpoint",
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
	if !capabilities.Multiple || len(capabilities.Options) != 7 {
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
