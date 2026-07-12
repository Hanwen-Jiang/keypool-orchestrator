package cli

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
)

type installedProfileConnector struct {
	id       string
	kind     string
	manifest map[string]any
}

type installedProfileSite struct {
	id       string
	manifest map[string]any
}

type databaseProfilePlanner struct {
	now            func() time.Time
	connectors     map[string]installedProfileConnector
	sites          map[string]installedProfileSite
	byKind         map[string][]keyconfig.Option
	validation     []keyconfig.Contribution
	optionResolver wizard.OptionResolver
}

func newDatabaseProfilePlanner(
	ctx context.Context,
	databaseHandle *sql.DB,
	now func() time.Time,
) (*databaseProfilePlanner, error) {
	if databaseHandle == nil {
		return nil, fmt.Errorf("guided profile database is required")
	}
	if now == nil {
		now = time.Now
	}
	planner := &databaseProfilePlanner{
		now: now, connectors: make(map[string]installedProfileConnector),
		sites: make(map[string]installedProfileSite), byKind: make(map[string][]keyconfig.Option),
	}
	connectorRows, err := databaseHandle.QueryContext(ctx, `
		SELECT id, kind, manifest_json
		FROM connectors
		ORDER BY kind, id`)
	if err != nil {
		return nil, fmt.Errorf("list installed connectors for profile wizard: %w", err)
	}
	for connectorRows.Next() {
		var id, kind, encoded string
		if err := connectorRows.Scan(&id, &kind, &encoded); err != nil {
			_ = connectorRows.Close()
			return nil, fmt.Errorf("scan installed connector for profile wizard: %w", err)
		}
		manifest, err := decodeJSONObject(encoded)
		if err != nil {
			_ = connectorRows.Close()
			return nil, fmt.Errorf("decode installed connector %q: %w", id, err)
		}
		planner.connectors[id] = installedProfileConnector{id: id, kind: kind, manifest: manifest}
		planner.byKind[kind] = append(planner.byKind[kind], keyconfig.Option{ID: id, Name: id})
	}
	if err := connectorRows.Err(); err != nil {
		_ = connectorRows.Close()
		return nil, fmt.Errorf("iterate installed connectors for profile wizard: %w", err)
	}
	if err := connectorRows.Close(); err != nil {
		return nil, fmt.Errorf("close installed connector rows: %w", err)
	}

	siteRows, err := databaseHandle.QueryContext(ctx, `
		SELECT id, manifest_json
		FROM sites
		ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list installed sites for profile wizard: %w", err)
	}
	for siteRows.Next() {
		var id, encoded string
		if err := siteRows.Scan(&id, &encoded); err != nil {
			_ = siteRows.Close()
			return nil, fmt.Errorf("scan installed site for profile wizard: %w", err)
		}
		manifest, err := decodeJSONObject(encoded)
		if err != nil {
			_ = siteRows.Close()
			return nil, fmt.Errorf("decode installed site %q: %w", id, err)
		}
		planner.sites[id] = installedProfileSite{id: id, manifest: manifest}
	}
	if err := siteRows.Err(); err != nil {
		_ = siteRows.Close()
		return nil, fmt.Errorf("iterate installed sites for profile wizard: %w", err)
	}
	if err := siteRows.Close(); err != nil {
		return nil, fmt.Errorf("close installed site rows: %w", err)
	}
	return planner, nil
}

func (planner *databaseProfilePlanner) Selection(context.Context) (wizard.Plan, error) {
	fetchedAt := planner.now().UTC()
	snapshots := make(map[string]keyconfig.OptionSnapshot)
	requiredKinds := []string{"mail-address", "mail-message"}
	for _, kind := range requiredKinds {
		if len(planner.byKind[kind]) == 0 {
			return wizard.Plan{}, fmt.Errorf("install at least one %s connector before creating a profile", kind)
		}
		source := "registry.connectors." + kind
		snapshots[source] = profileOptionSnapshot(source, planner.byKind[kind], fetchedAt)
	}
	if len(planner.sites) == 0 || len(planner.byKind["sink"]) == 0 {
		return wizard.Plan{}, fmt.Errorf("install at least one site and sink before creating a profile")
	}
	siteOptions := make([]keyconfig.Option, 0, len(planner.sites))
	for id := range planner.sites {
		siteOptions = append(siteOptions, keyconfig.Option{ID: id, Name: id})
	}
	snapshots["registry.sites"] = profileOptionSnapshot("registry.sites", siteOptions, fetchedAt)
	snapshots["registry.sinks"] = profileOptionSnapshot(
		"registry.sinks", planner.byKind["sink"], fetchedAt,
	)

	questions := []keyconfig.Question{
		{
			ID: "protocol", SourceID: "profile-core", Type: "string",
			Label: "Acquisition protocol", Help: "Select the acquisition protocol.", Required: true,
			Options: []keyconfig.Option{{ID: "gh-session", Name: "gh-session"}, {ID: "mail-register", Name: "mail-register"}},
		},
		selectionQuestion("connectors.mail-address", "Mail address connector", "registry.connectors.mail-address", false),
		selectionQuestion("connectors.mail-message", "Mail message connector", "registry.connectors.mail-message", false),
	}
	for _, kind := range []string{"proxy", "solver", "llm"} {
		if len(planner.byKind[kind]) == 0 {
			continue
		}
		source := "registry.connectors." + kind
		snapshots[source] = profileOptionSnapshot(source, planner.byKind[kind], fetchedAt)
		questions = append(questions, selectionQuestion(
			"connectors."+kind, strings.ToUpper(kind[:1])+kind[1:]+" connector", source, true,
		))
	}
	questions = append(questions,
		keyconfig.Question{
			ID: "sites.selected", SourceID: "profile-core", Type: "array", Label: "Sites",
			Help: "Select one or more installed sites.", Required: true, Multiple: true,
			OptionSource: "registry.sites",
		},
		keyconfig.Question{
			ID: "sinks.selected", SourceID: "profile-core", Type: "array", Label: "Sinks",
			Help: "Select one or more installed sinks.", Required: true, Multiple: true,
			OptionSource: "registry.sinks",
		},
		keyconfig.Question{
			ID: "triggers.mode", SourceID: "profile-core", Type: "string", Label: "Trigger mode",
			Help: "Select the trigger policy.", Required: true,
			Options: []keyconfig.Option{
				{ID: "immediate", Name: "immediate"}, {ID: "random-window", Name: "random-window"},
				{ID: "api", Name: "api"}, {ID: "pool-demand", Name: "pool-demand"},
			},
		},
	)
	return wizard.Plan{Questions: questions, Snapshots: snapshots}, nil
}

func (planner *databaseProfilePlanner) Expand(
	_ context.Context,
	values map[string]any,
) (wizard.Plan, error) {
	protocol, err := selectedString(values, "protocol")
	if err != nil || (protocol != "gh-session" && protocol != "mail-register") {
		return wizard.Plan{}, fmt.Errorf("select a supported acquisition protocol")
	}
	triggerMode, err := selectedString(values, "triggers.mode")
	if err != nil {
		return wizard.Plan{}, err
	}
	contributions := make([]keyconfig.Contribution, 0)
	validation := make([]keyconfig.Contribution, 0)
	coreManifest, err := catalogdata.Connector("profile-core")
	if err != nil {
		return wizard.Plan{}, err
	}
	core, err := keyconfig.ContributionFromConnector("", coreManifest)
	if err != nil {
		return wizard.Plan{}, fmt.Errorf("load profile core contribution: %w", err)
	}
	contributions = append(contributions, core)
	coreValidation, err := selectedCoreContributions(coreManifest, protocol, triggerMode)
	if err != nil {
		return wizard.Plan{}, err
	}
	validation = append(validation, coreValidation...)
	for _, selected := range []struct {
		kind   string
		prefix string
	}{
		{kind: "mail-address", prefix: "mail.address"},
		{kind: "mail-message", prefix: "mail.message"},
		{kind: "proxy", prefix: "proxy"},
		{kind: "solver", prefix: "solver"},
		{kind: "llm", prefix: "llm"},
	} {
		id, exists := keyconfig.Lookup(values, "connectors."+selected.kind)
		if !exists {
			if selected.kind == "mail-address" || selected.kind == "mail-message" {
				return wizard.Plan{}, fmt.Errorf("select a %s connector", selected.kind)
			}
			continue
		}
		identifier, ok := id.(string)
		if !ok {
			return wizard.Plan{}, fmt.Errorf("selected %s connector ID is invalid", selected.kind)
		}
		connector, ok := planner.connectors[identifier]
		if !ok || connector.kind != selected.kind {
			return wizard.Plan{}, fmt.Errorf("selected %s connector %q is not installed", selected.kind, identifier)
		}
		contribution, err := keyconfig.ContributionFromConnector(selected.prefix, connector.manifest)
		if err != nil {
			return wizard.Plan{}, fmt.Errorf("load connector %q contribution: %w", identifier, err)
		}
		contributions = append(contributions, contribution)
		validation = append(validation, contribution)
	}

	selectedSites, err := selectedStrings(values, "sites.selected")
	if err != nil || len(selectedSites) == 0 {
		return wizard.Plan{}, fmt.Errorf("select at least one installed site")
	}
	for _, id := range selectedSites {
		site, ok := planner.sites[id]
		if !ok {
			return wizard.Plan{}, fmt.Errorf("selected site %q is not installed", id)
		}
		contribution, err := keyconfig.ContributionFromSite("sites."+profileInstanceKey(id), site.manifest)
		if err != nil {
			return wizard.Plan{}, fmt.Errorf("load site %q contribution: %w", id, err)
		}
		contributions = append(contributions, contribution)
		validation = append(validation, contribution)
	}
	selectedSinks, err := selectedStrings(values, "sinks.selected")
	if err != nil || len(selectedSinks) == 0 {
		return wizard.Plan{}, fmt.Errorf("select at least one installed sink")
	}
	for _, id := range selectedSinks {
		connector, ok := planner.connectors[id]
		if !ok || connector.kind != "sink" {
			return wizard.Plan{}, fmt.Errorf("selected sink %q is not installed", id)
		}
		contribution, err := keyconfig.ContributionFromConnector(
			"sinks."+profileInstanceKey(id), connector.manifest,
		)
		if err != nil {
			return wizard.Plan{}, fmt.Errorf("load sink %q contribution: %w", id, err)
		}
		contributions = append(contributions, contribution)
		validation = append(validation, contribution)
	}
	questions, err := keyconfig.GenerateQuestions(contributions)
	if err != nil {
		return wizard.Plan{}, err
	}
	filtered := questions[:0]
	for _, question := range questions {
		if question.SourceID != "profile-core" || includeCoreProfileQuestion(question.ID, protocol, triggerMode) {
			filtered = append(filtered, question)
		}
	}
	planner.validation = validation
	return wizard.Plan{Questions: filtered, OptionResolver: planner.optionResolver}, nil
}

func (planner *databaseProfilePlanner) Validate(_ context.Context, values map[string]any) error {
	if err := profiles.ValidatePersistentConfig(values); err != nil {
		return err
	}
	if err := validateMailAddressRetrievalBindings(values); err != nil {
		return err
	}
	return keyconfig.ValidateContributionValues(planner.validation, values)
}

func validateMailAddressRetrievalBindings(values map[string]any) error {
	addressConnectorValue, hasAddressConnector := keyconfig.Lookup(values, "connectors.mail-address")
	addressConnector, addressConnectorOK := addressConnectorValue.(string)
	if !hasAddressConnector || !addressConnectorOK {
		return nil
	}
	switch addressConnector {
	case "mail-address-static-pool", "mail-address-catch-all-domain", "mail-address-allocation-api":
	default:
		return nil
	}
	allowedValue, hasAllowed := keyconfig.Lookup(values, "mail.address.allowed_domains")
	providersValue, hasProviders := keyconfig.Lookup(values, "mail.address.retrieval_providers")
	if !hasAllowed || !hasProviders {
		return fmt.Errorf("mail address domain retrieval bindings are incomplete")
	}
	selectedValue, hasSelected := keyconfig.Lookup(values, "connectors.mail-message")
	selected, selectedOK := selectedValue.(string)
	if !hasSelected || !selectedOK || selected == "" {
		return fmt.Errorf("mail address retrieval bindings require a selected mail-message connector")
	}
	allowedRaw, allowedOK := allowedValue.([]any)
	providers, providersOK := providersValue.(map[string]any)
	if !allowedOK || len(allowedRaw) == 0 || !providersOK || len(providers) == 0 {
		return fmt.Errorf("mail address domain retrieval bindings are invalid")
	}
	allowed := make(map[string]struct{}, len(allowedRaw))
	for _, raw := range allowedRaw {
		domain, ok := raw.(string)
		if !ok || domain == "" {
			return fmt.Errorf("mail address allowed domains are invalid")
		}
		if _, duplicate := allowed[domain]; duplicate {
			return fmt.Errorf("mail address allowed domains are duplicated")
		}
		allowed[domain] = struct{}{}
		provider, exists := providers[domain]
		providerID, providerOK := provider.(string)
		if !exists || !providerOK || providerID != selected {
			return fmt.Errorf("mail address domain has no matching retrieval provider")
		}
	}
	if len(providers) != len(allowed) {
		return fmt.Errorf("mail address retrieval providers contain an unknown domain")
	}
	for domain := range providers {
		if _, exists := allowed[domain]; !exists {
			return fmt.Errorf("mail address retrieval providers contain an unknown domain")
		}
	}
	if sourceValue, exists := keyconfig.Lookup(values, "mail.address.source"); exists &&
		sourceValue == "catch-all-domain" {
		domainValue, domainExists := keyconfig.Lookup(values, "mail.address.domain")
		domain, domainOK := domainValue.(string)
		if !domainExists || !domainOK {
			return fmt.Errorf("catch-all mail address domain is invalid")
		}
		if _, covered := allowed[domain]; !covered {
			return fmt.Errorf("catch-all mail address domain has no retrieval binding")
		}
	}
	return nil
}

func selectionQuestion(id, label, source string, optional bool) keyconfig.Question {
	return keyconfig.Question{
		ID: id, SourceID: "profile-core", Type: "string", Label: label,
		Help:     "Select an installed " + strings.ToLower(label) + ".",
		Required: !optional, UnsetAllowed: optional, OptionSource: source,
	}
}

func includeCoreProfileQuestion(id, protocol, triggerMode string) bool {
	if strings.HasPrefix(id, "naming.") {
		return true
	}
	if protocol == "gh-session" && strings.HasPrefix(id, "github_stock.") {
		return true
	}
	if protocol == "gh-session" && strings.HasPrefix(id, "githubSession.") {
		return true
	}
	switch triggerMode {
	case "immediate":
		return false
	case "random-window":
		return strings.HasPrefix(id, "triggers.random_window.")
	case "api":
		return strings.HasPrefix(id, "triggers.api.")
	case "pool-demand":
		return strings.HasPrefix(id, "triggers.pool_demand.")
	default:
		return false
	}
}

func selectedCoreContributions(
	manifest map[string]any,
	protocol string,
	triggerMode string,
) ([]keyconfig.Contribution, error) {
	schema, ok := manifest["configSchema"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("profile core config schema is invalid")
	}
	properties, ok := schema["properties"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("profile core properties are invalid")
	}
	result := make([]keyconfig.Contribution, 0, 3)
	appendProperty := func(prefix, property string) error {
		configured, ok := properties[property].(map[string]any)
		if !ok {
			return fmt.Errorf("profile core property %q is invalid", property)
		}
		result = append(result, keyconfig.Contribution{
			Prefix: prefix, SourceID: "profile-core-" + property, Schema: configured,
		})
		return nil
	}
	if err := appendProperty("naming", "naming"); err != nil {
		return nil, err
	}
	if triggerMode != "immediate" {
		triggers, ok := properties["triggers"].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("profile core triggers property is invalid")
		}
		triggerProperties, ok := triggers["properties"].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("profile core trigger properties are invalid")
		}
		property := strings.ReplaceAll(triggerMode, "-", "_")
		configured, ok := triggerProperties[property].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("profile core trigger mode %q is invalid", triggerMode)
		}
		result = append(result, keyconfig.Contribution{
			Prefix:   "triggers." + property,
			SourceID: "profile-core-trigger-" + property,
			Schema:   configured,
		})
	}
	if protocol == "gh-session" {
		if err := appendProperty("githubSession", "githubSession"); err != nil {
			return nil, err
		}
		if err := appendProperty("github_stock", "github_stock"); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func selectedString(values map[string]any, path string) (string, error) {
	value, exists := keyconfig.Lookup(values, path)
	text, ok := value.(string)
	if !exists || !ok || text == "" {
		return "", fmt.Errorf("wizard selection %q is required", path)
	}
	return text, nil
}

func selectedStrings(values map[string]any, path string) ([]string, error) {
	value, exists := keyconfig.Lookup(values, path)
	if !exists {
		return nil, fmt.Errorf("wizard selection %q is required", path)
	}
	var result []string
	switch typed := value.(type) {
	case []any:
		for _, item := range typed {
			text, ok := item.(string)
			if !ok || text == "" {
				return nil, fmt.Errorf("wizard selection %q must contain IDs", path)
			}
			result = append(result, text)
		}
	case []string:
		result = append(result, typed...)
	default:
		return nil, fmt.Errorf("wizard selection %q must be an array", path)
	}
	seen := make(map[string]struct{}, len(result))
	for _, item := range result {
		if _, duplicate := seen[item]; duplicate {
			return nil, fmt.Errorf("wizard selection %q contains duplicate ID %q", path, item)
		}
		seen[item] = struct{}{}
	}
	return result, nil
}

func profileInstanceKey(id string) string {
	return keyconfig.ProfileInstanceKey(id)
}

func profileOptionSnapshot(
	source string,
	options []keyconfig.Option,
	fetchedAt time.Time,
) keyconfig.OptionSnapshot {
	options = append([]keyconfig.Option(nil), options...)
	sort.Slice(options, func(left, right int) bool { return options[left].ID < options[right].ID })
	encoded, _ := json.Marshal(struct {
		Source  string             `json:"source"`
		Options []keyconfig.Option `json:"options"`
	}{Source: source, Options: options})
	digest := sha256.Sum256(encoded)
	return keyconfig.OptionSnapshot{
		Source: source, RevisionSHA256: hex.EncodeToString(digest[:]),
		FetchedAt: fetchedAt, Options: options,
	}
}
