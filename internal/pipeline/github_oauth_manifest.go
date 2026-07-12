package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strings"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const githubNodeWorkerVersion = "0.4.0"

var (
	liveOAuthClientIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$`)
	liveOAuthCallbackPattern = regexp.MustCompile(`^/[A-Za-z0-9._~!$&'()*+,;=:@%-]+(?:/[A-Za-z0-9._~!$&'()*+,;=:@%-]+)*$`)
)

type liveOAuthSelectedGroup struct {
	ID         string
	KeyName    string
	KeyOptions map[string]any
}

type liveOAuthSiteProjection struct {
	SiteID            string
	Version           string
	APIBaseURL        string
	Checkpoint        string
	Manifest          map[string]any
	SelectedGroups    []liveOAuthSelectedGroup
	ConnectorVersions map[string]string
}

type liveOAuthResolvedSnapshot struct {
	TargetID string         `json:"targetId"`
	Config   map[string]any `json:"config"`
}

func (runner *Runner) loadLiveOAuthSiteProjection(
	ctx context.Context,
	job jobs.Job,
) (liveOAuthSiteProjection, error) {
	if runner == nil || runner.database == nil || ctx == nil || job.ProfileRevisionID == "" {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	var snapshot liveOAuthResolvedSnapshot
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &snapshot); err != nil ||
		snapshot.Config == nil || !githubConfigIDPattern.MatchString(snapshot.TargetID) {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	sites, ok := snapshot.Config["sites"].(map[string]any)
	if !ok || !selectedLiveOAuthSite(sites["selected"], snapshot.TargetID) {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	instanceKey := keyconfig.ProfileInstanceKey(snapshot.TargetID)
	configured, ok := sites[instanceKey].(map[string]any)
	if !ok || configured == nil {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}

	manifest, installedVersion, err := runner.installedLiveOAuthManifest(ctx, snapshot.TargetID)
	if err != nil {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	manifestVersion, _ := manifest["version"].(string)
	manifestID, _ := manifest["siteId"].(string)
	if installedVersion == "" || installedVersion != manifestVersion || manifestID != snapshot.TargetID {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	contribution, err := keyconfig.ContributionFromSite("sites."+instanceKey, manifest)
	if err != nil || keyconfig.ValidateContributionValues(
		[]keyconfig.Contribution{contribution}, snapshot.Config,
	) != nil {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	projection, siteOrigin, apiBaseURL, err := closedLiveOAuthManifestProjection(manifest)
	if err != nil {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	template, err := liveOAuthKeyTemplate(snapshot.Config)
	if err != nil {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	selectedGroups, err := projectLiveOAuthGroups(
		configured, template, job.ProfileRevisionID, snapshot.TargetID,
	)
	if err != nil {
		return liveOAuthSiteProjection{}, invalidLiveOAuthConfig()
	}
	projection["origins"] = map[string]any{"site": siteOrigin, "api": apiBaseURL}
	checkpoint := "sites." + instanceKey + ".selected_groups"
	return liveOAuthSiteProjection{
		SiteID: snapshot.TargetID, Version: installedVersion, APIBaseURL: apiBaseURL,
		Checkpoint: checkpoint, Manifest: projection, SelectedGroups: selectedGroups,
		ConnectorVersions: map[string]string{
			"github-node":               githubNodeWorkerVersion,
			"site-" + snapshot.TargetID: installedVersion,
		},
	}, nil
}

func (runner *Runner) installedLiveOAuthManifest(
	ctx context.Context,
	siteID string,
) (map[string]any, string, error) {
	var version, encoded string
	if err := runner.database.QueryRowContext(ctx, `
		SELECT current_version, manifest_json FROM sites WHERE id = ?`, siteID,
	).Scan(&version, &encoded); err != nil {
		if err == sql.ErrNoRows {
			return nil, "", err
		}
		return nil, "", fmt.Errorf("load installed site manifest: %w", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(encoded), &manifest); err != nil || manifest == nil {
		return nil, "", fmt.Errorf("decode installed site manifest")
	}
	if err := contracts.ValidateV1("site-manifest", manifest); err != nil {
		return nil, "", err
	}
	return manifest, version, nil
}

func closedLiveOAuthManifestProjection(
	manifest map[string]any,
) (map[string]any, string, string, error) {
	if manifest["panelFamily"] != "new-api" || !containsManifestString(
		manifest["authMethods"], "github-oauth",
	) {
		return nil, "", "", fmt.Errorf("site family or auth method is unsupported")
	}
	origins, ok := manifest["origins"].(map[string]any)
	if !ok {
		return nil, "", "", fmt.Errorf("site origins are invalid")
	}
	siteOrigin, err := canonicalHTTPSOrigin(origins["site"])
	if err != nil {
		return nil, "", "", err
	}
	apiBaseURL, err := canonicalHTTPSBaseURL(origins["api"])
	if err != nil {
		return nil, "", "", err
	}
	oauth, ok := manifest["oauthConsumption"].(map[string]any)
	if !ok || oauth["adapter"] != "new-api-github-v1" {
		return nil, "", "", fmt.Errorf("OAuth adapter is unsupported")
	}
	clientID, _ := oauth["clientId"].(string)
	callbackPrefix, _ := oauth["callbackPathPrefix"].(string)
	if !liveOAuthClientIDPattern.MatchString(clientID) ||
		!validLiveOAuthCallbackPrefix(callbackPrefix) {
		return nil, "", "", fmt.Errorf("OAuth public declaration is invalid")
	}
	endpoints, ok := manifest["endpoints"].(map[string]any)
	if !ok {
		return nil, "", "", fmt.Errorf("OAuth endpoints are invalid")
	}
	expected := []struct {
		field  string
		method string
	}{
		{field: "signInEndpoint", method: "GET"},
		{field: "stateEndpoint", method: "GET"},
		{field: "callbackEndpoint", method: "GET"},
		{field: "currentUserEndpoint", method: "GET"},
		{field: "groupsEndpoint", method: "GET"},
		{field: "listKeysEndpoint", method: "GET"},
		{field: "createKeyEndpoint", method: "POST"},
		{field: "revealKeyEndpoint", method: "POST"},
	}
	projectedEndpoints := make(map[string]any, len(expected))
	seenReferences := make(map[string]struct{}, len(expected))
	for _, declaration := range expected {
		reference, ok := oauth[declaration.field].(string)
		if !ok || !githubConfigIDPattern.MatchString(reference) {
			return nil, "", "", fmt.Errorf("OAuth endpoint reference is invalid")
		}
		if _, duplicate := seenReferences[reference]; duplicate {
			return nil, "", "", fmt.Errorf("OAuth endpoint reference is duplicated")
		}
		seenReferences[reference] = struct{}{}
		endpoint, ok := endpoints[reference].(map[string]any)
		if !ok || endpoint["method"] != declaration.method {
			return nil, "", "", fmt.Errorf("OAuth endpoint method is invalid")
		}
		path, ok := endpoint["path"].(string)
		if !ok || !validLiveOAuthEndpointPath(path) {
			return nil, "", "", fmt.Errorf("OAuth endpoint path is invalid")
		}
		if declaration.field == "revealKeyEndpoint" {
			if strings.Count(path, "{id}") != 1 ||
				strings.Contains(strings.ReplaceAll(path, "{id}", ""), "{") ||
				strings.Contains(strings.ReplaceAll(path, "{id}", ""), "}") {
				return nil, "", "", fmt.Errorf("OAuth reveal endpoint is invalid")
			}
		} else if strings.ContainsAny(path, "{}") {
			return nil, "", "", fmt.Errorf("OAuth endpoint template is invalid")
		}
		projectedEndpoints[reference] = map[string]any{
			"method": declaration.method,
			"path":   path,
		}
	}
	projectedOAuth := make(map[string]any, len(expected)+3)
	for _, field := range []string{
		"adapter", "clientId", "signInEndpoint", "stateEndpoint", "callbackEndpoint",
		"callbackPathPrefix", "currentUserEndpoint", "groupsEndpoint", "listKeysEndpoint",
		"createKeyEndpoint", "revealKeyEndpoint",
	} {
		projectedOAuth[field] = oauth[field]
	}
	return map[string]any{
		"siteId":           manifest["siteId"],
		"version":          manifest["version"],
		"origins":          map[string]any{"site": siteOrigin, "api": apiBaseURL},
		"endpoints":        projectedEndpoints,
		"oauthConsumption": projectedOAuth,
	}, siteOrigin, apiBaseURL, nil
}

func projectLiveOAuthGroups(
	configured map[string]any,
	template string,
	profileRevisionID string,
	siteID string,
) ([]liveOAuthSelectedGroup, error) {
	rawGroups, ok := configured["selected_groups"].([]any)
	if !ok || len(rawGroups) == 0 || len(rawGroups) > 32 {
		return nil, fmt.Errorf("selected OAuth groups are invalid")
	}
	keyOptions, err := liveOAuthKeyOptions(configured)
	if err != nil {
		return nil, err
	}
	groups := make([]liveOAuthSelectedGroup, 0, len(rawGroups))
	seenIDs := make(map[string]struct{}, len(rawGroups))
	seenNames := make(map[string]struct{}, len(rawGroups))
	for _, raw := range rawGroups {
		groupID, ok := raw.(string)
		if !ok || !githubConfigIDPattern.MatchString(groupID) {
			return nil, fmt.Errorf("selected OAuth group ID is invalid")
		}
		if _, duplicate := seenIDs[groupID]; duplicate {
			return nil, fmt.Errorf("selected OAuth group ID is duplicated")
		}
		seenIDs[groupID] = struct{}{}
		keyName, err := renderLiveOAuthKeyName(template, profileRevisionID, siteID, groupID)
		if err != nil {
			return nil, err
		}
		if _, duplicate := seenNames[keyName]; duplicate {
			return nil, fmt.Errorf("OAuth key naming template is not unique per group")
		}
		seenNames[keyName] = struct{}{}
		groups = append(groups, liveOAuthSelectedGroup{
			ID: groupID, KeyName: keyName, KeyOptions: cloneLiveOAuthObject(keyOptions),
		})
	}
	return groups, nil
}

func liveOAuthKeyOptions(configured map[string]any) (map[string]any, error) {
	result := make(map[string]any)
	if value, exists := configured["unlimited"]; exists {
		unlimited, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("OAuth unlimited option is invalid")
		}
		result["unlimited"] = unlimited
	}
	if value, exists := configured["quota"]; exists {
		quota, ok := value.(float64)
		if !ok || math.IsNaN(quota) || math.IsInf(quota, 0) || quota < 0 {
			return nil, fmt.Errorf("OAuth quota option is invalid")
		}
		result["quota"] = quota
	}
	if value, exists := configured["expires_at"]; exists {
		expiresAt, ok := value.(string)
		parsed, err := time.Parse(time.RFC3339, expiresAt)
		if !ok || err != nil || parsed.Unix() < 0 {
			return nil, fmt.Errorf("OAuth expiry option is invalid")
		}
		result["expiresAt"] = parsed.Unix()
	}
	if value, exists := configured["models"]; exists {
		rawModels, ok := value.([]any)
		if !ok || len(rawModels) == 0 || len(rawModels) > 256 {
			return nil, fmt.Errorf("OAuth model options are invalid")
		}
		models := make([]any, 0, len(rawModels))
		seen := make(map[string]struct{}, len(rawModels))
		for _, raw := range rawModels {
			model, ok := raw.(string)
			if !ok || model == "" || len(model) > 256 || strings.Contains(model, ",") ||
				hasLiveOAuthControl(model) {
				return nil, fmt.Errorf("OAuth model option is invalid")
			}
			if _, duplicate := seen[model]; duplicate {
				return nil, fmt.Errorf("OAuth model option is duplicated")
			}
			seen[model] = struct{}{}
			models = append(models, model)
		}
		result["models"] = models
	}
	return result, nil
}

func liveOAuthKeyTemplate(config map[string]any) (string, error) {
	naming, ok := config["naming"].(map[string]any)
	if !ok {
		return "", fmt.Errorf("OAuth key naming configuration is missing")
	}
	template, ok := naming["key_template"].(string)
	if !ok || template == "" || len(template) > 128 || template != strings.TrimSpace(template) ||
		hasLiveOAuthControl(template) {
		return "", fmt.Errorf("OAuth key naming template is invalid")
	}
	return template, nil
}

func renderLiveOAuthKeyName(template, profileRevisionID, siteID, groupID string) (string, error) {
	value := template
	for placeholder, replacement := range map[string]string{
		"{profile}": profileRevisionID,
		"{site}":    siteID,
		"{group}":   groupID,
	} {
		value = strings.ReplaceAll(value, placeholder, replacement)
	}
	if strings.ContainsAny(value, "{}") || hasLiveOAuthControl(value) || value == "" || len(value) > 128 ||
		value != strings.TrimSpace(value) {
		return "", fmt.Errorf("OAuth key naming template produced an invalid name")
	}
	return value, nil
}

func selectedLiveOAuthSite(raw any, target string) bool {
	values, ok := raw.([]any)
	if !ok || len(values) == 0 {
		return false
	}
	seen := make(map[string]struct{}, len(values))
	found := false
	for _, rawValue := range values {
		value, ok := rawValue.(string)
		if !ok || !githubConfigIDPattern.MatchString(value) {
			return false
		}
		if _, duplicate := seen[value]; duplicate {
			return false
		}
		seen[value] = struct{}{}
		found = found || value == target
	}
	return found
}

func containsManifestString(raw any, wanted string) bool {
	values, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, rawValue := range values {
		if value, ok := rawValue.(string); ok && value == wanted {
			return true
		}
	}
	return false
}

func canonicalHTTPSOrigin(raw any) (string, error) {
	value, ok := raw.(string)
	parsed, err := url.Parse(value)
	if !ok || err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
		return "", fmt.Errorf("site origin is invalid")
	}
	return "https://" + parsed.Host, nil
}

func canonicalHTTPSBaseURL(raw any) (string, error) {
	value, ok := raw.(string)
	parsed, err := url.Parse(value)
	if !ok || err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("site API base URL is invalid")
	}
	return strings.TrimSuffix(parsed.String(), "/"), nil
}

func validLiveOAuthCallbackPrefix(value string) bool {
	return len(value) <= 256 && liveOAuthCallbackPattern.MatchString(value)
}

func validLiveOAuthEndpointPath(value string) bool {
	if value == "" || len(value) > 1024 || !strings.HasPrefix(value, "/") ||
		strings.HasPrefix(value, "//") || strings.Contains(value, "#") || hasLiveOAuthControl(value) {
		return false
	}
	parsed, err := url.Parse(strings.ReplaceAll(value, "{id}", "fixture-id"))
	return err == nil && parsed.IsAbs() == false && parsed.Host == ""
}

func hasLiveOAuthControl(value string) bool {
	for _, character := range value {
		if character <= 0x1f || character == 0x7f {
			return true
		}
	}
	return false
}

func cloneLiveOAuthObject(input map[string]any) map[string]any {
	result := make(map[string]any, len(input))
	for key, value := range input {
		switch typed := value.(type) {
		case []any:
			result[key] = append([]any(nil), typed...)
		default:
			result[key] = typed
		}
	}
	return result
}

func invalidLiveOAuthConfig() error {
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  "live site OAuth configuration is invalid",
	}
}
