package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func (runner *Runner) compileProfileDeliveries(
	ctx context.Context,
	job jobs.Job,
	credential sinks.CredentialRecord,
	siteID string,
	groupID string,
) ([]sinks.DeliveryInput, error) {
	if runner == nil || runner.database == nil || ctx == nil ||
		credential.ID == "" || !githubConfigIDPattern.MatchString(siteID) ||
		!githubConfigIDPattern.MatchString(groupID) {
		return nil, invalidDeliveryProjection()
	}
	var snapshot liveOAuthResolvedSnapshot
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &snapshot); err != nil || snapshot.Config == nil {
		return nil, invalidDeliveryProjection()
	}
	sinkRoot, ok := snapshot.Config["sinks"].(map[string]any)
	if !ok {
		return nil, invalidDeliveryProjection()
	}
	selected, err := selectedDeliverySinks(sinkRoot["selected"])
	if err != nil {
		return nil, invalidDeliveryProjection()
	}
	deliveries := make([]sinks.DeliveryInput, 0, len(selected))
	for _, sinkID := range selected {
		instanceKey := keyconfig.ProfileInstanceKey(sinkID)
		configured, _ := sinkRoot[instanceKey].(map[string]any)
		manifest, driver, err := runner.installedSinkDriver(ctx, sinkID)
		if err != nil {
			return nil, fmt.Errorf("load selected sink %q: %w", sinkID, err)
		}
		contribution, err := keyconfig.ContributionFromConnector("sinks."+instanceKey, manifest)
		if err != nil || keyconfig.ValidateContributionValues(
			[]keyconfig.Contribution{contribution}, snapshot.Config,
		) != nil {
			return nil, fmt.Errorf("validate selected sink %q: %w", sinkID, invalidDeliveryProjection())
		}
		mapping, err := compileSinkMapping(driver, configured, credential.ID, siteID, groupID)
		if err != nil {
			return nil, fmt.Errorf("compile selected sink %q: %w", sinkID, err)
		}
		key, err := workflow.DeliveryIdempotencyKey(workflow.DeliveryIdentity{
			CredentialID: credential.ID,
			SinkID:       sinkID,
			Mapping:      mapping,
		})
		if err != nil {
			return nil, fmt.Errorf("identify selected sink %q: %w", sinkID, invalidDeliveryProjection())
		}
		deliveries = append(deliveries, sinks.DeliveryInput{
			ID: "delivery-" + key[:32], SinkID: sinkID,
			Mapping: mapping, IdempotencyKey: key,
		})
	}
	return deliveries, nil
}

func (runner *Runner) installedSinkDriver(
	ctx context.Context,
	sinkID string,
) (map[string]any, string, error) {
	var kind, version, encoded string
	if err := runner.database.QueryRowContext(ctx, `
		SELECT kind, current_version, manifest_json FROM connectors WHERE id = ?`, sinkID,
	).Scan(&kind, &version, &encoded); err != nil {
		return nil, "", invalidDeliveryProjection()
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(encoded), &manifest); err != nil || manifest == nil ||
		contracts.ValidateV1("connector-manifest", manifest) != nil {
		return nil, "", invalidDeliveryProjection()
	}
	implementation, ok := manifest["implementation"].(map[string]any)
	manifestVersion, _ := manifest["version"].(string)
	manifestID, _ := manifest["connectorId"].(string)
	driver, _ := implementation["driver"].(string)
	if !ok || kind != "sink" || manifest["kind"] != "sink" ||
		manifestID != sinkID || manifestVersion != version || driver == "" {
		return nil, "", invalidDeliveryProjection()
	}
	switch driver {
	case "local", "sub2api", "any2api", "custom-http":
		return manifest, driver, nil
	default:
		return nil, "", &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "selected sink driver is unsupported",
		}
	}
}

func compileSinkMapping(
	driver string,
	configured map[string]any,
	credentialID string,
	siteID string,
	groupID string,
) (map[string]any, error) {
	switch driver {
	case "local":
		return map[string]any{}, nil
	case "sub2api":
		return compileSub2APIDelivery(configured, credentialID, siteID, groupID)
	case "any2api":
		return compileAny2APIDelivery(configured, credentialID, siteID, groupID)
	case "custom-http":
		mapping, ok := configured["mapping"].(map[string]any)
		if !ok || mapping == nil {
			return nil, invalidDeliveryProjection()
		}
		return cloneDeliveryMapping(mapping), nil
	default:
		return nil, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "selected sink driver is unsupported",
		}
	}
}

func compileSub2APIDelivery(
	configured map[string]any,
	credentialID string,
	siteID string,
	groupID string,
) (map[string]any, error) {
	uploadMode, ok := configured["upload_mode"].(string)
	if !ok {
		return nil, invalidDeliveryProjection()
	}
	nameTemplate, ok := configured["name_template"].(string)
	if !ok {
		return nil, invalidDeliveryProjection()
	}
	name, err := renderDeliveryName(nameTemplate, credentialID, siteID, groupID)
	if err != nil {
		return nil, invalidDeliveryProjection()
	}
	destination, ok := configured["destination_group"].(string)
	if !ok || destination == "" || destination != strings.TrimSpace(destination) {
		return nil, invalidDeliveryProjection()
	}
	options := sinks.Sub2APIMappingOptions{
		UploadMode: uploadMode, Name: name,
		DestinationGroups: []sinks.SinkOption{{ID: destination, Name: destination}},
	}
	if value, exists := configured["concurrency"]; exists {
		converted, ok := deliveryInt(value)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.Concurrency = &converted
	}
	if value, exists := configured["priority"]; exists {
		converted, ok := deliveryInt(value)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.Priority = &converted
	}
	if value, exists := configured["rate"]; exists {
		converted, ok := deliveryFloat(value)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.Rate = &converted
	}
	if value, exists := configured["load_factor"]; exists {
		converted, ok := deliveryFloat(value)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.LoadFactor = &converted
	}
	if value, exists := configured["proxy_policy"]; exists {
		options.ProxyPolicy, ok = value.(string)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
	}
	if value, exists := configured["schedulable"]; exists {
		converted, ok := value.(bool)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.Schedulable = &converted
	}
	if value, exists := configured["model_mapping"]; exists {
		raw, ok := value.(map[string]any)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.ModelMapping = make(map[string]string, len(raw))
		for source, rawTarget := range raw {
			target, ok := rawTarget.(string)
			if !ok {
				return nil, invalidDeliveryProjection()
			}
			options.ModelMapping[source] = target
		}
	}
	mapping, err := sinks.BuildSub2APIMapping(options)
	if err != nil {
		return nil, invalidDeliveryProjection()
	}
	return mapping, nil
}

func compileAny2APIDelivery(
	configured map[string]any,
	credentialID string,
	siteID string,
	groupID string,
) (map[string]any, error) {
	delivery, ok := configured["delivery"].(map[string]any)
	if !ok || delivery == nil {
		return nil, invalidDeliveryProjection()
	}
	options := sinks.Any2APIMappingOptions{}
	options.Provider, ok = delivery["provider"].(string)
	if !ok {
		return nil, invalidDeliveryProjection()
	}
	options.Cardinality, ok = delivery["cardinality"].(string)
	if !ok {
		return nil, invalidDeliveryProjection()
	}
	if template, exists := delivery["name_template"]; exists {
		text, ok := template.(string)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.Name, _ = renderDeliveryName(text, credentialID, siteID, groupID)
		if options.Name == "" {
			return nil, invalidDeliveryProjection()
		}
	}
	if activate, exists := delivery["activate"]; exists {
		value, ok := activate.(bool)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
		options.Activate = &value
	}
	if policy, exists := delivery["singleton_policy"]; exists {
		options.SingletonPolicy, ok = policy.(string)
		if !ok {
			return nil, invalidDeliveryProjection()
		}
	}
	mapping, err := sinks.BuildAny2APIMapping(options)
	if err != nil {
		return nil, invalidDeliveryProjection()
	}
	return mapping, nil
}

func selectedDeliverySinks(raw any) ([]string, error) {
	values, ok := raw.([]any)
	if !ok || len(values) == 0 || len(values) > 32 {
		return nil, fmt.Errorf("selected sinks are invalid")
	}
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, rawValue := range values {
		value, ok := rawValue.(string)
		if !ok || !githubConfigIDPattern.MatchString(value) {
			return nil, fmt.Errorf("selected sink ID is invalid")
		}
		if _, duplicate := seen[value]; duplicate {
			return nil, fmt.Errorf("selected sink ID is duplicated")
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result, nil
}

func renderDeliveryName(template, credentialID, siteID, groupID string) (string, error) {
	if template == "" || template != strings.TrimSpace(template) || len(template) > 256 ||
		strings.ContainsAny(template, "\x00\r\n") {
		return "", fmt.Errorf("delivery name template is invalid")
	}
	value := template
	for placeholder, replacement := range map[string]string{
		"{credential}": credentialID,
		"{site}":       siteID,
		"{group}":      groupID,
	} {
		value = strings.ReplaceAll(value, placeholder, replacement)
	}
	if value == "" || value != strings.TrimSpace(value) || len(value) > 256 ||
		strings.ContainsAny(value, "{}\x00\r\n") {
		return "", fmt.Errorf("delivery name template produced an invalid name")
	}
	return value, nil
}

func deliveryInt(value any) (int, bool) {
	number, ok := value.(float64)
	converted := int(number)
	return converted, ok && !math.IsNaN(number) && !math.IsInf(number, 0) && float64(converted) == number
}

func deliveryFloat(value any) (float64, bool) {
	number, ok := value.(float64)
	return number, ok && !math.IsNaN(number) && !math.IsInf(number, 0)
}

func cloneDeliveryMapping(input map[string]any) map[string]any {
	encoded, _ := json.Marshal(input)
	var result map[string]any
	_ = json.Unmarshal(encoded, &result)
	return result
}

func invalidDeliveryProjection() error {
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  "sink delivery configuration is invalid",
	}
}
