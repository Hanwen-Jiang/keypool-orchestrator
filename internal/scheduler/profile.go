package scheduler

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

func DefinitionsFromProfile(
	profileRevisionID string,
	config map[string]any,
) ([]ScheduleDefinition, error) {
	if blank(profileRevisionID) {
		return nil, fmt.Errorf("profile revision ID is required")
	}
	protocol, _ := config["protocol"].(string)
	if protocol != "gh-session" && protocol != "mail-register" {
		return nil, fmt.Errorf("profile has unsupported protocol %q", protocol)
	}
	triggers, _ := config["triggers"].(map[string]any)
	mode, _ := triggers["mode"].(string)
	policy, policyConfig, err := acquisitionPolicyFromProfile(mode, triggers, config)
	if err != nil {
		return nil, err
	}
	sites, err := profileStringList(config, "sites", "selected")
	if err != nil {
		return nil, err
	}
	jobType := "site.register"
	if protocol == "gh-session" {
		jobType = "site.oauth.consume"
	}
	definitions := make([]ScheduleDefinition, 0, len(sites))
	for _, siteID := range sites {
		definitions = append(definitions, ScheduleDefinition{
			ID: deterministicScheduleID(
				profileRevisionID, "acquisition", siteID, policy,
			),
			ProfileRevisionID: profileRevisionID,
			TargetID:          siteID,
			Protocol:          protocol,
			JobType:           jobType,
			Policy:            policy,
			Config:            policyConfig,
		})
	}
	if protocol == "gh-session" {
		stock, enabled, err := githubStockDefinition(profileRevisionID, config)
		if err != nil {
			return nil, err
		}
		if enabled {
			definitions = append(definitions, stock)
		}
	}
	return definitions, nil
}

func githubStockDefinition(
	profileRevisionID string,
	profile map[string]any,
) (ScheduleDefinition, bool, error) {
	configured, err := profileObject(profile, "github_stock")
	if err != nil {
		return ScheduleDefinition{}, false, err
	}
	enabled, err := profileBoolean(configured, "enabled")
	if err != nil || !enabled {
		return ScheduleDefinition{}, false, err
	}
	mode, err := profileString(configured, "trigger_mode")
	if err != nil {
		return ScheduleDefinition{}, false, err
	}
	target, err := profileNonNegativeInt(configured, "target")
	if err != nil {
		return ScheduleDefinition{}, false, err
	}
	const targetID = "github-session-stock"
	if mode == "manual" {
		return ScheduleDefinition{
			ID: deterministicScheduleID(
				profileRevisionID, "github-stock", targetID, PolicyManual,
			),
			ProfileRevisionID: profileRevisionID,
			TargetID:          targetID,
			Protocol:          "gh-session",
			JobType:           "github.session.produce",
			Policy:            PolicyManual,
			Config:            map[string]any{"stockTarget": target},
		}, true, nil
	}
	if mode == "random-window" {
		randomWindow, err := profileObject(configured, "random_window")
		if err != nil {
			return ScheduleDefinition{}, false, err
		}
		minimum, err := profileDurationSeconds(randomWindow, "min_seconds")
		if err != nil {
			return ScheduleDefinition{}, false, err
		}
		maximum, err := profileDurationSeconds(randomWindow, "max_seconds")
		if err != nil {
			return ScheduleDefinition{}, false, err
		}
		concurrency, err := profilePositiveInt(configured, "concurrency")
		if err != nil {
			return ScheduleDefinition{}, false, err
		}
		quiet, err := profileQuietHours(randomWindow)
		if err != nil {
			return ScheduleDefinition{}, false, err
		}
		stockTarget := target
		policyConfig := RandomWindowConfig{
			MinimumDelay: minimum,
			MaximumDelay: maximum,
			Concurrency:  concurrency,
			QuietHours:   quiet,
			StockTarget:  &stockTarget,
		}
		if err := validateRandomWindowConfig(policyConfig); err != nil {
			return ScheduleDefinition{}, false, err
		}
		return ScheduleDefinition{
			ID: deterministicScheduleID(
				profileRevisionID, "github-stock", targetID, PolicyRandomWindow,
			),
			ProfileRevisionID: profileRevisionID,
			TargetID:          targetID,
			Protocol:          "gh-session",
			JobType:           "github.session.produce",
			Policy:            PolicyRandomWindow,
			Config:            policyConfig,
		}, true, nil
	}
	if mode != "pool-demand" {
		return ScheduleDefinition{}, false, fmt.Errorf(
			"profile has unsupported GitHub stock trigger mode %q",
			mode,
		)
	}
	lookahead, err := profileNonNegativeDurationSeconds(configured, "lookahead_seconds")
	if err != nil {
		return ScheduleDefinition{}, false, err
	}
	burstCap, err := profilePositiveInt(configured, "burst_cap")
	if err != nil {
		return ScheduleDefinition{}, false, err
	}
	snapshotWindow, err := profilePositiveInt(configured, "snapshot_window")
	if err != nil {
		return ScheduleDefinition{}, false, err
	}
	concurrency, err := profilePositiveInt(configured, "concurrency")
	if err != nil {
		return ScheduleDefinition{}, false, err
	}
	policyConfig := PoolDemandConfig{
		MinimumUsable:  target,
		Target:         target,
		Lookahead:      lookahead,
		BurstCap:       burstCap,
		SnapshotWindow: snapshotWindow,
		Concurrency:    concurrency,
		StockPolicy:    StockPolicyAutomatic,
	}
	if err := validatePoolDemandConfig(policyConfig); err != nil {
		return ScheduleDefinition{}, false, err
	}
	return ScheduleDefinition{
		ID: deterministicScheduleID(
			profileRevisionID, "github-stock", targetID, PolicyPoolDemand,
		),
		ProfileRevisionID: profileRevisionID,
		TargetID:          targetID,
		Protocol:          "gh-session",
		JobType:           "github.session.produce",
		Policy:            PolicyPoolDemand,
		Config:            policyConfig,
	}, true, nil
}

func acquisitionPolicyFromProfile(
	mode string,
	triggers map[string]any,
	profile map[string]any,
) (Policy, any, error) {
	switch mode {
	case "immediate":
		return PolicyManual, map[string]any{}, nil
	case "random-window":
		configured, err := profileObject(triggers, "random_window")
		if err != nil {
			return "", nil, err
		}
		minimum, err := profileDurationSeconds(configured, "min_seconds")
		if err != nil {
			return "", nil, err
		}
		maximum, err := profileDurationSeconds(configured, "max_seconds")
		if err != nil {
			return "", nil, err
		}
		concurrency, err := profilePositiveInt(configured, "concurrency")
		if err != nil {
			return "", nil, err
		}
		quiet, err := profileQuietHours(configured)
		if err != nil {
			return "", nil, err
		}
		result := RandomWindowConfig{
			MinimumDelay: minimum,
			MaximumDelay: maximum,
			Concurrency:  concurrency,
			QuietHours:   quiet,
		}
		if err := validateRandomWindowConfig(result); err != nil {
			return "", nil, err
		}
		return PolicyRandomWindow, result, nil
	case "api":
		configured, err := profileObject(triggers, "api")
		if err != nil {
			return "", nil, err
		}
		enabled, err := profileBoolean(configured, "enabled")
		if err != nil {
			return "", nil, err
		}
		return PolicyDynamic, map[string]any{"enabled": enabled}, nil
	case "pool-demand":
		configured, err := profileObject(triggers, "pool_demand")
		if err != nil {
			return "", nil, err
		}
		inventoryTargetID, err := profileString(configured, "sink_id")
		if err != nil {
			return "", nil, err
		}
		selectedSinks, err := profileStringList(profile, "sinks", "selected")
		if err != nil {
			return "", nil, err
		}
		if !containsSorted(selectedSinks, inventoryTargetID) {
			return "", nil, fmt.Errorf(
				"pool-demand inventory target %q is not a selected sink",
				inventoryTargetID,
			)
		}
		minimumUsable, err := profileNonNegativeInt(configured, "minimum_usable")
		if err != nil {
			return "", nil, err
		}
		target, err := profileNonNegativeInt(configured, "target")
		if err != nil {
			return "", nil, err
		}
		lookahead, err := profileNonNegativeDurationSeconds(configured, "lookahead_seconds")
		if err != nil {
			return "", nil, err
		}
		burstCap, err := profilePositiveInt(configured, "burst_cap")
		if err != nil {
			return "", nil, err
		}
		snapshotWindow, err := profilePositiveInt(configured, "snapshot_window")
		if err != nil {
			return "", nil, err
		}
		concurrency, err := profilePositiveInt(configured, "concurrency")
		if err != nil {
			return "", nil, err
		}
		stockPolicyText, err := profileString(configured, "stock_policy")
		if err != nil {
			return "", nil, err
		}
		result := PoolDemandConfig{
			InventoryTargetID: inventoryTargetID,
			MinimumUsable:     minimumUsable,
			Target:            target,
			Lookahead:         lookahead,
			BurstCap:          burstCap,
			SnapshotWindow:    snapshotWindow,
			Concurrency:       concurrency,
			StockPolicy:       StockPolicy(stockPolicyText),
		}
		if err := validatePoolDemandConfig(result); err != nil {
			return "", nil, err
		}
		return PolicyPoolDemand, result, nil
	default:
		return "", nil, fmt.Errorf("profile has unsupported trigger mode %q", mode)
	}
}

func profileString(parent map[string]any, key string) (string, error) {
	value, ok := parent[key].(string)
	if !ok || blank(value) {
		return "", fmt.Errorf("profile field %q must be a non-empty string", key)
	}
	return value, nil
}

func profileBoolean(parent map[string]any, key string) (bool, error) {
	value, ok := parent[key].(bool)
	if !ok {
		return false, fmt.Errorf("profile field %q must be a boolean", key)
	}
	return value, nil
}

func profileObject(parent map[string]any, key string) (map[string]any, error) {
	value, ok := parent[key].(map[string]any)
	if !ok || value == nil {
		return nil, fmt.Errorf("profile field %q must be an object", key)
	}
	return value, nil
}

func profileDurationSeconds(parent map[string]any, key string) (time.Duration, error) {
	seconds, err := profileInteger(parent, key)
	if err != nil {
		return 0, err
	}
	if seconds < 1 || seconds > int64((1<<63-1)/int64(time.Second)) {
		return 0, fmt.Errorf("profile field %q seconds are outside the supported duration range", key)
	}
	return time.Duration(seconds) * time.Second, nil
}

func profileNonNegativeDurationSeconds(parent map[string]any, key string) (time.Duration, error) {
	seconds, err := profileInteger(parent, key)
	if err != nil {
		return 0, err
	}
	if seconds < 0 || seconds > int64((1<<63-1)/int64(time.Second)) {
		return 0, fmt.Errorf("profile field %q seconds are outside the supported duration range", key)
	}
	return time.Duration(seconds) * time.Second, nil
}

func profilePositiveInt(parent map[string]any, key string) (int, error) {
	value, err := profileInteger(parent, key)
	if err != nil {
		return 0, err
	}
	converted := int(value)
	if value < 1 || int64(converted) != value {
		return 0, fmt.Errorf("profile field %q must be a positive integer", key)
	}
	return converted, nil
}

func profileNonNegativeInt(parent map[string]any, key string) (int, error) {
	value, err := profileInteger(parent, key)
	if err != nil {
		return 0, err
	}
	converted := int(value)
	if value < 0 || int64(converted) != value {
		return 0, fmt.Errorf("profile field %q must be a non-negative integer", key)
	}
	return converted, nil
}

func profileInteger(parent map[string]any, key string) (int64, error) {
	value, exists := parent[key]
	if !exists {
		return 0, fmt.Errorf("profile field %q is required", key)
	}
	switch typed := value.(type) {
	case int:
		return int64(typed), nil
	case int64:
		return typed, nil
	case json.Number:
		parsed, err := typed.Int64()
		if err == nil {
			return parsed, nil
		}
	case float64:
		converted := int64(typed)
		if float64(converted) == typed {
			return converted, nil
		}
	}
	return 0, fmt.Errorf("profile field %q must be an integer", key)
}

func profileQuietHours(parent map[string]any) (*QuietHoursConfig, error) {
	start, startSet := parent["quiet_start"].(string)
	end, endSet := parent["quiet_end"].(string)
	timeZone, timeZoneSet := parent["quiet_timezone"].(string)
	if !startSet && !endSet && !timeZoneSet {
		return nil, nil
	}
	if blank(start) || blank(end) || blank(timeZone) {
		return nil, fmt.Errorf("quiet-hours start, end, and timezone must be configured together")
	}
	return &QuietHoursConfig{Start: start, End: end, TimeZone: timeZone}, nil
}

func containsSorted(values []string, wanted string) bool {
	index := sort.SearchStrings(values, wanted)
	return index < len(values) && values[index] == wanted
}

func deterministicScheduleID(
	profileRevisionID string,
	purpose string,
	targetID string,
	policy Policy,
) string {
	digest := sha256.Sum256([]byte(
		"keypool.schedule/v1\x00" + profileRevisionID + "\x00" + purpose + "\x00" + targetID + "\x00" + string(policy),
	))
	return "schedule-" + hex.EncodeToString(digest[:])
}

func profileStringList(config map[string]any, objectKey, fieldKey string) ([]string, error) {
	object, _ := config[objectKey].(map[string]any)
	value, exists := object[fieldKey]
	if !exists {
		return nil, fmt.Errorf("profile %s.%s is required", objectKey, fieldKey)
	}
	var values []string
	switch typed := value.(type) {
	case []any:
		for _, item := range typed {
			text, ok := item.(string)
			if !ok || blank(text) {
				return nil, fmt.Errorf("profile %s.%s must contain IDs", objectKey, fieldKey)
			}
			values = append(values, text)
		}
	case []string:
		values = append(values, typed...)
	default:
		return nil, fmt.Errorf("profile %s.%s must be an array", objectKey, fieldKey)
	}
	if len(values) == 0 {
		return nil, fmt.Errorf("profile %s.%s must not be empty", objectKey, fieldKey)
	}
	sort.Strings(values)
	for index, value := range values {
		if blank(value) {
			return nil, fmt.Errorf("profile %s.%s must contain IDs", objectKey, fieldKey)
		}
		if index > 0 && values[index-1] == value {
			return nil, fmt.Errorf("profile %s.%s contains duplicate ID %q", objectKey, fieldKey, value)
		}
	}
	return values, nil
}
