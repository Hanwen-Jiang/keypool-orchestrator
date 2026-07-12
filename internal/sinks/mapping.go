package sinks

import (
	"fmt"
	"sort"
	"strings"
)

type SinkOption struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Sub2APIMappingOptions struct {
	UploadMode        string
	Name              string
	DestinationGroups []SinkOption
	Concurrency       *int
	Priority          *int
	Rate              *float64
	LoadFactor        *float64
	ProxyPolicy       string
	ModelMapping      map[string]string
	Schedulable       *bool
}

type decodedSub2APIMapping struct {
	UploadMode        string
	Name              string
	DestinationGroups []SinkOption
	MutableFields     map[string]any
	ModelMapping      map[string]string
}

type Any2APIMappingOptions struct {
	Provider        string
	Cardinality     string
	Name            string
	Activate        *bool
	SingletonPolicy string
}

type decodedAny2APIMapping struct {
	Provider        string
	Cardinality     string
	Name            string
	Activate        bool
	SingletonPolicy string
}

var any2APIProviderCardinality = map[string]string{
	"kiro":    "collection",
	"grok":    "collection",
	"cursor":  "singleton",
	"chatgpt": "singleton",
	"blink":   "singleton",
}

func BuildAny2APIMapping(options Any2APIMappingOptions) (map[string]any, error) {
	provider := strings.TrimSpace(options.Provider)
	cardinality := strings.TrimSpace(options.Cardinality)
	expectedCardinality, supported := any2APIProviderCardinality[provider]
	if !supported {
		return nil, fmt.Errorf("unsupported Any2API provider %q", provider)
	}
	if cardinality != expectedCardinality {
		return nil, fmt.Errorf(
			"Any2API provider %q requires %s cardinality", provider, expectedCardinality,
		)
	}
	switch cardinality {
	case "collection":
		name := strings.TrimSpace(options.Name)
		if name == "" || options.Name != name {
			return nil, fmt.Errorf("Any2API collection name is required without surrounding whitespace")
		}
		if options.Activate == nil || !*options.Activate {
			return nil, fmt.Errorf("Any2API collection activation consent must be explicitly true")
		}
		if options.SingletonPolicy != "" {
			return nil, fmt.Errorf("Any2API collection cannot declare a singleton policy")
		}
		return map[string]any{
			"provider": provider, "cardinality": cardinality,
			"name": name, "activate": *options.Activate,
		}, nil
	case "singleton":
		if options.Name != "" || options.Activate != nil {
			return nil, fmt.Errorf("Any2API singleton cannot declare collection fields")
		}
		if options.SingletonPolicy != "merge" && options.SingletonPolicy != "replace" {
			return nil, fmt.Errorf("Any2API singleton policy must be merge or replace")
		}
		return map[string]any{
			"provider": provider, "cardinality": cardinality,
			"singletonPolicy": options.SingletonPolicy,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported Any2API cardinality %q", cardinality)
	}
}

func decodeAny2APIMapping(value map[string]any) (decodedAny2APIMapping, error) {
	provider, providerOK := exactMappingString(value, "provider")
	cardinality, cardinalityOK := exactMappingString(value, "cardinality")
	if !providerOK || !cardinalityOK {
		return decodedAny2APIMapping{}, fmt.Errorf("Any2API provider and cardinality are required")
	}
	expectedCardinality, supported := any2APIProviderCardinality[provider]
	if !supported {
		return decodedAny2APIMapping{}, fmt.Errorf("unsupported Any2API provider %q", provider)
	}
	if cardinality != expectedCardinality {
		return decodedAny2APIMapping{}, fmt.Errorf(
			"Any2API provider %q requires %s cardinality", provider, expectedCardinality,
		)
	}
	result := decodedAny2APIMapping{Provider: provider, Cardinality: cardinality}
	switch cardinality {
	case "collection":
		if err := exactMappingKeys(value, "provider", "cardinality", "name", "activate"); err != nil {
			return decodedAny2APIMapping{}, err
		}
		name, ok := exactMappingString(value, "name")
		if !ok {
			return decodedAny2APIMapping{}, fmt.Errorf("Any2API collection name is required")
		}
		activate, ok := value["activate"].(bool)
		if !ok || !activate {
			return decodedAny2APIMapping{}, fmt.Errorf("Any2API collection activation consent must be true")
		}
		result.Name = name
		result.Activate = activate
	case "singleton":
		if err := exactMappingKeys(value, "provider", "cardinality", "singletonPolicy"); err != nil {
			return decodedAny2APIMapping{}, err
		}
		policy, ok := exactMappingString(value, "singletonPolicy")
		if !ok || (policy != "merge" && policy != "replace") {
			return decodedAny2APIMapping{}, fmt.Errorf("Any2API singleton policy must be merge or replace")
		}
		result.SingletonPolicy = policy
	default:
		return decodedAny2APIMapping{}, fmt.Errorf("unsupported Any2API cardinality %q", cardinality)
	}
	return result, nil
}

func exactMappingString(value map[string]any, name string) (string, bool) {
	text, ok := value[name].(string)
	return text, ok && text != "" && text == strings.TrimSpace(text)
}

func exactMappingKeys(value map[string]any, expected ...string) error {
	allowed := make(map[string]struct{}, len(expected))
	for _, name := range expected {
		allowed[name] = struct{}{}
	}
	if len(value) != len(allowed) {
		return fmt.Errorf("Any2API mapping fields are invalid")
	}
	for name := range value {
		if _, ok := allowed[name]; !ok {
			return fmt.Errorf("Any2API mapping field %q is unsupported", name)
		}
	}
	return nil
}

func BuildSub2APIMapping(options Sub2APIMappingOptions) (map[string]any, error) {
	switch options.UploadMode {
	case "openai", "claude", "gemini", "custom":
	default:
		return nil, fmt.Errorf("unsupported Sub2API upload mode %q", options.UploadMode)
	}
	if strings.TrimSpace(options.Name) == "" || len(options.DestinationGroups) == 0 {
		return nil, fmt.Errorf("Sub2API account name and destination groups are required")
	}
	groups := append([]SinkOption(nil), options.DestinationGroups...)
	sort.Slice(groups, func(left, right int) bool { return groups[left].ID < groups[right].ID })
	seen := make(map[string]struct{}, len(groups))
	rawGroups := make([]any, 0, len(groups))
	for _, group := range groups {
		if strings.TrimSpace(group.ID) == "" || strings.TrimSpace(group.Name) == "" {
			return nil, fmt.Errorf("Sub2API destination group identity is incomplete")
		}
		if _, exists := seen[group.ID]; exists {
			return nil, fmt.Errorf("Sub2API destination group %q is duplicated", group.ID)
		}
		seen[group.ID] = struct{}{}
		rawGroups = append(rawGroups, map[string]any{"id": group.ID, "name": group.Name})
	}
	mutable := map[string]any{}
	if options.Concurrency != nil {
		if *options.Concurrency < 1 {
			return nil, fmt.Errorf("Sub2API concurrency must be positive")
		}
		mutable["concurrency"] = *options.Concurrency
	}
	if options.Priority != nil {
		mutable["priority"] = *options.Priority
	}
	if options.Rate != nil {
		if *options.Rate < 0 {
			return nil, fmt.Errorf("Sub2API rate must be non-negative")
		}
		mutable["rate"] = *options.Rate
	}
	if options.LoadFactor != nil {
		if *options.LoadFactor < 0 {
			return nil, fmt.Errorf("Sub2API load factor must be non-negative")
		}
		mutable["loadFactor"] = *options.LoadFactor
	}
	if options.ProxyPolicy != "" {
		switch options.ProxyPolicy {
		case "none", "inherit", "required":
			mutable["proxyPolicy"] = options.ProxyPolicy
		default:
			return nil, fmt.Errorf("unsupported Sub2API proxy policy %q", options.ProxyPolicy)
		}
	}
	if options.Schedulable != nil {
		mutable["schedulable"] = *options.Schedulable
	}
	modelMapping := make(map[string]any, len(options.ModelMapping))
	for source, target := range options.ModelMapping {
		if strings.TrimSpace(source) == "" || strings.TrimSpace(target) == "" {
			return nil, fmt.Errorf("Sub2API model mapping contains an empty name")
		}
		modelMapping[source] = target
	}
	return map[string]any{
		"uploadMode":        options.UploadMode,
		"name":              strings.TrimSpace(options.Name),
		"destinationGroups": rawGroups,
		"mutableFields":     mutable,
		"modelMapping":      modelMapping,
	}, nil
}

func decodeSub2APIMapping(value map[string]any) (decodedSub2APIMapping, error) {
	result := decodedSub2APIMapping{
		UploadMode:    textMappingField(value, "uploadMode"),
		Name:          textMappingField(value, "name"),
		MutableFields: map[string]any{},
		ModelMapping:  map[string]string{},
	}
	rawGroups, ok := value["destinationGroups"].([]any)
	if !ok {
		return decodedSub2APIMapping{}, fmt.Errorf("Sub2API destination groups must be an array")
	}
	for _, rawGroup := range rawGroups {
		group, ok := rawGroup.(map[string]any)
		if !ok {
			return decodedSub2APIMapping{}, fmt.Errorf("Sub2API destination group must be an object")
		}
		result.DestinationGroups = append(result.DestinationGroups, SinkOption{
			ID:   textMappingField(group, "id"),
			Name: textMappingField(group, "name"),
		})
	}
	if mutable, ok := value["mutableFields"].(map[string]any); ok {
		result.MutableFields = mutable
	} else {
		return decodedSub2APIMapping{}, fmt.Errorf("Sub2API mutable fields must be an object")
	}
	if models, ok := value["modelMapping"].(map[string]any); ok {
		for source, rawTarget := range models {
			target, ok := rawTarget.(string)
			if !ok || source == "" || target == "" {
				return decodedSub2APIMapping{}, fmt.Errorf("Sub2API model mapping is invalid")
			}
			result.ModelMapping[source] = target
		}
	} else {
		return decodedSub2APIMapping{}, fmt.Errorf("Sub2API model mapping must be an object")
	}
	if result.UploadMode == "" || result.Name == "" || len(result.DestinationGroups) == 0 {
		return decodedSub2APIMapping{}, fmt.Errorf("Sub2API mapping identity is incomplete")
	}
	return result, nil
}

func textMappingField(value map[string]any, name string) string {
	text, _ := value[name].(string)
	return strings.TrimSpace(text)
}
