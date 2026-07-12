package config

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

type Option struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type OptionSnapshot struct {
	Source         string    `json:"source"`
	RevisionSHA256 string    `json:"revisionSha256"`
	FetchedAt      time.Time `json:"fetchedAt"`
	Options        []Option  `json:"options"`
}

type Question struct {
	ID           string   `json:"id"`
	SourceID     string   `json:"sourceId"`
	Type         string   `json:"type"`
	Label        string   `json:"label"`
	Help         string   `json:"help"`
	Required     bool     `json:"required"`
	Secret       bool     `json:"secret"`
	OptionSource string   `json:"optionSource,omitempty"`
	UnsetAllowed bool     `json:"unsetAllowed"`
	Multiple     bool     `json:"multiple"`
	Options      []Option `json:"options,omitempty"`
}

type Contribution struct {
	Prefix      string
	SourceID    string
	Schema      map[string]any
	SecretPaths map[string]struct{}
}

var ErrOptionUnavailable = errors.New("remote option unavailable")

func ContributionFromConnector(prefix string, manifest map[string]any) (Contribution, error) {
	if err := contracts.ValidateV1("connector-manifest", manifest); err != nil {
		return Contribution{}, err
	}
	sourceID, err := manifestString(manifest, "connectorId")
	if err != nil {
		return Contribution{}, err
	}
	schema, ok := manifest["configSchema"].(map[string]any)
	if !ok {
		return Contribution{}, fmt.Errorf("connector %q configSchema must be an object", sourceID)
	}
	secretPaths, err := manifestSecretPaths(manifest)
	if err != nil {
		return Contribution{}, fmt.Errorf("connector %q: %w", sourceID, err)
	}
	return Contribution{
		Prefix:      prefix,
		SourceID:    sourceID,
		Schema:      schema,
		SecretPaths: secretPaths,
	}, nil
}

func ContributionFromSite(prefix string, manifest map[string]any) (Contribution, error) {
	if err := contracts.ValidateV1("site-manifest", manifest); err != nil {
		return Contribution{}, err
	}
	sourceID, err := manifestString(manifest, "siteId")
	if err != nil {
		return Contribution{}, err
	}
	schema, ok := manifest["keyOptions"].(map[string]any)
	if !ok {
		return Contribution{}, fmt.Errorf("site %q keyOptions must be an object", sourceID)
	}
	secretPaths, err := siteOptionSecretPaths(manifest, schema)
	if err != nil {
		return Contribution{}, fmt.Errorf("site %q: %w", sourceID, err)
	}
	return Contribution{
		Prefix: prefix, SourceID: sourceID, Schema: schema, SecretPaths: secretPaths,
	}, nil
}

func siteOptionSecretPaths(
	manifest map[string]any,
	schema map[string]any,
) (map[string]struct{}, error) {
	result := make(map[string]struct{})
	rawDiscovery, exists := manifest["optionDiscovery"]
	if !exists {
		return result, nil
	}
	discovery, ok := rawDiscovery.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("optionDiscovery must be an object")
	}
	kinds := make([]string, 0, len(discovery))
	for kind := range discovery {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		rawDeclaration := discovery[kind]
		declaration, ok := rawDeclaration.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("optionDiscovery.%s must be an object", kind)
		}
		credentialPath, _ := declaration["credentialField"].(string)
		if err := validateSiteOptionProfileField(schema, credentialPath, "string"); err != nil {
			return nil, fmt.Errorf("optionDiscovery.%s credentialField: %w", kind, err)
		}
		result[credentialPath] = struct{}{}
		if identityPath, _ := declaration["identityField"].(string); identityPath != "" {
			if err := validateSiteOptionProfileField(schema, identityPath, "string"); err != nil {
				return nil, fmt.Errorf("optionDiscovery.%s identityField: %w", kind, err)
			}
		}
	}
	return result, nil
}

func validateSiteOptionProfileField(
	schema map[string]any,
	path string,
	wantType string,
) error {
	if err := validateQuestionPath(path, false); err != nil {
		return err
	}
	current := schema
	for _, segment := range strings.Split(path, ".") {
		properties, ok := current["properties"].(map[string]any)
		if !ok {
			return fmt.Errorf("profile field %q is not declared", path)
		}
		next, ok := properties[segment].(map[string]any)
		if !ok {
			return fmt.Errorf("profile field %q is not declared", path)
		}
		current = next
	}
	if schemaType(current) != wantType {
		return fmt.Errorf("profile field %q must have type %s", path, wantType)
	}
	return nil
}

func manifestString(document map[string]any, field string) (string, error) {
	value, ok := document[field].(string)
	if !ok || value == "" {
		return "", fmt.Errorf("manifest field %q must be a non-empty string", field)
	}
	return value, nil
}

func manifestSecretPaths(manifest map[string]any) (map[string]struct{}, error) {
	result := make(map[string]struct{})
	values, ok := manifest["secretFields"].([]any)
	if !ok {
		return nil, fmt.Errorf("secretFields must be an array")
	}
	for _, value := range values {
		pointer, ok := value.(string)
		if !ok || !strings.HasPrefix(pointer, "/") {
			return nil, fmt.Errorf("secretFields entries must be JSON pointers")
		}
		segments := strings.Split(strings.TrimPrefix(pointer, "/"), "/")
		for index, segment := range segments {
			segment = strings.ReplaceAll(segment, "~1", "/")
			segment = strings.ReplaceAll(segment, "~0", "~")
			if !questionSegmentPattern.MatchString(segment) {
				return nil, fmt.Errorf("secret field pointer %q cannot map to a stable question path", pointer)
			}
			segments[index] = segment
		}
		result[strings.Join(segments, ".")] = struct{}{}
	}
	return result, nil
}
