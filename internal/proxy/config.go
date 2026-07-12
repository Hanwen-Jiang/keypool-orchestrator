package proxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

const (
	staticConnectorID  = "proxy-static-secret"
	gatewayConnectorID = "proxy-rotating-gateway"
	extractConnectorID = "proxy-extraction-api"
)

var (
	identifierPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	tagPattern        = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$`)
)

type staticWire struct {
	Resources []staticResourceWire `json:"resources"`
}

type staticResourceWire struct {
	ID       string   `json:"id"`
	URLRef   string   `json:"url_ref"`
	Tags     []string `json:"tags"`
	SiteIDs  []string `json:"site_ids"`
	Capacity int      `json:"capacity"`
}

type gatewayWire struct {
	ResourceID    string   `json:"resource_id"`
	GatewayURLRef string   `json:"gateway_url_ref"`
	Tags          []string `json:"tags"`
	SiteIDs       []string `json:"site_ids"`
	Capacity      int      `json:"capacity"`
}

type extractionWire struct {
	Endpoint          string   `json:"endpoint"`
	AllowInsecureHTTP bool     `json:"allow_insecure_http"`
	AuthRef           *string  `json:"auth_ref,omitempty"`
	TimeoutMS         int      `json:"timeout_ms"`
	MaxResponseBytes  int64    `json:"max_response_bytes"`
	TTLSeconds        int      `json:"ttl_seconds"`
	Capacity          int      `json:"capacity"`
	Tags              []string `json:"tags"`
	SiteIDs           []string `json:"site_ids"`
}

func decodeProviderSelection(encoded string) (providerSelection, bool, error) {
	var root map[string]json.RawMessage
	if json.Unmarshal([]byte(encoded), &root) != nil {
		return providerSelection{}, false, ErrInvalidConfiguration
	}
	configRaw, exists := root["config"]
	if !exists {
		return providerSelection{}, false, ErrInvalidConfiguration
	}
	var config map[string]json.RawMessage
	if json.Unmarshal(configRaw, &config) != nil {
		return providerSelection{}, false, ErrInvalidConfiguration
	}
	connectorsRaw, exists := config["connectors"]
	if !exists {
		return providerSelection{}, false, nil
	}
	var connectors map[string]json.RawMessage
	if json.Unmarshal(connectorsRaw, &connectors) != nil {
		return providerSelection{}, false, ErrInvalidConfiguration
	}
	selectedRaw, exists := connectors["proxy"]
	if !exists {
		return providerSelection{}, false, nil
	}
	var connectorID string
	if json.Unmarshal(selectedRaw, &connectorID) != nil || !identifierPattern.MatchString(connectorID) {
		return providerSelection{}, false, ErrInvalidConfiguration
	}
	proxyRaw, exists := config["proxy"]
	if !exists {
		return providerSelection{}, false, ErrInvalidConfiguration
	}
	canonical, err := canonicalJSON(proxyRaw)
	if err != nil {
		return providerSelection{}, false, ErrInvalidConfiguration
	}
	digest := sha256.Sum256(canonical)
	configHash := hex.EncodeToString(digest[:])
	selection := providerSelection{
		connectorID: connectorID,
		providerKey: connectorID + "-" + configHash[:16],
		configHash:  configHash,
	}
	switch connectorID {
	case staticConnectorID:
		selection.kind = "static-secret"
		var wire staticWire
		if strictDecode(proxyRaw, &wire) != nil || len(wire.Resources) == 0 || len(wire.Resources) > 256 {
			return providerSelection{}, false, ErrInvalidConfiguration
		}
		seen := make(map[string]struct{}, len(wire.Resources))
		for _, configured := range wire.Resources {
			item, err := fixedInventoryItem(selection.providerKey, configured.ID, configured.URLRef,
				configured.Tags, configured.SiteIDs, configured.Capacity)
			if err != nil {
				return providerSelection{}, false, ErrInvalidConfiguration
			}
			if _, duplicate := seen[item.configuredID]; duplicate {
				return providerSelection{}, false, ErrInvalidConfiguration
			}
			seen[item.configuredID] = struct{}{}
			selection.items = append(selection.items, item)
		}
	case gatewayConnectorID:
		selection.kind = "rotating-gateway"
		var wire gatewayWire
		if strictDecode(proxyRaw, &wire) != nil {
			return providerSelection{}, false, ErrInvalidConfiguration
		}
		item, err := fixedInventoryItem(selection.providerKey, wire.ResourceID,
			wire.GatewayURLRef, wire.Tags, wire.SiteIDs, wire.Capacity)
		if err != nil {
			return providerSelection{}, false, ErrInvalidConfiguration
		}
		selection.items = []inventoryItem{item}
	case extractConnectorID:
		selection.kind = "extraction-api"
		var wire extractionWire
		if strictDecode(proxyRaw, &wire) != nil || wire.TimeoutMS < 100 || wire.TimeoutMS > 30_000 ||
			wire.MaxResponseBytes < 1024 || wire.MaxResponseBytes > 1024*1024 ||
			wire.TTLSeconds < 1 || wire.TTLSeconds > 3600 || wire.Capacity < 1 || wire.Capacity > 256 {
			return providerSelection{}, false, ErrInvalidConfiguration
		}
		parsed, err := validExtractionEndpoint(wire.Endpoint, wire.AllowInsecureHTTP)
		if err != nil {
			return providerSelection{}, false, ErrInvalidConfiguration
		}
		var authRef *secrets.Reference
		if wire.AuthRef != nil {
			parsedRef, err := secretsParseReference(*wire.AuthRef)
			if err != nil {
				return providerSelection{}, false, ErrInvalidConfiguration
			}
			authRef = &parsedRef
		}
		tags, err := normalizeIdentifiers(wire.Tags, tagPattern, 32)
		if err != nil {
			return providerSelection{}, false, ErrInvalidConfiguration
		}
		sites, err := normalizeIdentifiers(wire.SiteIDs, identifierPattern, 64)
		if err != nil {
			return providerSelection{}, false, ErrInvalidConfiguration
		}
		selection.extraction = &extractionConfig{
			Endpoint: parsed.String(), AllowInsecureHTTP: wire.AllowInsecureHTTP, AuthRef: authRef,
			Timeout:          time.Duration(wire.TimeoutMS) * time.Millisecond,
			MaxResponseBytes: wire.MaxResponseBytes, TTL: time.Duration(wire.TTLSeconds) * time.Second,
			Capacity: wire.Capacity, Tags: tags, SiteIDs: sites,
		}
	default:
		return providerSelection{}, false, fmt.Errorf("%w: unknown proxy connector", ErrInvalidConfiguration)
	}
	return selection, true, nil
}

func validExtractionEndpoint(value string, allowInsecure bool) (*url.URL, error) {
	if value == "" || len([]byte(value)) > 2048 || strings.TrimSpace(value) != value ||
		strings.ContainsAny(value, "\x00\r\n") {
		return nil, ErrInvalidConfiguration
	}
	parsed, err := url.ParseRequestURI(value)
	if err != nil || parsed.User != nil || parsed.Hostname() == "" || parsed.Fragment != "" ||
		parsed.RawQuery != "" || (parsed.Scheme != "https" && (parsed.Scheme != "http" || !allowInsecure)) {
		return nil, ErrInvalidConfiguration
	}
	return parsed, nil
}

func fixedInventoryItem(
	providerKey string,
	configuredID string,
	rawReference string,
	tags []string,
	siteIDs []string,
	capacity int,
) (inventoryItem, error) {
	if !identifierPattern.MatchString(configuredID) || capacity < 1 || capacity > 256 {
		return inventoryItem{}, ErrInvalidConfiguration
	}
	reference, err := secretsParseReference(rawReference)
	if err != nil {
		return inventoryItem{}, err
	}
	normalizedTags, err := normalizeIdentifiers(tags, tagPattern, 32)
	if err != nil {
		return inventoryItem{}, err
	}
	normalizedSites, err := normalizeIdentifiers(siteIDs, identifierPattern, 64)
	if err != nil {
		return inventoryItem{}, err
	}
	digest := sha256.Sum256([]byte(providerKey + "\x00" + configuredID))
	return inventoryItem{
		configuredID: configuredID,
		resourceID:   "proxy-" + hex.EncodeToString(digest[:16]),
		secretRef:    reference,
		tags:         normalizedTags,
		siteIDs:      normalizedSites,
		capacity:     capacity,
	}, nil
}

func normalizeIdentifiers(values []string, pattern *regexp.Regexp, maximum int) ([]string, error) {
	if len(values) > maximum {
		return nil, ErrInvalidConfiguration
	}
	result := make([]string, len(values))
	copy(result, values)
	sort.Strings(result)
	for index, value := range result {
		if !pattern.MatchString(value) || (index > 0 && result[index-1] == value) {
			return nil, ErrInvalidConfiguration
		}
	}
	return result, nil
}

func strictDecode(payload []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return ErrInvalidConfiguration
	}
	return nil
}

func canonicalJSON(payload []byte) ([]byte, error) {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if _, ok := value.(map[string]any); !ok {
		return nil, ErrInvalidConfiguration
	}
	return json.Marshal(value)
}

func validAcquireIdentity(input AcquireInput) bool {
	return identifierPattern.MatchString(input.JobID) && identifierPattern.MatchString(input.AttemptID) &&
		identifierPattern.MatchString(input.ProfileRevisionID) && identifierPattern.MatchString(input.SiteID) &&
		input.TTL > 0 && input.TTL <= 24*time.Hour && strings.TrimSpace(input.ResolvedConfigJSON) != ""
}
