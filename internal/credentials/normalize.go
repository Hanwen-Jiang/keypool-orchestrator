package credentials

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

func NormalizeWorkerResult(
	result map[string]any,
	options NormalizeOptions,
) ([]NormalizedCredential, error) {
	if err := validateNormalizeOptions(options); err != nil {
		return nil, err
	}
	if result["status"] != "succeeded" {
		return nil, fmt.Errorf("only succeeded worker results can be normalized")
	}
	outputs, ok := result["outputs"].([]any)
	if !ok {
		return nil, fmt.Errorf("worker result outputs must be an array")
	}
	resultJSON, err := json.Marshal(result)
	if err != nil {
		return nil, fmt.Errorf("encode worker result for provenance: %w", err)
	}
	resultHash := sha256Hex(resultJSON)
	candidates := make([]map[string]any, 0)
	for _, rawOutput := range outputs {
		output, ok := rawOutput.(map[string]any)
		if !ok {
			continue
		}
		switch output["kind"] {
		case "upstream-key-candidates":
			rawCandidates, ok := output["candidates"].([]any)
			if !ok {
				return nil, fmt.Errorf("upstream key candidates must be an array")
			}
			for _, rawCandidate := range rawCandidates {
				candidate, ok := rawCandidate.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("upstream key candidate must be an object")
				}
				candidates = append(candidates, candidate)
			}
		case "site-key-candidate":
			candidates = append(candidates, output)
		}
	}
	if len(candidates) == 0 {
		return nil, fmt.Errorf("worker result contains no supported key candidates")
	}

	normalized := make([]NormalizedCredential, 0, len(candidates))
	for index, candidate := range candidates {
		credential, err := normalizeCandidate(candidate, options, resultHash)
		if err != nil {
			return nil, fmt.Errorf("normalize candidate %d: %w", index, err)
		}
		normalized = append(normalized, credential)
	}
	return normalized, nil
}

func normalizeCandidate(
	candidate map[string]any,
	options NormalizeOptions,
	resultHash string,
) (NormalizedCredential, error) {
	siteID := textField(candidate, "siteId")
	groupID := textField(candidate, "groupId")
	secretRef := textField(candidate, "secretRef")
	apiBaseURL := firstNonempty(textField(candidate, "apiBaseURL"), options.APIBaseURL)
	platform := firstNonempty(textField(candidate, "platform"), options.Platform)
	if siteID == "" || groupID == "" || secretRef == "" || apiBaseURL == "" || platform == "" {
		return NormalizedCredential{}, fmt.Errorf("candidate identity, API URL, platform, and secret reference are required")
	}
	if err := validateAbsoluteURL(apiBaseURL); err != nil {
		return NormalizedCredential{}, err
	}
	secretHash, err := hashOwnerOnlySecret(secretRef)
	if err != nil {
		return NormalizedCredential{}, err
	}
	dedupeKey, err := credentialDedupeKey(siteID, apiBaseURL, platform, groupID, secretHash)
	if err != nil {
		return NormalizedCredential{}, err
	}
	groupName := firstNonempty(textField(candidate, "groupName"), options.GroupNames[groupID], groupID)
	models := []string(nil)
	if rawModels, exists := candidate["models"]; exists {
		if _, ok := rawModels.([]any); !ok {
			return NormalizedCredential{}, fmt.Errorf("candidate models must be an array")
		}
		models = stringList(rawModels)
	} else {
		models = append([]string(nil), options.Models...)
	}
	models = stableStrings(models)
	balance := cloneBalance(options.Balance)
	if rawBalance, exists := candidate["balance"]; exists {
		if rawBalance == nil {
			balance = nil
		} else if amount, ok := numberField(rawBalance); ok {
			balance = &Balance{Amount: amount, Currency: firstNonempty(options.BalanceCurrency, "USD")}
		} else {
			return NormalizedCredential{}, fmt.Errorf("candidate balance must be numeric or null")
		}
	}
	credential := UpstreamCredential{
		SchemaVersion:     "v1",
		CredentialID:      "credential-" + dedupeKey[:32],
		SiteID:            siteID,
		APIBaseURL:        apiBaseURL,
		SecretRef:         secretRef,
		Platform:          platform,
		ProtocolHints:     stableStrings(options.ProtocolHints),
		UpstreamGroup:     &UpstreamGroup{ID: groupID, Name: groupName},
		Models:            models,
		Balance:           cloneBalance(balance),
		SourceIdentityRef: options.SourceIdentityRef,
		Provenance: Provenance{
			JobID:             options.JobID,
			AttemptID:         options.AttemptID,
			ProfileRevisionID: options.ProfileRevisionID,
			Protocol:          options.Protocol,
			SiteVersion:       options.SiteVersion,
			ConnectorVersions: cloneStrings(options.ConnectorVersions),
			InputHashes: map[string]string{
				"secretArtifact": secretHash,
				"workerResult":   resultHash,
			},
			AcquiredAt: options.AcquiredAt.UTC().Format("2006-01-02T15:04:05.999999999Z07:00"),
		},
	}
	if err := validateContract(credential); err != nil {
		return NormalizedCredential{}, err
	}
	return NormalizedCredential{Credential: credential, DedupeKey: dedupeKey}, nil
}

func validateNormalizeOptions(options NormalizeOptions) error {
	if options.Protocol != ProtocolGHSession && options.Protocol != ProtocolMailRegister {
		return fmt.Errorf("unsupported normalization protocol %q", options.Protocol)
	}
	if options.JobID == "" || options.AttemptID == "" || options.ProfileRevisionID == "" ||
		options.SourceIdentityRef == "" || options.SiteVersion == "" || options.AcquiredAt.IsZero() {
		return fmt.Errorf("normalization provenance fields are required")
	}
	if len(options.ConnectorVersions) == 0 {
		return fmt.Errorf("at least one connector version is required")
	}
	return nil
}

func validateContract(credential UpstreamCredential) error {
	encoded, err := json.Marshal(credential)
	if err != nil {
		return fmt.Errorf("encode normalized credential: %w", err)
	}
	var document any
	if err := json.Unmarshal(encoded, &document); err != nil {
		return fmt.Errorf("decode normalized credential: %w", err)
	}
	if err := contracts.ValidateV1("upstream-credential", document); err != nil {
		return fmt.Errorf("validate normalized credential: %w", err)
	}
	return nil
}

func hashOwnerOnlySecret(reference string) (string, error) {
	parsed, err := url.Parse(reference)
	if err != nil || parsed.Scheme != "file" || parsed.Host != "" || parsed.Path == "" {
		return "", fmt.Errorf("normalized worker secret must use a local file reference")
	}
	path, err := url.PathUnescape(parsed.Path)
	if err != nil {
		return "", fmt.Errorf("decode worker secret path: %w", err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", fmt.Errorf("inspect worker secret artifact: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", fmt.Errorf("worker secret artifact must be a regular file")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("worker secret artifact must be owner-only")
	}
	value, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read worker secret artifact: %w", err)
	}
	value = bytes.TrimSuffix(value, []byte("\n"))
	value = bytes.TrimSuffix(value, []byte("\r"))
	if len(value) == 0 {
		return "", fmt.Errorf("worker secret artifact is empty")
	}
	return sha256Hex(value), nil
}

func validateAbsoluteURL(value string) error {
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
		return fmt.Errorf("candidate API base URL must be an absolute HTTP URL")
	}
	return nil
}

func textField(value map[string]any, name string) string {
	text, _ := value[name].(string)
	return strings.TrimSpace(text)
}

func stringList(value any) []string {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	values := make([]string, 0, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok && strings.TrimSpace(text) != "" {
			values = append(values, strings.TrimSpace(text))
		}
	}
	return values
}

func stableStrings(values []string) []string {
	set := make(map[string]struct{}, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			set[trimmed] = struct{}{}
		}
	}
	result := make([]string, 0, len(set))
	for value := range set {
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

func firstNonempty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func numberField(value any) (float64, bool) {
	switch number := value.(type) {
	case float64:
		return number, true
	case float32:
		return float64(number), true
	case int:
		return float64(number), true
	case int64:
		return float64(number), true
	default:
		return 0, false
	}
}

func cloneStrings(values map[string]string) map[string]string {
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

func cloneBalance(value *Balance) *Balance {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}
