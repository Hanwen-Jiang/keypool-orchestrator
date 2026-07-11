package importer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/credentials"
)

const (
	maxLegacyRecordBytes = 1 << 20
	maxLegacyFileBytes   = 16 << 20
)

var rejectedLegacyFields = []string{
	"email", "mailbox", "password", "cookie", "cookies",
	"session", "session_token", "proxy", "proxy_url",
}

type Options struct {
	SecretDirectory           string
	ProfileRevisionID         string
	SiteVersion               string
	KnownSourceFingerprints   []string
	KnownCredentialDedupeKeys []string
	Now                       func() time.Time
}

type Importer struct {
	secretDirectory string
	profileRevision string
	siteVersion     string
	now             func() time.Time
	seenSources     map[string]struct{}
	seenCredentials map[string]struct{}
	mutex           sync.Mutex
}

func New(options Options) (*Importer, error) {
	if strings.TrimSpace(options.SecretDirectory) == "" ||
		strings.TrimSpace(options.ProfileRevisionID) == "" ||
		strings.TrimSpace(options.SiteVersion) == "" {
		return nil, fmt.Errorf("legacy secret directory, profile revision, and site version are required")
	}
	secretDirectory, err := filepath.Abs(options.SecretDirectory)
	if err != nil {
		return nil, fmt.Errorf("resolve legacy secret directory: %w", err)
	}
	if err := ensureSecretDirectory(secretDirectory); err != nil {
		return nil, err
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &Importer{
		secretDirectory: secretDirectory,
		profileRevision: options.ProfileRevisionID,
		siteVersion:     options.SiteVersion,
		now:             now,
		seenSources:     stringSet(options.KnownSourceFingerprints),
		seenCredentials: stringSet(options.KnownCredentialDedupeKeys),
	}, nil
}

func (legacy *Importer) Import(ctx context.Context, paths []string) (Result, error) {
	legacy.mutex.Lock()
	defer legacy.mutex.Unlock()
	if len(paths) == 0 {
		return Result{}, fmt.Errorf("at least one legacy import path is required")
	}
	report := Report{}
	credentialsOut := make([]credentials.NormalizedCredential, 0)
	rejectedFields := map[string]struct{}{}
	seenSources := cloneStringSet(legacy.seenSources)
	seenCredentials := cloneStringSet(legacy.seenCredentials)
	acquiredAt := legacy.now().UTC()
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		records, err := readLegacyFile(path)
		if err != nil {
			return Result{}, err
		}
		for _, record := range records {
			report.InputCount++
			for field, value := range record {
				if rejectedLegacyField(field) && nonemptyValue(value) {
					rejectedFields[strings.ToLower(field)] = struct{}{}
				}
			}
			fingerprint, err := sourceFingerprint(record)
			if err != nil {
				return Result{}, err
			}
			report.RecordHashes = append(report.RecordHashes, fingerprint)
			if _, exists := seenSources[fingerprint]; exists {
				report.DuplicateSourceCount++
				continue
			}
			seenSources[fingerprint] = struct{}{}
			normalized, err := legacy.normalizeRecord(record, fingerprint, acquiredAt)
			if err != nil {
				report.RejectedRecordCount++
				continue
			}
			if _, exists := seenCredentials[normalized.DedupeKey]; exists {
				report.DuplicateCredentialCount++
				continue
			}
			seenCredentials[normalized.DedupeKey] = struct{}{}
			credentialsOut = append(credentialsOut, normalized)
			report.ImportedCount++
		}
	}
	sort.Strings(report.RecordHashes)
	report.RejectedFields = sortedSet(rejectedFields)
	legacy.seenSources = seenSources
	legacy.seenCredentials = seenCredentials
	return Result{Credentials: credentialsOut, Report: report}, nil
}

func (legacy *Importer) normalizeRecord(
	record map[string]any,
	fingerprint string,
	acquiredAt time.Time,
) (credentials.NormalizedCredential, error) {
	secret := firstRecordText(record, "key", "api_key", "apiKey", "token")
	siteID := firstRecordText(record, "site_id", "siteId", "site")
	apiBaseURL := firstRecordText(record, "api_base_url", "apiBaseUrl", "api_base", "base_url")
	groupID := firstRecordText(record, "group_id", "groupId", "upstream_group", "group")
	groupName := firstRecordText(record, "group_name", "groupName", "upstream_group", "group")
	platform := firstRecordText(record, "platform")
	protocol := credentials.Protocol(firstRecordText(record, "protocol"))
	if protocol == "" {
		protocol = credentials.ProtocolMailRegister
	}
	if groupID == "" {
		groupID = "default"
	}
	if groupName == "" {
		groupName = groupID
	}
	if platform == "" {
		platform = "openai"
	}
	if secret == "" || siteID == "" || apiBaseURL == "" {
		return credentials.NormalizedCredential{}, fmt.Errorf("legacy key, site, and API base URL are required")
	}
	secretRef, err := legacy.materializeSecret(secret)
	if err != nil {
		return credentials.NormalizedCredential{}, err
	}
	output := map[string]any{
		"kind":      "site-key-candidate",
		"siteId":    siteID,
		"groupId":   groupID,
		"secretRef": secretRef,
		"models":    recordModels(record),
	}
	if balance, ok := recordBalance(record); ok {
		output["balance"] = balance
	}
	result := map[string]any{"status": "succeeded", "outputs": []any{output}}
	idSuffix := fingerprint[:24]
	normalized, err := credentials.NormalizeWorkerResult(result, credentials.NormalizeOptions{
		Protocol:          protocol,
		JobID:             "job-import-" + idSuffix,
		AttemptID:         "attempt-import-" + idSuffix,
		ProfileRevisionID: legacy.profileRevision,
		SourceIdentityRef: "identity-import-" + idSuffix,
		SiteVersion:       legacy.siteVersion,
		ConnectorVersions: map[string]string{"legacy-importer": "1.0.0"},
		APIBaseURL:        apiBaseURL,
		Platform:          platform,
		ProtocolHints:     protocolHints(platform),
		GroupNames:        map[string]string{groupID: groupName},
		BalanceCurrency:   firstNonemptyRecord(firstRecordText(record, "balance_currency", "currency"), "USD"),
		AcquiredAt:        acquiredAt,
	})
	if err != nil {
		return credentials.NormalizedCredential{}, err
	}
	if len(normalized) != 1 {
		return credentials.NormalizedCredential{}, fmt.Errorf("legacy record normalized to an unexpected count")
	}
	return normalized[0], nil
}

func (legacy *Importer) materializeSecret(value string) (string, error) {
	secret := []byte(strings.TrimSpace(value))
	if len(secret) == 0 {
		return "", fmt.Errorf("legacy credential secret is empty")
	}
	digest := sha256.Sum256(secret)
	hash := hex.EncodeToString(digest[:])
	path := filepath.Join(legacy.secretDirectory, "legacy-"+hash+".secret")
	content := append(append([]byte(nil), secret...), '\n')
	if existing, err := os.ReadFile(path); err == nil {
		if !bytes.Equal(existing, content) {
			return "", fmt.Errorf("legacy secret hash conflicts with existing content")
		}
		if err := os.Chmod(path, 0o600); err != nil {
			return "", fmt.Errorf("restrict existing legacy secret: %w", err)
		}
	} else if errors.Is(err, os.ErrNotExist) {
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return "", fmt.Errorf("create legacy secret: %w", err)
		}
		if _, err := file.Write(content); err != nil {
			_ = file.Close()
			return "", fmt.Errorf("write legacy secret: %w", err)
		}
		if err := file.Sync(); err != nil {
			_ = file.Close()
			return "", fmt.Errorf("sync legacy secret: %w", err)
		}
		if err := file.Close(); err != nil {
			return "", fmt.Errorf("close legacy secret: %w", err)
		}
	} else {
		return "", fmt.Errorf("inspect legacy secret: %w", err)
	}
	return (&url.URL{Scheme: "file", Path: path}).String(), nil
}

func readLegacyFile(path string) ([]map[string]any, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("inspect legacy import source: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > maxLegacyFileBytes {
		return nil, fmt.Errorf("legacy import source must be a bounded regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open legacy import source: %w", err)
	}
	defer file.Close()
	switch strings.ToLower(filepath.Ext(path)) {
	case ".jsonl", ".ndjson":
		return readJSONL(file)
	case ".json":
		return readJSON(file)
	case ".csv":
		return readCSV(file)
	default:
		return nil, fmt.Errorf("unsupported legacy import format")
	}
}

func sourceFingerprint(record map[string]any) (string, error) {
	encoded, err := json.Marshal(record)
	if err != nil {
		return "", fmt.Errorf("encode legacy source fingerprint: %w", err)
	}
	digest := sha256.Sum256(append([]byte("keypool.legacy-source/v1\x00"), encoded...))
	return hex.EncodeToString(digest[:]), nil
}

func recordModels(record map[string]any) []any {
	for _, name := range []string{"models", "available_models", "upstream_models"} {
		switch value := record[name].(type) {
		case []any:
			return append([]any(nil), value...)
		case []string:
			result := make([]any, len(value))
			for index, model := range value {
				result[index] = model
			}
			return result
		case string:
			return splitList(value)
		}
	}
	return []any{}
}

func recordBalance(record map[string]any) (float64, bool) {
	for _, name := range []string{"balance", "quota", "remaining_balance"} {
		value, exists := record[name]
		if !exists {
			continue
		}
		switch typed := value.(type) {
		case float64:
			return typed, true
		case string:
			parsed, err := strconv.ParseFloat(strings.TrimSpace(typed), 64)
			return parsed, err == nil
		}
	}
	return 0, false
}

func firstRecordText(record map[string]any, names ...string) string {
	for _, name := range names {
		if value, exists := record[name]; exists {
			switch typed := value.(type) {
			case string:
				if trimmed := strings.TrimSpace(typed); trimmed != "" {
					return trimmed
				}
			case json.Number:
				return typed.String()
			case float64:
				return strconv.FormatFloat(typed, 'f', -1, 64)
			}
		}
	}
	return ""
}

func protocolHints(platform string) []string {
	switch platform {
	case "anthropic":
		return []string{"anthropic-native"}
	case "gemini":
		return []string{"gemini-native"}
	default:
		return []string{"openai-compatible"}
	}
}

func ensureSecretDirectory(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(path, 0o700); err != nil {
			return fmt.Errorf("create legacy secret directory: %w", err)
		}
		info, err = os.Lstat(path)
	}
	if err != nil {
		return fmt.Errorf("inspect legacy secret directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("legacy secret path must be a directory without symlinks")
	}
	if err := os.Chmod(path, 0o700); err != nil {
		return fmt.Errorf("restrict legacy secret directory: %w", err)
	}
	return nil
}

func nonemptyValue(value any) bool {
	switch typed := value.(type) {
	case nil:
		return false
	case string:
		return strings.TrimSpace(typed) != ""
	case []any:
		return len(typed) > 0
	case map[string]any:
		return len(typed) > 0
	default:
		return true
	}
}

func rejectedLegacyField(name string) bool {
	normalized := strings.ToLower(name)
	for _, rejected := range rejectedLegacyFields {
		if normalized == rejected {
			return true
		}
	}
	return false
}

func stringSet(values []string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value != "" {
			set[value] = struct{}{}
		}
	}
	return set
}

func cloneStringSet(source map[string]struct{}) map[string]struct{} {
	clone := make(map[string]struct{}, len(source))
	for value := range source {
		clone[value] = struct{}{}
	}
	return clone
}

func sortedSet(values map[string]struct{}) []string {
	result := make([]string, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

func firstNonemptyRecord(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
