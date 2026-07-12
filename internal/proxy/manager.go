package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func NewManager(databaseHandle *sql.DB, options ManagerOptions) (*Manager, error) {
	if databaseHandle == nil || options.Resolver == nil || !filepath.IsAbs(options.SecretRoot) {
		return nil, fmt.Errorf("proxy database, resolver, and absolute secret root are required")
	}
	if _, err := secrets.ParseReference("file://" + options.SecretRoot); err != nil {
		return nil, fmt.Errorf("proxy secret root cannot form a file reference: %w", err)
	}
	if err := os.MkdirAll(options.SecretRoot, 0o700); err != nil {
		return nil, fmt.Errorf("create proxy secret root: %w", err)
	}
	info, err := os.Lstat(options.SecretRoot)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, fmt.Errorf("proxy secret root must be an owner-only non-symlink directory")
	}
	if err := os.Chmod(options.SecretRoot, 0o700); err != nil {
		return nil, fmt.Errorf("restrict proxy secret root: %w", err)
	}
	info, err = os.Lstat(options.SecretRoot)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() || info.Mode().Perm() != 0o700 {
		return nil, fmt.Errorf("proxy secret root must be an owner-only non-symlink directory")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	return &Manager{
		database: databaseHandle, now: now, resolver: options.Resolver,
		httpClient: httpClient, secretRoot: options.SecretRoot,
	}, nil
}

func (manager *Manager) Acquire(ctx context.Context, input AcquireInput) (*Binding, error) {
	if manager == nil || ctx == nil || ctx.Err() != nil || !validAcquireIdentity(input) {
		return nil, ErrInvalidConfiguration
	}
	tags, err := normalizeIdentifiers(input.RequiredTags, tagPattern, 16)
	if err != nil {
		return nil, ErrInvalidConfiguration
	}
	input.RequiredTags = tags
	if input.Policy == PolicyDirect {
		if input.ProviderID != "" || input.AffinityResourceID != "" || len(tags) != 0 {
			return nil, ErrInvalidConfiguration
		}
		return &Binding{Policy: PolicyDirect, Direct: true}, nil
	}
	if input.Policy != PolicyOptional && input.Policy != PolicyRequired {
		return nil, ErrInvalidConfiguration
	}
	selection, selected, err := decodeProviderSelection(input.ResolvedConfigJSON)
	if err != nil {
		return nil, err
	}
	if !selected {
		if input.ProviderID != "" || len(tags) != 0 {
			return nil, ErrInvalidConfiguration
		}
		if input.Policy == PolicyOptional {
			return &Binding{Policy: PolicyDirect, Direct: true}, nil
		}
		return nil, ErrInvalidConfiguration
	}
	if !identifierPattern.MatchString(input.ProviderID) || input.ProviderID != selection.connectorID {
		return nil, ErrInvalidConfiguration
	}
	if input.AffinityResourceID != "" && !identifierPattern.MatchString(input.AffinityResourceID) {
		return nil, ErrInvalidConfiguration
	}
	if err := manager.materialize(ctx, input, selection); err != nil {
		if input.Policy == PolicyOptional && errors.Is(err, ErrProviderUnavailable) {
			return &Binding{Policy: PolicyDirect, Direct: true, Fallback: true}, nil
		}
		return nil, err
	}
	record, err := manager.lease(ctx, input, selection)
	if err != nil {
		if input.Policy == PolicyOptional && (errors.Is(err, ErrNoUsableProxy) || errors.Is(err, ErrProviderUnavailable)) {
			return &Binding{Policy: PolicyDirect, Direct: true, Fallback: true}, nil
		}
		return nil, err
	}
	reference, err := secrets.ParseReference(record.materialRef)
	if err != nil {
		_ = manager.releaseRecord(context.WithoutCancel(ctx), record, input.AttemptID, Outcome{
			Kind: OutcomeNeutral, ReasonCode: "invalid_reference",
		})
		return nil, ErrInvalidConfiguration
	}
	value, err := manager.resolver.Resolve(ctx, reference)
	if err != nil || !validProxyURL(value) {
		secrets.Wipe(value)
		_ = manager.releaseRecord(context.WithoutCancel(ctx), record, input.AttemptID, Outcome{
			Kind: OutcomeNeutral, ReasonCode: "resolve_failed",
		})
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrInvalidConfiguration
	}
	return &Binding{
		Policy: input.Policy, ProviderID: record.providerID, ProviderKind: record.providerKind,
		ResourceID: record.resourceID, Lease: record.lease, LeaseSlot: record.leaseSlot,
		URL: value,
	}, nil
}

func (manager *Manager) materialize(
	ctx context.Context,
	input AcquireInput,
	selection providerSelection,
) error {
	if selection.kind != "extraction-api" {
		return manager.materializeFixed(ctx, input, selection)
	}
	if selection.extraction == nil {
		return ErrInvalidConfiguration
	}
	ready, err := manager.extractionCacheReady(ctx, selection)
	if err != nil {
		return err
	}
	if ready {
		return nil
	}
	items, err := manager.fetchExtraction(ctx, selection)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrProviderUnavailable
	}
	defer func() {
		for index := range items {
			secrets.Wipe(items[index].value)
		}
	}()
	return manager.persistExtraction(ctx, input, selection, items)
}

func (manager *Manager) extractionCacheReady(ctx context.Context, selection providerSelection) (bool, error) {
	if selection.extraction == nil {
		return false, ErrInvalidConfiguration
	}
	now := manager.now().UTC().Format(time.RFC3339Nano)
	var cacheUntil sql.NullString
	var count int
	err := manager.database.QueryRowContext(ctx, `
		SELECT cache_until FROM proxy_providers WHERE provider_key = ?`, selection.providerKey,
	).Scan(&cacheUntil)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect extraction proxy cache: %w", err)
	}
	if !cacheUntil.Valid || cacheUntil.String == "" || !timeAfter(cacheUntil.String, now) {
		return false, nil
	}
	if err := manager.database.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM proxy_inventory AS inventory
		JOIN resources AS resource ON resource.id = inventory.resource_id
		WHERE inventory.provider_key = ? AND resource.material_ref IS NOT NULL
		  AND (inventory.expires_at IS NULL OR julianday(inventory.expires_at) > julianday(?))`,
		selection.providerKey, now,
	).Scan(&count); err != nil {
		return false, fmt.Errorf("count extraction proxy cache: %w", err)
	}
	return count > 0, nil
}

func timeAfter(left, right string) bool {
	leftTime, leftErr := time.Parse(time.RFC3339Nano, left)
	rightTime, rightErr := time.Parse(time.RFC3339Nano, right)
	return leftErr == nil && rightErr == nil && leftTime.After(rightTime)
}

type fetchedExtractionItem struct {
	configuredID string
	value        []byte
}

func (manager *Manager) fetchExtraction(
	ctx context.Context,
	selection providerSelection,
) ([]fetchedExtractionItem, error) {
	config := selection.extraction
	requestContext, cancel := context.WithTimeout(ctx, config.Timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestContext, http.MethodGet, config.Endpoint, nil)
	if err != nil {
		return nil, ErrInvalidConfiguration
	}
	var auth []byte
	if config.AuthRef != nil {
		auth, err = manager.resolver.Resolve(requestContext, *config.AuthRef)
		if err != nil {
			return nil, err
		}
		defer secrets.Wipe(auth)
		if len(auth) > 4096 || !utf8.Valid(auth) || bytes.IndexFunc(auth, func(character rune) bool {
			return character < 0x20 || character == 0x7f
		}) >= 0 {
			return nil, ErrInvalidConfiguration
		}
		request.Header.Set("Authorization", "Bearer "+string(auth))
	}
	client := *manager.httpClient
	client.Timeout = config.Timeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, ErrProviderUnavailable
	}
	payload, err := io.ReadAll(io.LimitReader(response.Body, config.MaxResponseBytes+1))
	if err != nil || int64(len(payload)) > config.MaxResponseBytes {
		return nil, ErrProviderUnavailable
	}
	defer secrets.Wipe(payload)
	return decodeExtractionPayload(payload)
}

func (manager *Manager) Release(ctx context.Context, binding *Binding, outcome Outcome) error {
	if manager == nil || ctx == nil || binding == nil {
		return ErrInvalidConfiguration
	}
	binding.mutex.Lock()
	defer binding.mutex.Unlock()
	if binding.released {
		return nil
	}
	defer secrets.Wipe(binding.URL)
	if binding.Direct {
		binding.released = true
		return nil
	}
	if !validOutcome(outcome) || binding.Lease.ID == "" || binding.Lease.OwnerAttemptID == "" {
		return ErrInvalidConfiguration
	}
	record := leaseRecord{
		lease: binding.Lease, leaseSlot: binding.LeaseSlot, providerID: binding.ProviderID,
		providerKind: binding.ProviderKind, resourceID: binding.ResourceID,
	}
	if err := manager.releaseRecord(ctx, record, binding.Lease.OwnerAttemptID, outcome); err != nil {
		return err
	}
	binding.released = true
	if binding.ProviderKind == "extraction-api" {
		manager.extractionMutex.Lock()
		_ = manager.cleanupStaleExtractionSecrets(context.WithoutCancel(ctx))
		manager.extractionMutex.Unlock()
	}
	return nil
}

func validProxyURL(value []byte) bool {
	if len(value) == 0 || len(value) > 4096 || !utf8.Valid(value) ||
		bytes.IndexFunc(value, func(character rune) bool { return character < 0x20 || character == 0x7f }) >= 0 {
		return false
	}
	parsed, err := url.Parse(string(value))
	return err == nil && parsed.Host != "" && parsed.Hostname() != "" && parsed.RawQuery == "" &&
		parsed.Fragment == "" && (parsed.Path == "" || parsed.Path == "/") &&
		(parsed.Scheme == "http" || parsed.Scheme == "https" || parsed.Scheme == "socks5")
}

func validOutcome(outcome Outcome) bool {
	if outcome.ReasonCode == "" || !tagPattern.MatchString(outcome.ReasonCode) {
		return false
	}
	return outcome.Kind == OutcomeNeutral || outcome.Kind == OutcomeSuccess || outcome.Kind == OutcomeFailure
}

func leaseID(input AcquireInput, now string) string {
	digest := sha256.Sum256([]byte(input.AttemptID + "\x00" + now + "\x00proxy"))
	return "lease-" + hex.EncodeToString(digest[:])
}

func metadataJSON(input AcquireInput, selection providerSelection) string {
	encoded, _ := json.Marshal(map[string]any{
		"providerId": selection.connectorID, "purpose": "proxy-runtime", "siteId": input.SiteID,
		"tags": input.RequiredTags,
	})
	return string(encoded)
}

func isBusy(err error) bool {
	if err == nil {
		return false
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "sqlite_busy") || strings.Contains(text, "database is locked")
}

func withWriteRetry(ctx context.Context, operation func() error) error {
	var err error
	for attempt := 0; attempt < 32; attempt++ {
		err = operation()
		if err == nil || !isBusy(err) {
			return err
		}
		delay := time.Millisecond << min(attempt, 4)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return err
}

func min(left, right int) int {
	if left < right {
		return left
	}
	return right
}

var _ = database.WithTx
var _ = jobs.Lease{}
