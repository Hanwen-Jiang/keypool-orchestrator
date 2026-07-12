package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

var extractionSecretNamePattern = regexp.MustCompile(
	`^extract-(proxy-[0-9a-f]{32})-[0-9a-f]{64}\.secret$`,
)

type stagedExtractionSecret struct {
	resourceID string
	path       string
	created    bool
}

func decodeExtractionPayload(payload []byte) ([]fetchedExtractionItem, error) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var wire extractionPayload
	if err := decoder.Decode(&wire); err != nil || len(wire.Proxies) == 0 || len(wire.Proxies) > 256 {
		return nil, ErrProviderUnavailable
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, ErrProviderUnavailable
	}
	seen := make(map[string]struct{}, len(wire.Proxies))
	result := make([]fetchedExtractionItem, 0, len(wire.Proxies))
	for _, item := range wire.Proxies {
		if !identifierPattern.MatchString(item.ID) || !validProxyURL([]byte(item.URL)) {
			return nil, ErrProviderUnavailable
		}
		if _, duplicate := seen[item.ID]; duplicate {
			return nil, ErrProviderUnavailable
		}
		seen[item.ID] = struct{}{}
		result = append(result, fetchedExtractionItem{configuredID: item.ID, value: []byte(item.URL)})
	}
	sort.Slice(result, func(left, right int) bool { return result[left].configuredID < result[right].configuredID })
	return result, nil
}

func (manager *Manager) persistExtraction(
	ctx context.Context,
	input AcquireInput,
	selection providerSelection,
	items []fetchedExtractionItem,
) error {
	if selection.extraction == nil || len(items) == 0 {
		return ErrInvalidConfiguration
	}
	manager.extractionMutex.Lock()
	defer manager.extractionMutex.Unlock()

	nowTime := manager.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	cacheUntil := nowTime.Add(selection.extraction.TTL).Format(time.RFC3339Nano)
	expiresAt := cacheUntil
	staged, err := manager.stageExtractionSecrets(selection, items)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		removeNewExtractionSecrets(staged)
	}()
	err = withWriteRetry(ctx, func() error {
		return database.WithTx(ctx, manager.database, func(transaction database.Tx) error {
			var provenance int
			if err := transaction.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM attempts AS attempt
				JOIN jobs AS job ON job.id = attempt.job_id
				WHERE attempt.id = ? AND attempt.job_id = ? AND job.profile_revision_id = ?`,
				input.AttemptID, input.JobID, input.ProfileRevisionID,
			).Scan(&provenance); err != nil || provenance != 1 {
				if err != nil {
					return fmt.Errorf("verify extraction proxy provenance: %w", err)
				}
				return ErrInvalidConfiguration
			}
			if _, err := transaction.ExecContext(ctx, `
				INSERT INTO proxy_providers
					(provider_key, connector_id, provider_kind, config_sha256, cache_until, created_at, updated_at)
				VALUES (?, ?, 'extraction-api', ?, ?, ?, ?)
				ON CONFLICT(provider_key) DO UPDATE SET cache_until = excluded.cache_until, updated_at = excluded.updated_at
				WHERE proxy_providers.connector_id = excluded.connector_id
				  AND proxy_providers.provider_kind = excluded.provider_kind
				  AND proxy_providers.config_sha256 = excluded.config_sha256`,
				selection.providerKey, selection.connectorID, selection.configHash, cacheUntil, now, now,
			); err != nil {
				return fmt.Errorf("persist extraction provider: %w", err)
			}
			var storedHash string
			if err := transaction.QueryRowContext(ctx, `SELECT config_sha256 FROM proxy_providers WHERE provider_key = ?`, selection.providerKey).Scan(&storedHash); err != nil || storedHash != selection.configHash {
				if err != nil {
					return fmt.Errorf("load persisted extraction provider: %w", err)
				}
				return ErrInvalidConfiguration
			}
			tagsJSON, _ := json.Marshal(selection.extraction.Tags)
			sitesJSON, _ := json.Marshal(selection.extraction.SiteIDs)
			for index, item := range items {
				resourceID := staged[index].resourceID
				materialRef := "file://" + staged[index].path
				dataJSON, _ := json.Marshal(map[string]any{
					"capacity": selection.extraction.Capacity, "configuredId": item.configuredID,
					"providerId": selection.connectorID, "providerKind": "extraction-api",
					"siteIds": selection.extraction.SiteIDs, "tags": selection.extraction.Tags,
				})
				if _, err := transaction.ExecContext(ctx, `
					INSERT INTO resources
						(id, resource_type, state, data_json, material_ref, source_job_id,
						 source_attempt_id, profile_revision_id, created_at, updated_at)
					VALUES (?, 'proxy', 'active', ?, ?, ?, ?, ?, ?, ?)
					ON CONFLICT(id) DO UPDATE SET
						state = 'active', data_json = excluded.data_json, material_ref = excluded.material_ref,
						updated_at = excluded.updated_at
					WHERE resources.resource_type = 'proxy' AND resources.released_at IS NULL`,
					resourceID, string(dataJSON), materialRef, input.JobID, input.AttemptID,
					input.ProfileRevisionID, now, now,
				); err != nil {
					return fmt.Errorf("persist extracted resource: %w", err)
				}
				result, err := transaction.ExecContext(ctx, `
					INSERT INTO proxy_inventory
						(resource_id, provider_key, configured_id, tags_json, site_ids_json,
						 capacity, expires_at, created_at, updated_at)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
					ON CONFLICT(resource_id) DO UPDATE SET
						provider_key = excluded.provider_key, configured_id = excluded.configured_id,
						tags_json = excluded.tags_json, site_ids_json = excluded.site_ids_json,
						capacity = excluded.capacity, expires_at = excluded.expires_at, updated_at = excluded.updated_at`,
					resourceID, selection.providerKey, item.configuredID, string(tagsJSON), string(sitesJSON),
					selection.extraction.Capacity, expiresAt, now, now,
				)
				if err != nil {
					return fmt.Errorf("persist extracted inventory: %w", err)
				}
				if affected, err := result.RowsAffected(); err != nil || affected != 1 {
					if err != nil {
						return fmt.Errorf("count extracted inventory update: %w", err)
					}
					return fmt.Errorf("extracted inventory update affected %d rows", affected)
				}
			}
			return nil
		})
	})
	if err != nil {
		return err
	}
	committed = true
	_ = manager.cleanupStaleExtractionSecrets(context.WithoutCancel(ctx))
	return nil
}

func (manager *Manager) stageExtractionSecrets(
	selection providerSelection,
	items []fetchedExtractionItem,
) ([]stagedExtractionSecret, error) {
	if !identifierPattern.MatchString(selection.providerKey) {
		return nil, ErrInvalidConfiguration
	}
	staged := make([]stagedExtractionSecret, 0, len(items))
	for _, item := range items {
		if !identifierPattern.MatchString(item.configuredID) || !validProxyURL(item.value) {
			removeNewExtractionSecrets(staged)
			return nil, ErrInvalidConfiguration
		}
		resourceID := extractionResourceID(selection.providerKey, item.configuredID)
		valueDigest := sha256.Sum256(item.value)
		name := "extract-" + resourceID + "-" + hex.EncodeToString(valueDigest[:]) + ".secret"
		path := filepath.Join(manager.secretRoot, name)
		if filepath.Dir(path) != manager.secretRoot {
			removeNewExtractionSecrets(staged)
			return nil, ErrInvalidConfiguration
		}
		created, err := writeOwnerOnlySecret(path, item.value)
		if err != nil {
			removeNewExtractionSecrets(staged)
			return nil, err
		}
		staged = append(staged, stagedExtractionSecret{
			resourceID: resourceID,
			path:       path,
			created:    created,
		})
	}
	return staged, nil
}

func extractionResourceID(providerKey, configuredID string) string {
	digest := sha256.Sum256([]byte(providerKey + "\x00" + configuredID))
	return "proxy-" + hex.EncodeToString(digest[:16])
}

func writeOwnerOnlySecret(path string, value []byte) (bool, error) {
	if len(value) == 0 || !validProxyURL(value) {
		return false, ErrInvalidConfiguration
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		if err := validateExistingOwnerOnlySecret(path, value); err != nil {
			return false, err
		}
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("stage extracted proxy secret: %w", err)
	}
	remove := true
	defer func() {
		if remove {
			_ = os.Remove(path)
		}
	}()
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return false, fmt.Errorf("restrict extracted proxy secret: %w", err)
	}
	_, writeErr := file.Write(value)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil || syncErr != nil || closeErr != nil {
		return false, fmt.Errorf("write extracted proxy secret")
	}
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return false, ErrInvalidConfiguration
	}
	remove = false
	return true, nil
}

func validateExistingOwnerOnlySecret(path string, value []byte) error {
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() ||
		info.Mode().Perm() != 0o600 || info.Size() != int64(len(value)) {
		return ErrInvalidConfiguration
	}
	existing, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read staged proxy secret: %w", err)
	}
	defer secrets.Wipe(existing)
	if !bytes.Equal(existing, value) {
		return ErrInvalidConfiguration
	}
	return nil
}

func removeNewExtractionSecrets(staged []stagedExtractionSecret) {
	for _, item := range staged {
		if item.created {
			_ = os.Remove(item.path)
		}
	}
}

func (manager *Manager) cleanupStaleExtractionSecrets(ctx context.Context) error {
	referenced := make(map[string]struct{})
	rows, err := manager.database.QueryContext(ctx, `
		SELECT material_ref FROM resources WHERE material_ref IS NOT NULL`)
	if err != nil {
		return fmt.Errorf("load proxy material references: %w", err)
	}
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			rows.Close()
			return fmt.Errorf("scan proxy material reference: %w", err)
		}
		reference, err := secrets.ParseReference(raw)
		if err != nil {
			rows.Close()
			return fmt.Errorf("parse persisted material reference: %w", err)
		}
		if reference.Scheme == secrets.SchemeFile {
			path := filepath.Clean(reference.Locator)
			if filepath.Dir(path) == manager.secretRoot {
				referenced[path] = struct{}{}
			}
		}
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close proxy material references: %w", err)
	}

	active := make(map[string]struct{})
	rows, err = manager.database.QueryContext(ctx, `
		SELECT DISTINCT resource_id FROM resource_leases
		WHERE resource_type = 'proxy' AND released_at IS NULL`)
	if err != nil {
		return fmt.Errorf("load active proxy leases: %w", err)
	}
	for rows.Next() {
		var resourceID string
		if err := rows.Scan(&resourceID); err != nil {
			rows.Close()
			return fmt.Errorf("scan active proxy lease: %w", err)
		}
		active[resourceID] = struct{}{}
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close active proxy leases: %w", err)
	}

	entries, err := os.ReadDir(manager.secretRoot)
	if err != nil {
		return fmt.Errorf("read proxy secret root: %w", err)
	}
	for _, entry := range entries {
		matches := extractionSecretNamePattern.FindStringSubmatch(entry.Name())
		if len(matches) != 2 {
			continue
		}
		path := filepath.Join(manager.secretRoot, entry.Name())
		if _, exists := referenced[path]; exists {
			continue
		}
		if _, leased := active[matches[1]]; leased {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("inspect stale proxy secret: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove stale proxy secret: %w", err)
		}
	}
	return nil
}

var _ = time.Second
