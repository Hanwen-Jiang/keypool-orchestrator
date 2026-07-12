package proxy

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
)

func (manager *Manager) materializeFixed(
	ctx context.Context,
	input AcquireInput,
	selection providerSelection,
) error {
	now := manager.now().UTC().Format(time.RFC3339Nano)
	return withWriteRetry(ctx, func() error {
		return database.WithTx(ctx, manager.database, func(transaction database.Tx) error {
			var provenance int
			if err := transaction.QueryRowContext(ctx, `
				SELECT COUNT(*)
				FROM attempts AS attempt
				JOIN jobs AS job ON job.id = attempt.job_id
				WHERE attempt.id = ? AND attempt.job_id = ? AND job.profile_revision_id = ?`,
				input.AttemptID, input.JobID, input.ProfileRevisionID,
			).Scan(&provenance); err != nil || provenance != 1 {
				return ErrInvalidConfiguration
			}
			if _, err := transaction.ExecContext(ctx, `
				INSERT INTO proxy_providers
					(provider_key, connector_id, provider_kind, config_sha256, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT(provider_key) DO NOTHING`,
				selection.providerKey, selection.connectorID, selection.kind, selection.configHash, now, now,
			); err != nil {
				return fmt.Errorf("persist proxy provider: %w", err)
			}
			var connectorID, kind, configHash string
			if err := transaction.QueryRowContext(ctx, `
				SELECT connector_id, provider_kind, config_sha256
				FROM proxy_providers WHERE provider_key = ?`, selection.providerKey,
			).Scan(&connectorID, &kind, &configHash); err != nil ||
				connectorID != selection.connectorID || kind != selection.kind || configHash != selection.configHash {
				return ErrInvalidConfiguration
			}
			for _, item := range selection.items {
				tagsJSON, _ := json.Marshal(item.tags)
				sitesJSON, _ := json.Marshal(item.siteIDs)
				dataJSON, _ := json.Marshal(map[string]any{
					"capacity": item.capacity, "configuredId": item.configuredID,
					"providerId": selection.connectorID, "providerKind": selection.kind,
					"siteIds": item.siteIDs, "tags": item.tags,
				})
				if _, err := transaction.ExecContext(ctx, `
					INSERT INTO resources
						(id, resource_type, state, data_json, material_ref, source_job_id,
						 source_attempt_id, profile_revision_id, created_at, updated_at)
					VALUES (?, 'proxy', 'active', ?, ?, ?, ?, ?, ?, ?)
					ON CONFLICT(id) DO NOTHING`,
					item.resourceID, string(dataJSON), item.secretRef.String(), input.JobID,
					input.AttemptID, input.ProfileRevisionID, now, now,
				); err != nil {
					return fmt.Errorf("persist proxy resource: %w", err)
				}
				if _, err := transaction.ExecContext(ctx, `
					INSERT INTO proxy_inventory
						(resource_id, provider_key, configured_id, tags_json, site_ids_json,
						 capacity, expires_at, created_at, updated_at)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
					ON CONFLICT(resource_id) DO NOTHING`,
					item.resourceID, selection.providerKey, item.configuredID, string(tagsJSON),
					string(sitesJSON), item.capacity, nullable(item.expiresAt), now, now,
				); err != nil {
					return fmt.Errorf("persist proxy inventory: %w", err)
				}
				var storedProvider, storedConfigured, storedTags, storedSites, storedRef string
				var storedCapacity int
				if err := transaction.QueryRowContext(ctx, `
					SELECT inventory.provider_key, inventory.configured_id, inventory.tags_json,
					       inventory.site_ids_json, inventory.capacity, resource.material_ref
					FROM proxy_inventory AS inventory
					JOIN resources AS resource ON resource.id = inventory.resource_id
					WHERE inventory.resource_id = ?`, item.resourceID,
				).Scan(&storedProvider, &storedConfigured, &storedTags, &storedSites,
					&storedCapacity, &storedRef); err != nil || storedProvider != selection.providerKey ||
					storedConfigured != item.configuredID || storedTags != string(tagsJSON) ||
					storedSites != string(sitesJSON) || storedCapacity != item.capacity ||
					storedRef != item.secretRef.String() {
					return ErrInvalidConfiguration
				}
			}
			return nil
		})
	})
}

func (manager *Manager) lease(
	ctx context.Context,
	input AcquireInput,
	selection providerSelection,
) (leaseRecord, error) {
	nowTime := manager.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	expiresAt := nowTime.Add(input.TTL).Format(time.RFC3339Nano)
	tagsJSON, _ := json.Marshal(input.RequiredTags)
	leaseIdentifier := leaseID(input, now)
	metadata := metadataJSON(input, selection)
	var acquired leaseRecord
	err := withWriteRetry(ctx, func() error {
		return database.WithTx(ctx, manager.database, func(transaction database.Tx) error {
			if _, err := transaction.ExecContext(ctx, `
				UPDATE resource_leases
				SET released_at = ?, release_reason = 'expired', updated_at = ?
				WHERE resource_type = 'proxy' AND released_at IS NULL
				  AND julianday(expires_at) <= julianday(?)`, now, now, now); err != nil {
				return fmt.Errorf("reclaim expired proxy leases: %w", err)
			}
			existing, err := loadOwnedProxyLease(ctx, transaction, input, selection, now)
			if err != nil {
				return err
			}
			if existing.lease.ID != "" {
				acquired = existing
				return nil
			}
			row := transaction.QueryRowContext(ctx, `
				WITH RECURSIVE slots(slot) AS (
					SELECT 0
					UNION ALL SELECT slot + 1 FROM slots WHERE slot + 1 < 256
				), candidate AS (
					SELECT inventory.resource_id, slots.slot
					FROM proxy_inventory AS inventory
					JOIN resources AS resource ON resource.id = inventory.resource_id
					JOIN slots ON slots.slot < inventory.capacity
					WHERE inventory.provider_key = ?
					  AND (? = '' OR inventory.resource_id = ?)
					  AND resource.resource_type = 'proxy'
					  AND resource.state = 'active'
					  AND resource.quarantined_at IS NULL
					  AND resource.released_at IS NULL
					  AND (inventory.expires_at IS NULL OR julianday(inventory.expires_at) > julianday(?))
					  AND (inventory.cooldown_until IS NULL OR julianday(inventory.cooldown_until) <= julianday(?))
					  AND (json_array_length(inventory.site_ids_json) = 0 OR EXISTS (
						SELECT 1 FROM json_each(inventory.site_ids_json) WHERE value = ?
					  ))
					  AND NOT EXISTS (
						SELECT 1 FROM json_each(?) AS required
						WHERE NOT EXISTS (
							SELECT 1 FROM json_each(inventory.tags_json) AS available
							WHERE available.value = required.value
						)
					  )
					  AND NOT EXISTS (
						SELECT 1 FROM resource_leases AS lease
						WHERE lease.resource_type = 'proxy'
						  AND lease.resource_id = inventory.resource_id
						  AND lease.lease_slot = slots.slot
						  AND lease.released_at IS NULL
					  )
					ORDER BY inventory.failure_streak,
					  CAST(inventory.success_count + 1 AS REAL) /
					    CAST(inventory.success_count + inventory.failure_count + 2 AS REAL) DESC,
					  COALESCE(inventory.last_leased_at, ''), inventory.resource_id, slots.slot
					LIMIT 1
				)
				INSERT INTO resource_leases
					(id, resource_type, resource_id, owner_job_id, owner_attempt_id,
					 expires_at, metadata_json, created_at, updated_at, lease_slot)
				SELECT ?, 'proxy', resource_id, ?, ?, ?, ?, ?, ?, slot FROM candidate
				RETURNING resource_id, lease_slot`,
				selection.providerKey, input.AffinityResourceID, input.AffinityResourceID,
				now, now, input.SiteID, string(tagsJSON), leaseIdentifier, input.JobID,
				input.AttemptID, expiresAt, metadata, now, now,
			)
			var resourceID string
			var slot int
			if err := row.Scan(&resourceID, &slot); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return ErrNoUsableProxy
				}
				return fmt.Errorf("insert proxy lease: %w", err)
			}
			if _, err := transaction.ExecContext(ctx, `
				UPDATE proxy_inventory SET last_leased_at = ?, updated_at = ? WHERE resource_id = ?`,
				now, now, resourceID); err != nil {
				return fmt.Errorf("update proxy selection state: %w", err)
			}
			loaded, err := loadProxyLease(ctx, transaction, leaseIdentifier)
			if err != nil {
				return err
			}
			acquired = loaded
			return nil
		})
	})
	if err != nil {
		return leaseRecord{}, err
	}
	return acquired, nil
}

func loadOwnedProxyLease(
	ctx context.Context,
	queryer database.Tx,
	input AcquireInput,
	selection providerSelection,
	now string,
) (leaseRecord, error) {
	row := queryer.QueryRowContext(ctx, `
		SELECT lease.id, lease.resource_type, lease.resource_id, lease.owner_job_id,
		       lease.owner_attempt_id, lease.expires_at, lease.metadata_json,
		       lease.created_at, lease.updated_at, lease.lease_slot,
		       provider.connector_id, provider.provider_kind, resource.material_ref
		FROM resource_leases AS lease
		JOIN proxy_inventory AS inventory ON inventory.resource_id = lease.resource_id
		JOIN proxy_providers AS provider ON provider.provider_key = inventory.provider_key
		JOIN resources AS resource ON resource.id = inventory.resource_id
		WHERE lease.resource_type = 'proxy' AND lease.owner_job_id = ?
		  AND lease.owner_attempt_id = ? AND lease.released_at IS NULL
		  AND julianday(lease.expires_at) > julianday(?)
		  AND inventory.provider_key = ?
		  AND (? = '' OR inventory.resource_id = ?)`,
		input.JobID, input.AttemptID, now, selection.providerKey,
		input.AffinityResourceID, input.AffinityResourceID,
	)
	record, err := scanLeaseRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return leaseRecord{}, nil
	}
	return record, err
}

func loadProxyLease(ctx context.Context, queryer database.Tx, leaseID string) (leaseRecord, error) {
	return scanLeaseRecord(queryer.QueryRowContext(ctx, `
		SELECT lease.id, lease.resource_type, lease.resource_id, lease.owner_job_id,
		       lease.owner_attempt_id, lease.expires_at, lease.metadata_json,
		       lease.created_at, lease.updated_at, lease.lease_slot,
		       provider.connector_id, provider.provider_kind, resource.material_ref
		FROM resource_leases AS lease
		JOIN proxy_inventory AS inventory ON inventory.resource_id = lease.resource_id
		JOIN proxy_providers AS provider ON provider.provider_key = inventory.provider_key
		JOIN resources AS resource ON resource.id = inventory.resource_id
		WHERE lease.id = ?`, leaseID))
}

type rowScanner interface {
	Scan(...any) error
}

func scanLeaseRecord(row rowScanner) (leaseRecord, error) {
	var record leaseRecord
	if err := row.Scan(
		&record.lease.ID, &record.lease.ResourceType, &record.lease.ResourceID,
		&record.lease.OwnerJobID, &record.lease.OwnerAttemptID, &record.lease.ExpiresAt,
		&record.lease.MetadataJSON, &record.lease.CreatedAt, &record.lease.UpdatedAt,
		&record.leaseSlot, &record.providerID, &record.providerKind, &record.materialRef,
	); err != nil {
		return leaseRecord{}, err
	}
	record.resourceID = record.lease.ResourceID
	return record, nil
}

func (manager *Manager) releaseRecord(
	ctx context.Context,
	record leaseRecord,
	ownerAttemptID string,
	outcome Outcome,
) error {
	if !validOutcome(outcome) {
		return ErrInvalidConfiguration
	}
	nowTime := manager.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	return withWriteRetry(ctx, func() error {
		return database.WithTx(ctx, manager.database, func(transaction database.Tx) error {
			var storedOwner, releasedAt string
			var released sql.NullString
			if err := transaction.QueryRowContext(ctx, `
				SELECT owner_attempt_id, released_at FROM resource_leases WHERE id = ?`, record.lease.ID,
			).Scan(&storedOwner, &released); err != nil || storedOwner != ownerAttemptID {
				return ErrInvalidConfiguration
			}
			releasedAt = released.String
			if releasedAt != "" {
				return nil
			}
			if outcome.ProxyAttributable && record.providerID != "" {
				switch outcome.Kind {
				case OutcomeSuccess:
					if _, err := transaction.ExecContext(ctx, `
						UPDATE proxy_inventory
						SET success_count = success_count + 1, failure_streak = 0,
						    cooldown_until = NULL, last_outcome_at = ?, updated_at = ?
						WHERE resource_id = ?`, now, now, record.resourceID); err != nil {
						return fmt.Errorf("record proxy success: %w", err)
					}
				case OutcomeFailure:
					var streak int
					if err := transaction.QueryRowContext(ctx, `
						SELECT failure_streak FROM proxy_inventory WHERE resource_id = ?`,
						record.resourceID).Scan(&streak); err != nil {
						return fmt.Errorf("load proxy failure streak: %w", err)
					}
					streak++
					seconds := math.Min(1800, 30*math.Pow(2, float64(streak-1)))
					cooldown := nowTime.Add(time.Duration(seconds) * time.Second).Format(time.RFC3339Nano)
					if _, err := transaction.ExecContext(ctx, `
						UPDATE proxy_inventory
						SET failure_count = failure_count + 1, failure_streak = ?,
						    cooldown_until = ?, last_outcome_at = ?, updated_at = ?
						WHERE resource_id = ?`, streak, cooldown, now, now, record.resourceID); err != nil {
						return fmt.Errorf("record proxy failure: %w", err)
					}
				}
			}
			result, err := transaction.ExecContext(ctx, `
				UPDATE resource_leases
				SET released_at = ?, release_reason = ?, updated_at = ?
				WHERE id = ? AND owner_attempt_id = ? AND released_at IS NULL`,
				now, outcome.ReasonCode, now, record.lease.ID, ownerAttemptID,
			)
			if err != nil {
				return fmt.Errorf("release proxy lease: %w", err)
			}
			count, _ := result.RowsAffected()
			if count != 1 {
				return ErrNoUsableProxy
			}
			return nil
		})
	})
}

func nullable(value string) any {
	if value == "" {
		return nil
	}
	return value
}

var _ = jobs.Lease{}
