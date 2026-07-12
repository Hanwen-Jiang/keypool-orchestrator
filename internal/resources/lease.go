package resources

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
)

var ErrNoUsableResource = errors.New("no usable resource")

func (store *Store) LeaseExact(ctx context.Context, input LeaseExactInput) (LeasedResource, error) {
	if store == nil || store.database == nil || store.now == nil ||
		blank(input.ResourceType) || blank(input.ResourceID) ||
		blank(input.OwnerJobID) || blank(input.OwnerAttemptID) || input.TTL <= 0 {
		return LeasedResource{}, fmt.Errorf("resource identity, owner, and positive lease TTL are required")
	}
	metadata := input.Metadata
	if metadata == nil {
		metadata = map[string]any{}
	}
	metadataBytes, err := json.Marshal(metadata)
	if err != nil {
		return LeasedResource{}, fmt.Errorf("encode exact resource lease metadata: %w", err)
	}
	nowTime := store.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	allowedStates, err := exactAllowedStates(input.AllowedStates)
	if err != nil {
		return LeasedResource{}, err
	}
	var leased LeasedResource
	err = database.WithTx(ctx, store.database, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			UPDATE resource_leases
			SET released_at = ?, release_reason = 'expired', updated_at = ?
			WHERE resource_type = ?
			  AND resource_id = ?
			  AND released_at IS NULL
			  AND julianday(expires_at) <= julianday(?)`,
			now, now, input.ResourceType, input.ResourceID, now,
		); err != nil {
			return fmt.Errorf("reclaim expired exact resource lease: %w", err)
		}

		resource, err := loadResource(ctx, transaction, input.ResourceID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w for exact resource", ErrNoUsableResource)
		}
		if err != nil {
			return err
		}
		if resource.Type != input.ResourceType || !allowedStates[resource.State] ||
			resource.QuarantinedAt != "" || resource.ReleasedAt != "" {
			return fmt.Errorf("%w for exact resource", ErrNoUsableResource)
		}
		existing, err := loadOwnedExactLease(ctx, transaction, input, now)
		if err != nil {
			return err
		}
		if existing.ID != "" {
			leased = LeasedResource{Resource: resource, Lease: existing}
			return nil
		}
		var activeCount int
		if err := transaction.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM resource_leases
			WHERE resource_type = ? AND resource_id = ? AND released_at IS NULL`,
			input.ResourceType, input.ResourceID,
		).Scan(&activeCount); err != nil {
			return fmt.Errorf("inspect exact resource lease availability: %w", err)
		}
		if activeCount != 0 {
			return fmt.Errorf("%w for exact resource", ErrNoUsableResource)
		}

		lease := jobs.Lease{
			ID:             exactResourceLeaseID(input, now),
			ResourceType:   input.ResourceType,
			ResourceID:     input.ResourceID,
			OwnerJobID:     input.OwnerJobID,
			OwnerAttemptID: input.OwnerAttemptID,
			ExpiresAt:      nowTime.Add(input.TTL).Format(time.RFC3339Nano),
			MetadataJSON:   string(metadataBytes),
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO resource_leases
				(id, resource_type, resource_id, owner_job_id, owner_attempt_id,
				 expires_at, metadata_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			lease.ID, lease.ResourceType, lease.ResourceID, lease.OwnerJobID,
			lease.OwnerAttemptID, lease.ExpiresAt, lease.MetadataJSON,
			lease.CreatedAt, lease.UpdatedAt,
		); err != nil {
			return fmt.Errorf("insert exact resource lease: %w", err)
		}
		leased = LeasedResource{Resource: resource, Lease: lease}
		return nil
	})
	if err != nil {
		var activeCount int
		queryErr := store.database.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM resource_leases
			WHERE resource_type = ? AND resource_id = ? AND released_at IS NULL`,
			input.ResourceType, input.ResourceID,
		).Scan(&activeCount)
		if errors.Is(err, ErrNoUsableResource) || (queryErr == nil && activeCount > 0) {
			return LeasedResource{}, fmt.Errorf("%w for exact resource", ErrNoUsableResource)
		}
		return LeasedResource{}, err
	}
	return leased, nil
}

func loadOwnedExactLease(
	ctx context.Context,
	transaction database.Tx,
	input LeaseExactInput,
	now string,
) (jobs.Lease, error) {
	var lease jobs.Lease
	var heartbeatAt, releasedAt, releaseReason, updatedAt sql.NullString
	err := transaction.QueryRowContext(ctx, `
		SELECT lease.id, lease.resource_type, lease.resource_id, lease.owner_job_id,
		       lease.owner_attempt_id, lease.expires_at, lease.heartbeat_at,
		       lease.released_at, lease.release_reason, lease.metadata_json,
		       lease.created_at, lease.updated_at
		FROM resource_leases AS lease
		WHERE lease.resource_type = ?
		  AND lease.resource_id = ?
		  AND lease.owner_job_id = ?
		  AND lease.owner_attempt_id = ?
		  AND lease.released_at IS NULL
		  AND julianday(lease.expires_at) > julianday(?)`,
		input.ResourceType, input.ResourceID, input.OwnerJobID, input.OwnerAttemptID, now,
	).Scan(
		&lease.ID, &lease.ResourceType, &lease.ResourceID, &lease.OwnerJobID,
		&lease.OwnerAttemptID, &lease.ExpiresAt, &heartbeatAt, &releasedAt,
		&releaseReason, &lease.MetadataJSON, &lease.CreatedAt, &updatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return jobs.Lease{}, nil
	}
	if err != nil {
		return jobs.Lease{}, fmt.Errorf("load owned exact resource lease: %w", err)
	}
	lease.HeartbeatAt = heartbeatAt.String
	lease.ReleasedAt = releasedAt.String
	lease.ReleaseReason = releaseReason.String
	lease.UpdatedAt = updatedAt.String
	return lease, nil
}

func exactAllowedStates(configured []string) (map[string]bool, error) {
	if len(configured) == 0 {
		return map[string]bool{"active": true}, nil
	}
	if len(configured) > 4 {
		return nil, fmt.Errorf("exact resource allowed states are invalid")
	}
	states := make(map[string]bool, len(configured))
	for _, state := range configured {
		if blank(state) || len(state) > 64 || states[state] {
			return nil, fmt.Errorf("exact resource allowed states are invalid")
		}
		states[state] = true
	}
	return states, nil
}

func exactResourceLeaseID(input LeaseExactInput, acquiredAt string) string {
	digest := sha256.Sum256([]byte(
		input.ResourceType + "\x00" + input.ResourceID + "\x00" + input.OwnerAttemptID + "\x00" + acquiredAt,
	))
	return fmt.Sprintf("lease-%x", digest[:])
}

func (store *Store) LeaseUsable(ctx context.Context, input LeaseUsableInput) (LeasedResource, error) {
	if blank(input.ResourceType) || blank(input.OwnerJobID) || blank(input.OwnerAttemptID) || input.TTL <= 0 {
		return LeasedResource{}, fmt.Errorf("resource type, owner, and positive lease TTL are required")
	}
	metadata := input.Metadata
	if metadata == nil {
		metadata = map[string]any{}
	}
	metadataBytes, err := json.Marshal(metadata)
	if err != nil {
		return LeasedResource{}, fmt.Errorf("encode resource lease metadata: %w", err)
	}
	nowTime := store.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	var leased LeasedResource
	err = database.WithTx(ctx, store.database, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			UPDATE resource_leases
			SET released_at = ?, release_reason = 'expired', updated_at = ?
			WHERE resource_type = ?
			  AND released_at IS NULL
			  AND julianday(expires_at) <= julianday(?)`,
			now,
			now,
			input.ResourceType,
			now,
		); err != nil {
			return fmt.Errorf("reclaim expired usable resource leases: %w", err)
		}

		resourceID, existing, err := loadOwnedUsableLease(ctx, transaction, input, now)
		if err != nil {
			return err
		}
		if existing.ID != "" {
			resource, err := loadResource(ctx, transaction, resourceID)
			if err != nil {
				return err
			}
			leased = LeasedResource{Resource: resource, Lease: existing}
			return nil
		}

		if err := transaction.QueryRowContext(ctx, `
			SELECT resource.id
			FROM resources AS resource
			WHERE resource.resource_type = ?
			  AND resource.state = 'active'
			  AND resource.quarantined_at IS NULL
			  AND resource.released_at IS NULL
			  AND NOT EXISTS (
				SELECT 1
				FROM resource_leases AS lease
				WHERE lease.resource_type = resource.resource_type
				  AND lease.resource_id = resource.id
				  AND lease.released_at IS NULL
			  )
			ORDER BY resource.created_at, resource.id
			LIMIT 1`, input.ResourceType).Scan(&resourceID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w for type %q", ErrNoUsableResource, input.ResourceType)
			}
			return fmt.Errorf("select usable %q resource: %w", input.ResourceType, err)
		}

		lease := jobs.Lease{
			ID:             resourceLeaseID(input, resourceID),
			ResourceType:   input.ResourceType,
			ResourceID:     resourceID,
			OwnerJobID:     input.OwnerJobID,
			OwnerAttemptID: input.OwnerAttemptID,
			ExpiresAt:      nowTime.Add(input.TTL).Format(time.RFC3339Nano),
			MetadataJSON:   string(metadataBytes),
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO resource_leases
				(id, resource_type, resource_id, owner_job_id, owner_attempt_id,
				 expires_at, metadata_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			lease.ID,
			lease.ResourceType,
			lease.ResourceID,
			lease.OwnerJobID,
			lease.OwnerAttemptID,
			lease.ExpiresAt,
			lease.MetadataJSON,
			lease.CreatedAt,
			lease.UpdatedAt,
		); err != nil {
			return fmt.Errorf("insert usable resource lease: %w", err)
		}
		resource, err := loadResource(ctx, transaction, resourceID)
		if err != nil {
			return err
		}
		leased = LeasedResource{Resource: resource, Lease: lease}
		return nil
	})
	if err != nil {
		return LeasedResource{}, err
	}
	return leased, nil
}

func loadOwnedUsableLease(
	ctx context.Context,
	transaction database.Tx,
	input LeaseUsableInput,
	now string,
) (string, jobs.Lease, error) {
	var resourceID string
	var lease jobs.Lease
	var heartbeatAt, releasedAt, releaseReason, updatedAt sql.NullString
	err := transaction.QueryRowContext(ctx, `
		SELECT resource.id, lease.id, lease.resource_type, lease.resource_id,
		       lease.owner_job_id, lease.owner_attempt_id, lease.expires_at,
		       lease.heartbeat_at, lease.released_at, lease.release_reason,
		       lease.metadata_json, lease.created_at, lease.updated_at
		FROM resource_leases AS lease
		JOIN resources AS resource
		  ON resource.resource_type = lease.resource_type
		 AND resource.id = lease.resource_id
		WHERE lease.resource_type = ?
		  AND lease.owner_job_id = ?
		  AND lease.owner_attempt_id = ?
		  AND lease.released_at IS NULL
		  AND julianday(lease.expires_at) > julianday(?)
		  AND resource.state = 'active'
		  AND resource.quarantined_at IS NULL
		  AND resource.released_at IS NULL
		ORDER BY lease.created_at, lease.id
		LIMIT 1`,
		input.ResourceType,
		input.OwnerJobID,
		input.OwnerAttemptID,
		now,
	).Scan(
		&resourceID,
		&lease.ID,
		&lease.ResourceType,
		&lease.ResourceID,
		&lease.OwnerJobID,
		&lease.OwnerAttemptID,
		&lease.ExpiresAt,
		&heartbeatAt,
		&releasedAt,
		&releaseReason,
		&lease.MetadataJSON,
		&lease.CreatedAt,
		&updatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return "", jobs.Lease{}, nil
	}
	if err != nil {
		return "", jobs.Lease{}, fmt.Errorf("load owned usable resource lease: %w", err)
	}
	lease.HeartbeatAt = heartbeatAt.String
	lease.ReleasedAt = releasedAt.String
	lease.ReleaseReason = releaseReason.String
	lease.UpdatedAt = updatedAt.String
	return resourceID, lease, nil
}

func resourceLeaseID(input LeaseUsableInput, resourceID string) string {
	digest := sha256.Sum256([]byte(
		input.ResourceType + "\x00" + resourceID + "\x00" + input.OwnerAttemptID,
	))
	return fmt.Sprintf("lease-%x", digest[:])
}
