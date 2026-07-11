package jobs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

func (service *Service) AcquireLease(ctx context.Context, input AcquireLeaseInput) (Lease, error) {
	if strings.TrimSpace(input.ID) == "" ||
		strings.TrimSpace(input.ResourceType) == "" ||
		strings.TrimSpace(input.ResourceID) == "" ||
		strings.TrimSpace(input.OwnerJobID) == "" ||
		strings.TrimSpace(input.OwnerAttemptID) == "" ||
		input.TTL <= 0 {
		return Lease{}, fmt.Errorf("lease identity, owner, resource, and positive TTL are required")
	}
	metadataJSON, err := canonicalObject(input.Metadata)
	if err != nil {
		return Lease{}, err
	}
	nowTime := service.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	lease := Lease{
		ID:             input.ID,
		ResourceType:   input.ResourceType,
		ResourceID:     input.ResourceID,
		OwnerJobID:     input.OwnerJobID,
		OwnerAttemptID: input.OwnerAttemptID,
		ExpiresAt:      nowTime.Add(input.TTL).Format(time.RFC3339Nano),
		MetadataJSON:   metadataJSON,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	err = database.WithTx(ctx, service.repository.database, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			UPDATE resource_leases
			SET released_at = ?, release_reason = 'expired', updated_at = ?
			WHERE resource_type = ?
			  AND resource_id = ?
			  AND released_at IS NULL
			  AND julianday(expires_at) <= julianday(?)`,
			now,
			now,
			input.ResourceType,
			input.ResourceID,
			now,
		); err != nil {
			return fmt.Errorf("reclaim target resource lease: %w", err)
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
			return fmt.Errorf("insert resource lease: %w", err)
		}
		return loadLease(ctx, transaction, lease.ID, &lease)
	})
	if err == nil {
		return lease, nil
	}

	var activeCount int
	queryErr := service.repository.database.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM resource_leases
		WHERE resource_type = ? AND resource_id = ? AND released_at IS NULL`,
		input.ResourceType,
		input.ResourceID,
	).Scan(&activeCount)
	if queryErr == nil && activeCount > 0 {
		return Lease{}, fmt.Errorf("%w for %s/%s", ErrLeaseUnavailable, input.ResourceType, input.ResourceID)
	}
	return Lease{}, err
}

func (service *Service) HeartbeatLease(
	ctx context.Context,
	leaseID string,
	ownerAttemptID string,
	ttl time.Duration,
) (Lease, error) {
	if leaseID == "" || ownerAttemptID == "" || ttl <= 0 {
		return Lease{}, fmt.Errorf("lease ID, owner attempt, and positive TTL are required")
	}
	nowTime := service.now().UTC()
	now := nowTime.Format(time.RFC3339Nano)
	expiresAt := nowTime.Add(ttl).Format(time.RFC3339Nano)
	result, err := service.repository.database.ExecContext(ctx, `
		UPDATE resource_leases
		SET heartbeat_at = ?, expires_at = ?, updated_at = ?
		WHERE id = ?
		  AND owner_attempt_id = ?
		  AND released_at IS NULL
		  AND julianday(expires_at) > julianday(?)`,
		now,
		expiresAt,
		now,
		leaseID,
		ownerAttemptID,
		now,
	)
	if err != nil {
		return Lease{}, fmt.Errorf("heartbeat resource lease: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return Lease{}, fmt.Errorf("count heartbeat leases: %w", err)
	}
	if affected != 1 {
		var existing Lease
		loadErr := loadLease(ctx, service.repository.database, leaseID, &existing)
		if errors.Is(loadErr, sql.ErrNoRows) || (loadErr == nil && existing.OwnerAttemptID != ownerAttemptID) {
			return Lease{}, fmt.Errorf("%w for lease %q", ErrLeaseNotOwned, leaseID)
		}
		if loadErr != nil {
			return Lease{}, loadErr
		}
		return Lease{}, fmt.Errorf("%w for expired or released lease %q", ErrLeaseUnavailable, leaseID)
	}
	var lease Lease
	if err := loadLease(ctx, service.repository.database, leaseID, &lease); err != nil {
		return Lease{}, err
	}
	return lease, nil
}

func (service *Service) ReleaseLease(
	ctx context.Context,
	leaseID string,
	ownerAttemptID string,
	reason string,
) (Lease, error) {
	if leaseID == "" || ownerAttemptID == "" {
		return Lease{}, fmt.Errorf("lease ID and owner attempt are required")
	}
	if reason == "" {
		reason = "released"
	}
	now := service.now().UTC().Format(time.RFC3339Nano)
	result, err := service.repository.database.ExecContext(ctx, `
		UPDATE resource_leases
		SET released_at = ?, release_reason = ?, updated_at = ?
		WHERE id = ? AND owner_attempt_id = ? AND released_at IS NULL`,
		now,
		reason,
		now,
		leaseID,
		ownerAttemptID,
	)
	if err != nil {
		return Lease{}, fmt.Errorf("release resource lease: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return Lease{}, fmt.Errorf("count released leases: %w", err)
	}
	var lease Lease
	if err := loadLease(ctx, service.repository.database, leaseID, &lease); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Lease{}, fmt.Errorf("%w for lease %q", ErrLeaseNotOwned, leaseID)
		}
		return Lease{}, err
	}
	if lease.OwnerAttemptID != ownerAttemptID {
		return Lease{}, fmt.Errorf("%w for lease %q", ErrLeaseNotOwned, leaseID)
	}
	if affected == 0 && lease.ReleasedAt == "" {
		return Lease{}, fmt.Errorf("%w for lease %q", ErrLeaseUnavailable, leaseID)
	}
	return lease, nil
}

func (service *Service) ReclaimExpiredLeases(ctx context.Context) (int64, error) {
	now := service.now().UTC().Format(time.RFC3339Nano)
	result, err := service.repository.database.ExecContext(ctx, `
		UPDATE resource_leases
		SET released_at = ?, release_reason = 'expired', updated_at = ?
		WHERE released_at IS NULL AND julianday(expires_at) <= julianday(?)`,
		now,
		now,
		now,
	)
	if err != nil {
		return 0, fmt.Errorf("reclaim expired resource leases: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count reclaimed resource leases: %w", err)
	}
	return count, nil
}

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func loadLease(ctx context.Context, queryer queryRower, leaseID string, lease *Lease) error {
	if err := scanLease(queryer.QueryRowContext(ctx, `
		SELECT id, resource_type, resource_id, owner_job_id, owner_attempt_id,
		       expires_at, heartbeat_at, released_at, release_reason, metadata_json,
		       created_at, updated_at
		FROM resource_leases
		WHERE id = ?`, leaseID), lease); err != nil {
		return fmt.Errorf("load resource lease %q: %w", leaseID, err)
	}
	return nil
}
