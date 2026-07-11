package resources

import (
	"context"
	"fmt"
	"time"
)

func (store *Store) CountUsable(ctx context.Context, resourceType string) (int, error) {
	if blank(resourceType) {
		return 0, fmt.Errorf("resource type is required")
	}
	now := store.now().UTC().Format(time.RFC3339Nano)
	var count int
	if err := store.database.QueryRowContext(ctx, `
		SELECT COUNT(*)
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
			  AND julianday(lease.expires_at) > julianday(?)
		  )`,
		resourceType,
		now,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count usable %q resources: %w", resourceType, err)
	}
	return count, nil
}
