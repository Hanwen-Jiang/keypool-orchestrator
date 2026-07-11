package resources

import (
	"context"
	"fmt"
)

func (store *Store) FindResumableForJob(
	ctx context.Context,
	jobID string,
	resourceType string,
	state string,
) (Resource, error) {
	if blank(jobID) || blank(resourceType) || blank(state) {
		return Resource{}, fmt.Errorf("job, resource type, and state are required")
	}
	var resourceID string
	if err := store.database.QueryRowContext(ctx, `
		SELECT id
		FROM resources
		WHERE source_job_id = ?
		  AND resource_type = ?
		  AND state = ?
		  AND material_ref IS NOT NULL
		  AND quarantined_at IS NULL
		  AND released_at IS NULL
		ORDER BY created_at DESC, id DESC
		LIMIT 1`,
		jobID,
		resourceType,
		state,
	).Scan(&resourceID); err != nil {
		return Resource{}, fmt.Errorf("find resumable %q resource for job %q: %w", resourceType, jobID, err)
	}
	return loadResource(ctx, store.database, resourceID)
}
