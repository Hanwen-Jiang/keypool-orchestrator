package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
)

type PersistentInventoryOptions struct {
	Now func() time.Time
}

type PersistentInventory struct {
	database  *sql.DB
	resources *resources.Store
}

func NewPersistentInventory(
	databaseHandle *sql.DB,
	options PersistentInventoryOptions,
) *PersistentInventory {
	return &PersistentInventory{
		database: databaseHandle,
		resources: resources.NewStore(databaseHandle, resources.StoreOptions{
			Now: options.Now,
		}),
	}
}

func (inventory *PersistentInventory) UsableInventory(
	ctx context.Context,
	schedule Schedule,
) (int, error) {
	if blank(schedule.TargetID) || blank(schedule.JobType) {
		return 0, fmt.Errorf("inventory schedule target and job type are required")
	}
	if schedule.Protocol == "gh-session" && schedule.JobType == "github.session.produce" {
		return inventory.resources.CountUsable(ctx, "github-session")
	}
	var config PoolDemandConfig
	if err := json.Unmarshal([]byte(schedule.ConfigJSON), &config); err != nil {
		return 0, fmt.Errorf("decode pool-demand inventory config: %w", err)
	}
	if blank(config.InventoryTargetID) {
		return 0, fmt.Errorf("pool-demand inventory target is required")
	}
	var count int
	if err := inventory.database.QueryRowContext(ctx, `
		SELECT COUNT(DISTINCT delivery.credential_id)
		FROM sink_deliveries AS delivery
		JOIN credentials AS credential ON credential.id = delivery.credential_id
		WHERE delivery.sink_id = ?
		  AND delivery.state = 'delivered'
		  AND credential.site_id = ?
		  AND credential.quarantined_at IS NULL`,
		config.InventoryTargetID,
		schedule.TargetID,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf(
			"count usable inventory for sink %q and site %q: %w",
			config.InventoryTargetID,
			schedule.TargetID,
			err,
		)
	}
	return count, nil
}
