package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"
)

type StockPolicy string

const (
	StockPolicyAutomatic StockPolicy = "automatic"
	StockPolicyManual    StockPolicy = "manual"
	StockPolicyDisabled  StockPolicy = "disabled"
)

type PoolDemandConfig struct {
	InventoryTargetID string        `json:"inventoryTargetId,omitempty"`
	MinimumUsable     int           `json:"minimumUsable"`
	Target            int           `json:"target"`
	Lookahead         time.Duration `json:"lookahead"`
	BurstCap          int           `json:"burstCap"`
	SnapshotWindow    int           `json:"snapshotWindow"`
	Concurrency       int           `json:"concurrency"`
	StockPolicy       StockPolicy   `json:"stockPolicy"`
}

type InventorySnapshot struct {
	Usable     int    `json:"usable"`
	ObservedAt string `json:"observedAt"`
}

type poolDemandState struct {
	Snapshots []InventorySnapshot `json:"snapshots"`
}

func validatePoolDemandConfig(config PoolDemandConfig) error {
	if config.InventoryTargetID != "" && blank(config.InventoryTargetID) {
		return fmt.Errorf("pool-demand inventory target must not contain surrounding whitespace")
	}
	if config.MinimumUsable < 0 || config.Target < 0 {
		return fmt.Errorf("pool-demand inventory targets cannot be negative")
	}
	if config.Lookahead < 0 {
		return fmt.Errorf("pool-demand lookahead cannot be negative")
	}
	if config.BurstCap < 1 || config.Concurrency < 1 {
		return fmt.Errorf("pool-demand burst cap and concurrency must be positive")
	}
	if config.SnapshotWindow < 2 {
		return fmt.Errorf("pool-demand snapshot window must contain at least two observations")
	}
	switch config.StockPolicy {
	case StockPolicyAutomatic, StockPolicyManual, StockPolicyDisabled:
	default:
		return fmt.Errorf("unsupported pool-demand stock policy %q", config.StockPolicy)
	}
	return nil
}

func depletionPerHour(snapshots []InventorySnapshot) (float64, error) {
	if len(snapshots) < 2 {
		return 0, nil
	}
	oldest := snapshots[0]
	newest := snapshots[len(snapshots)-1]
	oldestTime, err := time.Parse(time.RFC3339Nano, oldest.ObservedAt)
	if err != nil {
		return 0, fmt.Errorf("parse oldest inventory snapshot: %w", err)
	}
	newestTime, err := time.Parse(time.RFC3339Nano, newest.ObservedAt)
	if err != nil {
		return 0, fmt.Errorf("parse newest inventory snapshot: %w", err)
	}
	hours := newestTime.Sub(oldestTime).Hours()
	if hours <= 0 {
		return 0, nil
	}
	velocity := float64(oldest.Usable-newest.Usable) / hours
	if velocity < 0 {
		return 0, nil
	}
	return velocity, nil
}

func appendInventorySnapshot(
	snapshots []InventorySnapshot,
	snapshot InventorySnapshot,
	window int,
) []InventorySnapshot {
	result := append([]InventorySnapshot(nil), snapshots...)
	if len(result) > 0 && result[len(result)-1].ObservedAt == snapshot.ObservedAt {
		result[len(result)-1] = snapshot
	} else {
		result = append(result, snapshot)
	}
	if len(result) > window {
		result = append([]InventorySnapshot(nil), result[len(result)-window:]...)
	}
	return result
}

func demandCounts(config PoolDemandConfig, usable int, active int, velocity float64) (int, int, int) {
	baseTarget := max(config.MinimumUsable, config.Target)
	effectiveTarget := baseTarget + int(math.Ceil(velocity*config.Lookahead.Hours()))
	need := max(0, effectiveTarget-usable)
	availableConcurrency := max(0, config.Concurrency-active)
	triggerCount := min(need, config.BurstCap, availableConcurrency)
	return effectiveTarget, need, triggerCount
}

func (runner *Runner) evaluatePoolDemand(
	ctx context.Context,
	schedule Schedule,
	observation Observation,
) (Decision, error) {
	var config PoolDemandConfig
	if err := json.Unmarshal([]byte(schedule.ConfigJSON), &config); err != nil {
		return Decision{}, fmt.Errorf("decode pool-demand config: %w", err)
	}
	if err := validatePoolDemandConfig(config); err != nil {
		return Decision{}, err
	}
	if observation.UsableInventory == nil || *observation.UsableInventory < 0 {
		return Decision{}, fmt.Errorf("pool-demand evaluation requires non-negative usable inventory")
	}
	if observation.ActiveRuns < 0 {
		return Decision{}, fmt.Errorf("active run count cannot be negative")
	}
	var state poolDemandState
	if err := json.Unmarshal([]byte(schedule.StateJSON), &state); err != nil {
		return Decision{}, fmt.Errorf("decode pool-demand state: %w", err)
	}
	now := runner.now().UTC()
	state.Snapshots = appendInventorySnapshot(state.Snapshots, InventorySnapshot{
		Usable:     *observation.UsableInventory,
		ObservedAt: now.Format(time.RFC3339Nano),
	}, config.SnapshotWindow)
	velocity, err := depletionPerHour(state.Snapshots)
	if err != nil {
		return Decision{}, err
	}
	effectiveTarget, need, triggerCount := demandCounts(
		config,
		*observation.UsableInventory,
		observation.ActiveRuns,
		velocity,
	)
	decision := Decision{
		Kind:             DecisionIdleInventory,
		ScheduleID:       schedule.ID,
		DepletionPerHour: velocity,
		EffectiveTarget:  effectiveTarget,
		Need:             need,
	}
	stateJSON, err := encodeObject(state)
	if err != nil {
		return Decision{}, err
	}
	if config.StockPolicy != StockPolicyAutomatic || need == 0 {
		return decision, runner.persistDecisionState(
			ctx,
			schedule,
			decision,
			schedule.NextRunAt,
			schedule.LastRunAt,
			stateJSON,
		)
	}
	if triggerCount == 0 {
		decision.Kind = DecisionDeferredConcurrency
		return decision, runner.persistDecisionState(
			ctx,
			schedule,
			decision,
			schedule.NextRunAt,
			schedule.LastRunAt,
			stateJSON,
		)
	}
	if runner.triggerer == nil {
		return Decision{}, fmt.Errorf("schedule triggerer is required for pool demand")
	}
	decision.Kind = DecisionTriggered
	decision.TriggerCount = triggerCount
	decision.ScheduledFor = now
	for index := 0; index < triggerCount; index++ {
		triggerKey := fmt.Sprintf(
			"demand:%s:%s:%d",
			schedule.ID,
			now.Format(time.RFC3339),
			index+1,
		)
		result, err := runner.triggerer.Trigger(ctx, TriggerRequest{
			ProfileRevisionID: schedule.ProfileRevisionID,
			TargetID:          schedule.TargetID,
			Protocol:          schedule.Protocol,
			JobType:           schedule.JobType,
			TriggerKey:        triggerKey,
			Source:            "pool-demand",
		})
		if err != nil {
			return Decision{}, err
		}
		decision.TriggeredJobs = append(decision.TriggeredJobs, result.JobID)
	}
	return decision, runner.persistDecisionState(
		ctx,
		schedule,
		decision,
		schedule.NextRunAt,
		now.Format(time.RFC3339Nano),
		stateJSON,
	)
}
