package scheduler

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
)

func TestPoolDemandUsesPersistedVelocityLookaheadAndBurstCap(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	triggerer := &recordingTriggerer{}
	runner := NewRunner(databaseHandle, RunnerOptions{Now: clock.Now, Triggerer: triggerer})
	schedule, err := runner.Install(context.Background(), ScheduleDefinition{
		ID:                "schedule-demand-fixture",
		ProfileRevisionID: "profile-scheduler-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            PolicyPoolDemand,
		Config: PoolDemandConfig{
			InventoryTargetID: "sink-fixture",
			MinimumUsable:     15,
			Target:            12,
			Lookahead:         2 * time.Hour,
			BurstCap:          4,
			SnapshotWindow:    6,
			Concurrency:       5,
			StockPolicy:       StockPolicyAutomatic,
		},
	})
	if err != nil {
		t.Fatalf("install pool-demand schedule: %v", err)
	}
	usable := 20
	initial, err := runner.Evaluate(
		context.Background(),
		schedule.ID,
		Observation{UsableInventory: &usable},
	)
	if err != nil {
		t.Fatalf("evaluate initial inventory: %v", err)
	}
	if initial.Kind != DecisionIdleInventory ||
		initial.EffectiveTarget != 15 ||
		initial.Need != 0 ||
		initial.TriggerCount != 0 ||
		triggerer.Calls() != 0 {
		t.Fatalf("initial demand decision=%#v triggerCalls=%d", initial, triggerer.Calls())
	}

	clock.Set(schedulerTestTime.Add(2 * time.Hour))
	usable = 14
	demand, err := runner.Evaluate(
		context.Background(),
		schedule.ID,
		Observation{UsableInventory: &usable},
	)
	if err != nil {
		t.Fatalf("evaluate depleted inventory: %v", err)
	}
	if demand.Kind != DecisionTriggered ||
		math.Abs(demand.DepletionPerHour-3) > 0.000001 ||
		demand.EffectiveTarget != 21 ||
		demand.Need != 7 ||
		demand.TriggerCount != 4 ||
		len(demand.TriggeredJobs) != 4 {
		t.Fatalf("depleted demand decision=%#v", demand)
	}
	requests := triggerer.Requests()
	if len(requests) != 4 {
		t.Fatalf("pool-demand trigger requests=%#v", requests)
	}
	seenKeys := map[string]struct{}{}
	for _, request := range requests {
		if request.Source != "pool-demand" ||
			request.Protocol != "mail-register" ||
			request.TargetID != "site-fixture" {
			t.Fatalf("pool-demand trigger request=%#v", request)
		}
		if _, exists := seenKeys[request.TriggerKey]; exists {
			t.Fatalf("duplicate pool-demand trigger key %q", request.TriggerKey)
		}
		seenKeys[request.TriggerKey] = struct{}{}
	}

	stored, err := runner.Get(context.Background(), schedule.ID)
	if err != nil {
		t.Fatalf("reload pool-demand schedule: %v", err)
	}
	var state poolDemandState
	if err := json.Unmarshal([]byte(stored.StateJSON), &state); err != nil {
		t.Fatalf("decode persisted demand state: %v", err)
	}
	if len(state.Snapshots) != 2 || stored.DecisionSequence != 2 {
		t.Fatalf("persisted demand schedule=%#v state=%#v", stored, state)
	}
}

func TestInstallRejectsSitePoolDemandWithoutInventoryTarget(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	runner := NewRunner(databaseHandle, RunnerOptions{Now: clock.Now})
	_, err := runner.Install(context.Background(), ScheduleDefinition{
		ID:                "schedule-demand-missing-inventory",
		ProfileRevisionID: "profile-scheduler-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		Policy:            PolicyPoolDemand,
		Config: PoolDemandConfig{
			MinimumUsable:  1,
			Target:         1,
			BurstCap:       1,
			SnapshotWindow: 2,
			Concurrency:    1,
			StockPolicy:    StockPolicyAutomatic,
		},
	})
	if err == nil || !strings.Contains(err.Error(), "inventory target is required") {
		t.Fatalf("missing pool-demand inventory target error=%v", err)
	}
	var count int
	if err := databaseHandle.QueryRow(
		"SELECT COUNT(*) FROM schedules WHERE id = 'schedule-demand-missing-inventory'",
	).Scan(&count); err != nil {
		t.Fatalf("count rejected pool-demand schedule: %v", err)
	}
	if count != 0 {
		t.Fatalf("rejected pool-demand schedule persisted %d rows", count)
	}
}
