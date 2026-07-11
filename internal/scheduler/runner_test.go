package scheduler

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRunCycleKeepsGitHubProductionIndependentFromSiteDemand(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	triggerer := &recordingTriggerer{}
	inventory := &fixedInventory{values: map[string]int{
		"schedule-github-stock": 3,
		"schedule-site-demand":  2,
	}}
	runner := NewRunner(databaseHandle, RunnerOptions{
		Now:       clock.Now,
		Triggerer: triggerer,
		Inventory: inventory,
	})
	for _, definition := range []ScheduleDefinition{
		{
			ID:                "schedule-site-demand",
			ProfileRevisionID: "profile-scheduler-fixture",
			TargetID:          "sink-fixture",
			Protocol:          "mail-register",
			JobType:           "site.register",
			Policy:            PolicyPoolDemand,
			Config: PoolDemandConfig{
				MinimumUsable: 5, Target: 5, Lookahead: 0,
				BurstCap: 2, SnapshotWindow: 4, Concurrency: 2,
				StockPolicy: StockPolicyAutomatic,
			},
		},
		{
			ID:                "schedule-github-stock",
			ProfileRevisionID: "profile-scheduler-fixture",
			TargetID:          "github-session-stock",
			Protocol:          "gh-session",
			JobType:           "github.session.produce",
			Policy:            PolicyPoolDemand,
			Config: PoolDemandConfig{
				MinimumUsable: 3, Target: 3, Lookahead: 0,
				BurstCap: 3, SnapshotWindow: 4, Concurrency: 3,
				StockPolicy: StockPolicyAutomatic,
			},
		},
	} {
		if _, err := runner.Install(context.Background(), definition); err != nil {
			t.Fatalf("install independent schedule %s: %v", definition.ID, err)
		}
	}

	first, err := runner.RunCycle(context.Background())
	if err != nil {
		t.Fatalf("run first independent cycle: %v", err)
	}
	if len(first) != 2 ||
		first[0].ScheduleID != "schedule-github-stock" || first[0].Kind != DecisionIdleInventory ||
		first[1].ScheduleID != "schedule-site-demand" || first[1].TriggerCount != 2 {
		t.Fatalf("first independent decisions=%#v", first)
	}
	requests := triggerer.Requests()
	if len(requests) != 2 {
		t.Fatalf("first independent requests=%#v", requests)
	}
	for _, request := range requests {
		if request.Protocol != "mail-register" || request.TargetID != "sink-fixture" {
			t.Fatalf("site demand started GitHub production: %#v", request)
		}
	}

	inventory.Set("schedule-site-demand", 5)
	inventory.Set("schedule-github-stock", 1)
	clock.Set(schedulerTestTime.Add(time.Minute))
	second, err := runner.RunCycle(context.Background())
	if err != nil {
		t.Fatalf("run second independent cycle: %v", err)
	}
	if len(second) != 2 ||
		second[0].ScheduleID != "schedule-github-stock" || second[0].TriggerCount != 2 ||
		second[1].ScheduleID != "schedule-site-demand" || second[1].Kind != DecisionIdleInventory {
		t.Fatalf("second independent decisions=%#v", second)
	}
	requests = triggerer.Requests()
	if len(requests) != 4 {
		t.Fatalf("all independent requests=%#v", requests)
	}
	for _, request := range requests[2:] {
		if request.Protocol != "gh-session" ||
			request.TargetID != "github-session-stock" ||
			request.JobType != "github.session.produce" {
			t.Fatalf("GitHub stock used site acquisition schedule: %#v", request)
		}
	}
}

func TestRunnerStopsCleanlyWhenContextIsCancelled(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	runner := NewRunner(databaseHandle, RunnerOptions{
		Now:          clock.Now,
		PollInterval: time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx)
	}()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("cancel scheduler runner: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("scheduler runner ignored context cancellation")
	}
}

type fixedInventory struct {
	mutex  sync.Mutex
	values map[string]int
}

func (inventory *fixedInventory) UsableInventory(_ context.Context, schedule Schedule) (int, error) {
	inventory.mutex.Lock()
	defer inventory.mutex.Unlock()
	value, exists := inventory.values[schedule.ID]
	if !exists {
		return 0, fmt.Errorf("fixture inventory missing for %s", schedule.ID)
	}
	return value, nil
}

func (inventory *fixedInventory) Set(scheduleID string, value int) {
	inventory.mutex.Lock()
	defer inventory.mutex.Unlock()
	inventory.values[scheduleID] = value
}
