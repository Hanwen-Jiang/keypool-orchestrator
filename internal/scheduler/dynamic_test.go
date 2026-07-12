package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
)

func TestDynamicTriggerDeduplicatesThroughSharedJobCreation(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	service := NewTriggerService(databaseHandle, TriggerServiceOptions{Now: clock.Now})
	request := TriggerRequest{
		ProfileRevisionID: "profile-scheduler-fixture",
		TargetID:          "site-fixture",
		Protocol:          "mail-register",
		JobType:           "site.register",
		TriggerKey:        "dynamic-fixture-request",
		Source:            "dynamic-api",
		Overrides: map[string]any{
			"site": map[string]any{"group": "fixture-group"},
		},
	}
	installEnabledDynamicSchedule(t, databaseHandle, clock, "schedule-dynamic-fixture", request)

	first, err := service.Trigger(context.Background(), request)
	if err != nil {
		t.Fatalf("create dynamic trigger: %v", err)
	}
	second, err := service.Trigger(context.Background(), request)
	if err != nil {
		t.Fatalf("repeat dynamic trigger: %v", err)
	}
	if first.JobID == "" || first.Existing || second.JobID != first.JobID || !second.Existing {
		t.Fatalf("dynamic trigger results first=%#v second=%#v", first, second)
	}
	var jobCount int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM jobs").Scan(&jobCount); err != nil {
		t.Fatalf("count dynamic jobs: %v", err)
	}
	if jobCount != 1 {
		t.Fatalf("dynamic job count=%d want 1", jobCount)
	}

	job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock.Now}).GetJob(
		context.Background(),
		first.JobID,
	)
	if err != nil {
		t.Fatalf("load dynamic job: %v", err)
	}
	var resolved map[string]any
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &resolved); err != nil {
		t.Fatalf("decode dynamic job snapshot: %v", err)
	}
	config, _ := resolved["config"].(map[string]any)
	site, _ := config["site"].(map[string]any)
	trigger, _ := resolved["trigger"].(map[string]any)
	if resolved["targetId"] != "site-fixture" ||
		site["group"] != "fixture-group" ||
		trigger["source"] != "dynamic-api" {
		t.Fatalf("dynamic resolved snapshot=%#v", resolved)
	}
	if strings.Contains(job.ResolvedConfigJSON, request.TriggerKey) {
		t.Fatalf("raw dynamic idempotency key was persisted: %s", job.ResolvedConfigJSON)
	}
}

func TestConcurrentDynamicTriggersReportExactlyOneCreatedJob(t *testing.T) {
	databaseHandle, clock := openSchedulerTestDatabase(t)
	service := NewTriggerService(databaseHandle, TriggerServiceOptions{Now: clock.Now})
	request := TriggerRequest{
		ProfileRevisionID: "profile-scheduler-fixture",
		TargetID:          "site-concurrent",
		Protocol:          "mail-register",
		JobType:           "site.register",
		TriggerKey:        "dynamic-concurrent-request",
		Source:            "dynamic-api",
	}
	installEnabledDynamicSchedule(t, databaseHandle, clock, "schedule-dynamic-concurrent", request)
	const callers = 16
	start := make(chan struct{})
	results := make(chan TriggerResult, callers)
	errorsChannel := make(chan error, callers)
	var waitGroup sync.WaitGroup
	for range callers {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			<-start
			result, err := service.Trigger(context.Background(), request)
			results <- result
			errorsChannel <- err
		}()
	}
	close(start)
	waitGroup.Wait()
	close(results)
	close(errorsChannel)
	for err := range errorsChannel {
		if err != nil {
			t.Fatalf("concurrent dynamic trigger: %v", err)
		}
	}
	created := 0
	jobID := ""
	for result := range results {
		if !result.Existing {
			created++
		}
		if jobID == "" {
			jobID = result.JobID
		} else if result.JobID != jobID {
			t.Fatalf("concurrent trigger job IDs %q and %q differ", jobID, result.JobID)
		}
	}
	if created != 1 {
		t.Fatalf("concurrent trigger created reports=%d want 1", created)
	}
	var jobCount int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM jobs").Scan(&jobCount); err != nil {
		t.Fatalf("count concurrent dynamic jobs: %v", err)
	}
	if jobCount != 1 {
		t.Fatalf("concurrent dynamic jobs=%d want 1", jobCount)
	}
}

func installEnabledDynamicSchedule(
	t *testing.T,
	databaseHandle *sql.DB,
	clock *schedulerClock,
	scheduleID string,
	request TriggerRequest,
) {
	t.Helper()
	if _, err := NewRunner(databaseHandle, RunnerOptions{Now: clock.Now}).Install(
		context.Background(),
		ScheduleDefinition{
			ID:                scheduleID,
			ProfileRevisionID: request.ProfileRevisionID,
			TargetID:          request.TargetID,
			Protocol:          request.Protocol,
			JobType:           request.JobType,
			Policy:            PolicyDynamic,
			Config:            map[string]any{"enabled": true},
		},
	); err != nil {
		t.Fatalf("install enabled dynamic schedule: %v", err)
	}
}
