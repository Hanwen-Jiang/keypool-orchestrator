package jobs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrentLeaseAcquisitionHasExactlyOneWinner(t *testing.T) {
	service, _, clock := openJobsTestService(t)
	ctx := context.Background()
	const contenders = 50
	attempts := make([]Attempt, contenders)
	for index := 0; index < contenders; index++ {
		job, err := service.CreateJob(ctx, CreateJobInput{
			IdempotencyKey:    fixtureHash(index + 100),
			Protocol:          "mail-register",
			JobType:           "acquire",
			ProfileRevisionID: "profile-revision-fixture",
			ResolvedConfig:    map[string]any{"index": index},
		})
		if err != nil {
			t.Fatalf("create contender %d job: %v", index, err)
		}
		attempts[index], err = service.StartAttempt(ctx, job.ID)
		if err != nil {
			t.Fatalf("start contender %d attempt: %v", index, err)
		}
	}

	start := make(chan struct{})
	results := make(chan leaseResult, contenders)
	var waitGroup sync.WaitGroup
	for index, attempt := range attempts {
		waitGroup.Add(1)
		go func(index int, attempt Attempt) {
			defer waitGroup.Done()
			<-start
			lease, err := service.AcquireLease(ctx, AcquireLeaseInput{
				ID:             fmt.Sprintf("lease-%d", index),
				ResourceType:   "mailbox",
				ResourceID:     "mailbox-fixture",
				OwnerJobID:     attempt.JobID,
				OwnerAttemptID: attempt.ID,
				TTL:            time.Minute,
				Metadata:       map[string]any{"contender": index},
			})
			results <- leaseResult{lease: lease, err: err}
		}(index, attempt)
	}
	close(start)
	waitGroup.Wait()
	close(results)

	winners := make([]Lease, 0, 1)
	for result := range results {
		if result.err == nil {
			winners = append(winners, result.lease)
			continue
		}
		if !errors.Is(result.err, ErrLeaseUnavailable) {
			t.Fatalf("unexpected lease error: %v", result.err)
		}
	}
	if len(winners) != 1 {
		t.Fatalf("lease winners=%d want 1", len(winners))
	}
	winner := winners[0]
	if winner.ResourceType != "mailbox" || winner.ResourceID != "mailbox-fixture" {
		t.Fatalf("winner=%#v", winner)
	}

	if _, err := service.HeartbeatLease(ctx, winner.ID, "wrong-attempt", 2*time.Minute); !errors.Is(err, ErrLeaseNotOwned) {
		t.Fatalf("wrong-owner heartbeat error=%v", err)
	}
	clock.Advance(10 * time.Second)
	heartbeat, err := service.HeartbeatLease(ctx, winner.ID, winner.OwnerAttemptID, 2*time.Minute)
	if err != nil {
		t.Fatalf("heartbeat winner lease: %v", err)
	}
	if heartbeat.ExpiresAt == winner.ExpiresAt || heartbeat.HeartbeatAt == "" {
		t.Fatalf("heartbeat did not extend lease: before=%#v after=%#v", winner, heartbeat)
	}
	if _, err := service.ReleaseLease(ctx, winner.ID, winner.OwnerAttemptID, "completed"); err != nil {
		t.Fatalf("release winner lease: %v", err)
	}

	second, err := service.AcquireLease(ctx, AcquireLeaseInput{
		ID:             "lease-after-release",
		ResourceType:   "mailbox",
		ResourceID:     "mailbox-fixture",
		OwnerJobID:     attempts[0].JobID,
		OwnerAttemptID: attempts[0].ID,
		TTL:            time.Minute,
		Metadata:       map[string]any{},
	})
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	clock.Advance(2 * time.Minute)
	reclaimed, err := service.ReclaimExpiredLeases(ctx)
	if err != nil || reclaimed != 1 {
		t.Fatalf("reclaim expired leases count=%d error=%v", reclaimed, err)
	}
	if _, err := service.AcquireLease(ctx, AcquireLeaseInput{
		ID:             "lease-after-expiry",
		ResourceType:   "mailbox",
		ResourceID:     "mailbox-fixture",
		OwnerJobID:     attempts[1].JobID,
		OwnerAttemptID: attempts[1].ID,
		TTL:            time.Minute,
		Metadata:       map[string]any{},
	}); err != nil {
		t.Fatalf("acquire after expiry reclaim: %v (previous=%#v)", err, second)
	}
}

type leaseResult struct {
	lease Lease
	err   error
}
