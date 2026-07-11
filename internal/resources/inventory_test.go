package resources

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
)

func TestCountUsableExcludesInactiveQuarantinedReleasedAndLeasedResources(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	updates := make([]contracts.ResourceUpdate, 0, 5)
	for index := 0; index < 5; index++ {
		updates = append(updates, contracts.ResourceUpdate{
			ResourceType: "github-session",
			ResourceID:   fmt.Sprintf("github-session-%d", index),
			Action:       "create",
			State:        "active",
			Data:         map[string]any{},
		})
	}
	if _, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates:           updates,
	}); err != nil {
		t.Fatalf("create inventory fixture resources: %v", err)
	}
	if _, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{
			{
				ResourceType: "github-session",
				ResourceID:   "github-session-1",
				Action:       "update",
				State:        "login_required",
				Data:         map[string]any{},
			},
			{
				ResourceType: "github-session",
				ResourceID:   "github-session-2",
				Action:       "quarantine",
				State:        "suspended",
				Data:         map[string]any{},
			},
			{
				ResourceType: "github-session",
				ResourceID:   "github-session-3",
				Action:       "release",
				State:        "released",
				Data:         map[string]any{},
			},
		},
	}); err != nil {
		t.Fatalf("classify inventory fixture resources: %v", err)
	}
	if _, err := fixture.jobService.AcquireLease(context.Background(), jobs.AcquireLeaseInput{
		ID:             "lease-inventory-fixture",
		ResourceType:   "github-session",
		ResourceID:     "github-session-4",
		OwnerJobID:     fixture.job.ID,
		OwnerAttemptID: fixture.attempt.ID,
		TTL:            time.Minute,
	}); err != nil {
		t.Fatalf("lease inventory fixture resource: %v", err)
	}

	usable, err := fixture.store.CountUsable(context.Background(), "github-session")
	if err != nil {
		t.Fatalf("count usable resources: %v", err)
	}
	if usable != 1 {
		t.Fatalf("usable resources=%d want 1", usable)
	}
	fixture.now = fixture.now.Add(2 * time.Minute)
	usable, err = fixture.store.CountUsable(context.Background(), "github-session")
	if err != nil {
		t.Fatalf("count usable resources after lease expiry: %v", err)
	}
	if usable != 2 {
		t.Fatalf("usable resources after lease expiry=%d want 2", usable)
	}
}
