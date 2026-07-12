package resources

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
)

func TestLeaseUsableReturnsOneActiveResourcePerAttemptIdempotently(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	firstArtifact := fixture.writeArtifact(t, "artifacts/github-session-a.json")
	secondArtifact := fixture.writeArtifact(t, "artifacts/github-session-b.json")
	if _, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{
			{
				ResourceType: "github-session",
				ResourceID:   "github-session-a",
				Action:       "create",
				State:        "active",
				Data: map[string]any{
					"storageStateArtifactRef": "artifacts/github-session-a.json",
				},
			},
			{
				ResourceType: "github-session",
				ResourceID:   "github-session-b",
				Action:       "create",
				State:        "active",
				Data: map[string]any{
					"storageStateArtifactRef": "artifacts/github-session-b.json",
				},
			},
		},
	}); err != nil {
		t.Fatalf("create lease fixture resources: %v", err)
	}
	owners := []struct {
		job     jobs.Job
		attempt jobs.Attempt
	}{
		createLeaseOwner(t, fixture, "c"),
		createLeaseOwner(t, fixture, "d"),
		createLeaseOwner(t, fixture, "e"),
	}
	leaseInput := func(ownerIndex int) LeaseUsableInput {
		return LeaseUsableInput{
			ResourceType:   "github-session",
			OwnerJobID:     owners[ownerIndex].job.ID,
			OwnerAttemptID: owners[ownerIndex].attempt.ID,
			TTL:            5 * time.Minute,
			Metadata:       map[string]any{"purpose": "oauth-consume"},
		}
	}

	first, err := fixture.store.LeaseUsable(context.Background(), leaseInput(0))
	if err != nil {
		t.Fatalf("lease first usable resource: %v", err)
	}
	repeated, err := fixture.store.LeaseUsable(context.Background(), leaseInput(0))
	if err != nil {
		t.Fatalf("repeat first usable resource lease: %v", err)
	}
	second, err := fixture.store.LeaseUsable(context.Background(), leaseInput(1))
	if err != nil {
		t.Fatalf("lease second usable resource: %v", err)
	}
	if first.Resource.ID != "github-session-a" ||
		first.Resource.MaterialRef != "file://"+firstArtifact ||
		second.Resource.ID != "github-session-b" ||
		second.Resource.MaterialRef != "file://"+secondArtifact ||
		first.Lease.ID != repeated.Lease.ID ||
		first.Resource.ID != repeated.Resource.ID {
		t.Fatalf("leased resources first=%#v repeated=%#v second=%#v", first, repeated, second)
	}
	if _, err := fixture.store.LeaseUsable(context.Background(), leaseInput(2)); !errors.Is(err, ErrNoUsableResource) {
		t.Fatalf("exhausted resource lease error=%v want ErrNoUsableResource", err)
	}
	if _, err := fixture.jobService.ReleaseLease(
		context.Background(),
		first.Lease.ID,
		owners[0].attempt.ID,
		"oauth-complete",
	); err != nil {
		t.Fatalf("release first usable resource: %v", err)
	}
	reacquired, err := fixture.store.LeaseUsable(context.Background(), leaseInput(2))
	if err != nil {
		t.Fatalf("reacquire released usable resource: %v", err)
	}
	if reacquired.Resource.ID != first.Resource.ID {
		t.Fatalf("reacquired resource=%q want %q", reacquired.Resource.ID, first.Resource.ID)
	}
}

func TestLeaseUsableConcurrentCallersAssignResourceOnce(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	if _, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-concurrent",
			Action:       "create",
			State:        "active",
			Data:         map[string]any{},
		}},
	}); err != nil {
		t.Fatalf("create concurrent lease fixture: %v", err)
	}
	characters := []string{"0", "1", "2", "3", "4", "5", "6", "7"}
	owners := make([]struct {
		job     jobs.Job
		attempt jobs.Attempt
	}, 0, len(characters))
	for _, character := range characters {
		owners = append(owners, createLeaseOwner(t, fixture, character))
	}
	type leaseResult struct {
		leased LeasedResource
		err    error
	}
	start := make(chan struct{})
	results := make(chan leaseResult, len(owners))
	for _, owner := range owners {
		owner := owner
		go func() {
			<-start
			leased, err := fixture.store.LeaseUsable(context.Background(), LeaseUsableInput{
				ResourceType:   "github-session",
				OwnerJobID:     owner.job.ID,
				OwnerAttemptID: owner.attempt.ID,
				TTL:            5 * time.Minute,
			})
			results <- leaseResult{leased: leased, err: err}
		}()
	}
	close(start)
	successes := 0
	for range owners {
		result := <-results
		switch {
		case result.err == nil:
			successes++
			if result.leased.Resource.ID != "github-session-concurrent" {
				t.Fatalf("concurrent leased resource=%#v", result.leased)
			}
		case errors.Is(result.err, ErrNoUsableResource):
		default:
			t.Fatalf("concurrent resource lease error=%v", result.err)
		}
	}
	if successes != 1 {
		t.Fatalf("concurrent lease successes=%d want 1", successes)
	}
}

func TestGitHubLiveLeaseExactRequiresTheNamedActiveResourceAndIsIdempotent(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	if _, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{
			{ResourceType: "proxy", ResourceID: "proxy-live-exact", Action: "create", State: "active", Data: map[string]any{}},
			{ResourceType: "proxy", ResourceID: "proxy-live-inactive", Action: "create", State: "cooldown", Data: map[string]any{}},
		},
	}); err != nil {
		t.Fatalf("create exact lease resources: %v", err)
	}
	firstOwner := createLeaseOwner(t, fixture, "f")
	secondOwner := createLeaseOwner(t, fixture, "9")
	input := LeaseExactInput{
		ResourceType: "proxy", ResourceID: "proxy-live-exact",
		OwnerJobID: firstOwner.job.ID, OwnerAttemptID: firstOwner.attempt.ID,
		TTL: 5 * time.Minute, Metadata: map[string]any{"purpose": "github-production"},
	}

	first, err := fixture.store.LeaseExact(context.Background(), input)
	if err != nil {
		t.Fatalf("lease exact proxy: %v", err)
	}
	repeated, err := fixture.store.LeaseExact(context.Background(), input)
	if err != nil {
		t.Fatalf("repeat exact proxy lease: %v", err)
	}
	if first.Resource.ID != input.ResourceID || first.Lease.ID != repeated.Lease.ID {
		t.Fatalf("exact leases first=%#v repeated=%#v", first, repeated)
	}

	contender := input
	contender.OwnerJobID = secondOwner.job.ID
	contender.OwnerAttemptID = secondOwner.attempt.ID
	if _, err := fixture.store.LeaseExact(context.Background(), contender); !errors.Is(err, ErrNoUsableResource) {
		t.Fatalf("contended exact resource error=%v want ErrNoUsableResource", err)
	}
	for _, unavailable := range []LeaseExactInput{
		{
			ResourceType: "proxy", ResourceID: "proxy-live-inactive",
			OwnerJobID: secondOwner.job.ID, OwnerAttemptID: secondOwner.attempt.ID, TTL: time.Minute,
		},
		{
			ResourceType: "mailbox", ResourceID: "proxy-live-exact",
			OwnerJobID: secondOwner.job.ID, OwnerAttemptID: secondOwner.attempt.ID, TTL: time.Minute,
		},
		{
			ResourceType: "proxy", ResourceID: "proxy-live-missing",
			OwnerJobID: secondOwner.job.ID, OwnerAttemptID: secondOwner.attempt.ID, TTL: time.Minute,
		},
	} {
		if _, err := fixture.store.LeaseExact(context.Background(), unavailable); !errors.Is(err, ErrNoUsableResource) {
			t.Fatalf("unavailable exact resource %#v error=%v", unavailable, err)
		}
	}
}

func TestGitHubLiveLeaseExactConcurrentAttemptsAssignNamedResourceOnce(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	if _, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID: fixture.job.ID, AttemptID: fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture", RunDirectory: fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "mailbox", ResourceID: "mailbox-live-concurrent",
			Action: "create", State: "active", Data: map[string]any{},
		}},
	}); err != nil {
		t.Fatalf("create exact concurrent resource: %v", err)
	}
	owners := make([]struct {
		job     jobs.Job
		attempt jobs.Attempt
	}, 0, 8)
	for _, character := range []string{"0", "1", "2", "3", "4", "5", "6", "7"} {
		owners = append(owners, createLeaseOwner(t, fixture, character))
	}
	type result struct {
		leased LeasedResource
		err    error
	}
	start := make(chan struct{})
	results := make(chan result, len(owners))
	for _, owner := range owners {
		owner := owner
		go func() {
			<-start
			leased, err := fixture.store.LeaseExact(context.Background(), LeaseExactInput{
				ResourceType: "mailbox", ResourceID: "mailbox-live-concurrent",
				OwnerJobID: owner.job.ID, OwnerAttemptID: owner.attempt.ID, TTL: time.Minute,
			})
			results <- result{leased: leased, err: err}
		}()
	}
	close(start)
	successes := 0
	for range owners {
		item := <-results
		switch {
		case item.err == nil:
			successes++
			if item.leased.Resource.ID != "mailbox-live-concurrent" {
				t.Fatalf("concurrent exact lease=%#v", item.leased)
			}
		case errors.Is(item.err, ErrNoUsableResource):
		default:
			t.Fatalf("concurrent exact lease error=%v", item.err)
		}
	}
	if successes != 1 {
		t.Fatalf("concurrent exact lease successes=%d want 1", successes)
	}
}

func createLeaseOwner(
	t *testing.T,
	fixture *resourceStoreFixture,
	idempotencyCharacter string,
) struct {
	job     jobs.Job
	attempt jobs.Attempt
} {
	t.Helper()
	job, err := fixture.jobService.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey:    strings.Repeat(idempotencyCharacter, 64),
		Protocol:          "gh-session",
		JobType:           "site.oauth.consume",
		ProfileRevisionID: "profile-resource-fixture",
		ResolvedConfig:    map[string]any{},
	})
	if err != nil {
		t.Fatalf("create lease owner job: %v", err)
	}
	attempt, err := fixture.jobService.StartAttempt(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("start lease owner attempt: %v", err)
	}
	return struct {
		job     jobs.Job
		attempt jobs.Attempt
	}{job: job, attempt: attempt}
}
