package pipeline

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestConcurrentCompatibilityClaimLosesBeforeOTPResolution(t *testing.T) {
	ctx := context.Background()
	databaseHandle, err := database.Open(
		ctx, filepath.Join(t.TempDir(), "claim.db"), database.Options{MaxOpenConnections: 8},
	)
	if err != nil {
		t.Fatalf("open concurrent claim database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	revision, err := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{},
	).CreateRevision(ctx, "compatibility-claim", "v1", map[string]any{"protocol": "gh-session"})
	if err != nil {
		t.Fatalf("create concurrent claim profile: %v", err)
	}
	jobService := jobs.NewService(databaseHandle, jobs.ServiceOptions{})
	type owner struct {
		job     jobs.Job
		attempt jobs.Attempt
		runRoot string
	}
	owners := make([]owner, 2)
	for index := range owners {
		job, err := jobService.CreateJob(ctx, jobs.CreateJobInput{
			IdempotencyKey: strings.Repeat(fmt.Sprintf("%d", index+1), 64),
			Protocol:       "gh-session", JobType: "github.session.produce",
			ProfileRevisionID: revision.ID, ResolvedConfig: map[string]any{},
		})
		if err != nil {
			t.Fatalf("create concurrent claim job %d: %v", index, err)
		}
		attempt, err := jobService.StartAttempt(ctx, job.ID)
		if err != nil {
			t.Fatalf("start concurrent claim attempt %d: %v", index, err)
		}
		owners[index] = owner{job: job, attempt: attempt, runRoot: otpRunDirectory(t)}
	}

	t.Setenv("FIXTURE_CONCURRENT_OTP", "731946")
	resolver := &countingOTPResolver{value: []byte("731946")}
	store := resources.NewStore(databaseHandle, resources.StoreOptions{})
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	outcomes := make(chan concurrentClaimOutcome, 2)
	for index, current := range owners {
		index, current := index, current
		go func() {
			provider := &recordingOTPProvider{
				modes:   map[string]bool{"live": true},
				prepare: OTPPrepareResult{Snapshot: "concurrent-snapshot"},
				claim: OTPClaimResult{
					SecretReference: secrets.Reference{Scheme: secrets.SchemeEnv, Locator: "FIXTURE_CONCURRENT_OTP"},
					ResourceUpdates: []contracts.ResourceUpdate{{
						ResourceType: "mail-message",
						ResourceID: compatibilityMailMessageResourceID(
							"mailbox-concurrent", "message-concurrent",
						),
						Action: "create", State: "claimed",
						Data: map[string]any{
							"mailboxResourceId": "mailbox-concurrent",
							"messageId":         "message-concurrent",
						},
					}},
				},
			}
			deadline := time.Now().Add(5 * time.Second)
			var response attemptbroker.Response
			var exchangeErr error
			runErr := runWithGitHubOTPBroker(ctx, GitHubOTPBrokerInput{
				Mode: "live", ProviderTask: "mail.otp.poll",
				Purpose: attemptbroker.PurposeGitHubSignup,
				JobID:   current.job.ID, AttemptID: current.attempt.ID,
				ProfileRevisionID: revision.ID, ResolvedConfigJSON: "{}",
				RunDirectory: current.runRoot, IdentityRef: fmt.Sprintf("identity-concurrent-%d", index),
				MailboxLease: contracts.ResourceLease{
					LeaseID: fmt.Sprintf("lease-concurrent-%d", index), ResourceType: "mailbox",
					ResourceID: "mailbox-concurrent", ExpiresAt: deadline.Add(time.Second),
				},
				AddressSecretReference: secrets.Reference{Scheme: secrets.SchemeEnv, Locator: "FIXTURE_CONCURRENT_ADDRESS"},
				Deadline:               deadline, Provider: provider, Resolver: resolver,
				ApplyUpdates: func(applyContext context.Context, updates []contracts.ResourceUpdate) error {
					ready <- struct{}{}
					select {
					case <-release:
					case <-applyContext.Done():
						return applyContext.Err()
					}
					_, err := store.Apply(applyContext, resources.ApplyInput{
						JobID: current.job.ID, AttemptID: current.attempt.ID,
						ProfileRevisionID: revision.ID, RunDirectory: current.runRoot,
						Updates: updates,
					})
					return err
				},
			}, func(_ context.Context, runtimeSecrets map[string][]byte) error {
				response, exchangeErr = exchangeOTPBroker(
					current.runRoot, runtimeSecrets[GitHubBrokerTokenInput()],
					fmt.Sprintf("identity-concurrent-%d", index),
				)
				return exchangeErr
			})
			outcomes <- concurrentClaimOutcome{
				response: response, runErr: runErr, exchangeErr: exchangeErr,
			}
		}()
	}
	for index := 0; index < 2; index++ {
		select {
		case <-ready:
		case <-time.After(3 * time.Second):
			close(release)
			t.Fatal("concurrent claims did not reach the persistence barrier")
		}
	}
	close(release)

	succeeded := 0
	conflicted := 0
	for index := 0; index < 2; index++ {
		select {
		case outcome := <-outcomes:
			if outcome.runErr != nil || outcome.exchangeErr != nil {
				t.Fatalf("concurrent claim outcome=%#v", outcome)
			}
			if outcome.response.OK && outcome.response.Code == "731946" {
				succeeded++
				continue
			}
			if !outcome.response.OK && outcome.response.Error != nil &&
				outcome.response.Error.Category == "fatal" &&
				outcome.response.Error.ReasonCode == "provider_failed" {
				conflicted++
				continue
			}
			t.Fatalf("unexpected concurrent claim response=%#v", outcome.response)
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent claim broker did not finish")
		}
	}
	if succeeded != 1 || conflicted != 1 || resolver.calls.Load() != 1 {
		t.Fatalf(
			"concurrent claim succeeded=%d conflicted=%d resolver_calls=%d",
			succeeded, conflicted, resolver.calls.Load(),
		)
	}
	messageIDs, err := store.MailMessageIDs(ctx, "mailbox-concurrent", 2)
	if err != nil || len(messageIDs) != 1 || messageIDs[0] != "message-concurrent" {
		t.Fatalf("persisted concurrent claims=%#v error=%v", messageIDs, err)
	}
}

type concurrentClaimOutcome struct {
	response    attemptbroker.Response
	runErr      error
	exchangeErr error
}

type countingOTPResolver struct {
	value []byte
	calls atomic.Int32
}

func (resolver *countingOTPResolver) Resolve(context.Context, secrets.Reference) ([]byte, error) {
	resolver.calls.Add(1)
	return append([]byte(nil), resolver.value...), nil
}

func exchangeOTPBroker(
	runDirectory string,
	token []byte,
	identityRef string,
) (attemptbroker.Response, error) {
	connection, err := net.DialTimeout(
		"unix", filepath.Join(runDirectory, filepath.FromSlash(attemptbroker.SocketRelativePath)),
		time.Second,
	)
	if err != nil {
		return attemptbroker.Response{}, err
	}
	defer connection.Close()
	request := map[string]string{
		"schemaVersion": "v1", "operation": attemptbroker.OperationMailOTPPoll,
		"capabilityToken": string(token), "identityRef": identityRef,
		"purpose": attemptbroker.PurposeGitHubSignup,
	}
	frame, err := json.Marshal(request)
	if err != nil {
		return attemptbroker.Response{}, err
	}
	if _, err := connection.Write(append(frame, '\n')); err != nil {
		return attemptbroker.Response{}, err
	}
	responseFrame, err := bufio.NewReader(io.LimitReader(
		connection, attemptbroker.MaxFrameBytes+2,
	)).ReadBytes('\n')
	if err != nil {
		return attemptbroker.Response{}, err
	}
	if len(responseFrame) < 2 || len(responseFrame) > attemptbroker.MaxFrameBytes+1 {
		return attemptbroker.Response{}, fmt.Errorf("invalid broker response frame")
	}
	var response attemptbroker.Response
	if err := json.Unmarshal(responseFrame[:len(responseFrame)-1], &response); err != nil {
		return attemptbroker.Response{}, err
	}
	return response, nil
}
