package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestOTPProviderPreparesBeforeDispatchPollsAfterRequestAndWipesMemory(t *testing.T) {
	runDirectory := otpRunDirectory(t)
	events := &lockedEvents{}
	codeBuffer := []byte("86427531\r\n")
	resolver := &otpResolver{value: codeBuffer, events: events}
	provider := &recordingOTPProvider{
		modes:  map[string]bool{"fixture": true},
		events: events,
		prepare: OTPPrepareResult{
			Snapshot: "snapshot-fixture",
			ResourceUpdates: []contracts.ResourceUpdate{{
				ResourceType: "mailbox", ResourceID: "mailbox-fixture",
				Action: "update", State: "prepared", Data: map[string]any{},
			}},
		},
		claim: OTPClaimResult{
			SecretReference: secrets.Reference{
				Scheme: secrets.SchemeFile, Locator: filepath.Join(runDirectory, "otp.secret"),
			},
			ResourceUpdates: []contracts.ResourceUpdate{{
				ResourceType: "mail-message", ResourceID: "message-fixture",
				Action: "create", State: "claimed", Data: map[string]any{},
			}},
		},
	}
	redactor := &recordingOTPRedactor{}
	var dispatchToken []byte
	var applied [][]contracts.ResourceUpdate
	err := runWithGitHubOTPBroker(context.Background(), GitHubOTPBrokerInput{
		Mode:         "fixture",
		Purpose:      attemptbroker.PurposeGitHubSignup,
		RunDirectory: runDirectory,
		IdentityRef:  "identity-pipeline-otp",
		Deadline:     time.Now().Add(2 * time.Second),
		Provider:     provider,
		Resolver:     resolver,
		Redactor:     redactor,
		Random:       bytes.NewReader(bytes.Repeat([]byte{0x42}, 64)),
		ApplyUpdates: func(_ context.Context, updates []contracts.ResourceUpdate) error {
			events.add("apply:" + updates[0].State)
			applied = append(applied, updates)
			return nil
		},
	}, func(_ context.Context, runtimeSecrets map[string][]byte) error {
		events.add("dispatch")
		if _, exists := runtimeSecrets[GitHubChallengeBrokerTokenInput()]; exists {
			t.Fatal("unselected challenge provider received a capability token")
		}
		dispatchToken = runtimeSecrets[GitHubBrokerTokenInput()]
		response := pipelineBrokerExchange(t, runDirectory, dispatchToken, "identity-pipeline-otp")
		if !response.OK || response.Code != "86427531" {
			t.Fatalf("pipeline broker response=%#v", response)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("run OTP broker pipeline: %v", err)
	}
	wantEvents := []string{
		"prepare", "apply:prepared", "dispatch", "poll:github-signup",
		"apply:claimed", "resolve",
	}
	if !reflect.DeepEqual(events.values(), wantEvents) {
		t.Fatalf("OTP pipeline events=%#v want %#v", events.values(), wantEvents)
	}
	if len(applied) != 2 || provider.pollCalls != 1 || provider.prepareCalls != 1 {
		t.Fatalf("prepare=%d poll=%d updates=%#v", provider.prepareCalls, provider.pollCalls, applied)
	}
	if !allOTPZero(codeBuffer) || !allOTPZero(dispatchToken) {
		t.Fatalf("OTP code or capability token buffer was not wiped")
	}
	if !redactor.sawCode || !redactor.sawToken {
		t.Fatalf("controller redactor registrations=%#v", redactor.values)
	}
	if _, statErr := os.Lstat(filepath.Join(runDirectory, "broker")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("OTP broker filesystem remains: %v", statErr)
	}
}

func TestGitHubAttemptBrokerComposesChallengeThenOTPWithIndependentTokens(t *testing.T) {
	runDirectory := otpRunDirectory(t)
	events := &lockedEvents{}
	otpProvider := &recordingOTPProvider{
		modes: map[string]bool{"live": true}, events: events,
		prepare: OTPPrepareResult{Snapshot: "snapshot-live"},
		claim: OTPClaimResult{SecretReference: secrets.Reference{
			Scheme: secrets.SchemeEnv, Locator: "FIXTURE_CHALLENGE_OTP",
		}},
	}
	challengeProvider := &recordingChallengeProvider{events: events}
	challengeAttempt := &recordingChallengeAttempt{events: events}
	challengeProvider.attempt = challengeAttempt
	challengeToken := []byte(nil)
	otpToken := []byte(nil)
	err := runWithGitHubOTPBroker(context.Background(), GitHubOTPBrokerInput{
		Mode: "live", ProviderTask: "mail.otp.poll",
		Purpose: attemptbroker.PurposeGitHubSignup,
		JobID:   "job-challenge", AttemptID: "attempt-challenge",
		ProfileRevisionID: "profile-challenge", ResolvedConfigJSON: `{"config":{}}`,
		RunDirectory: runDirectory, IdentityRef: "identity-challenge",
		MailboxLease: contracts.ResourceLease{
			LeaseID: "lease-mailbox", ResourceType: "mailbox", ResourceID: "mailbox-live",
			ExpiresAt: time.Now().Add(time.Minute),
		},
		AddressSecretReference: secrets.Reference{Scheme: secrets.SchemeEnv, Locator: "FIXTURE_ADDRESS"},
		Deadline:               time.Now().Add(2 * time.Second),
		Provider:               otpProvider, Resolver: &otpResolver{value: []byte("86427531")},
		ChallengeProvider: challengeProvider,
		BrowserProxy:      BrowserProxyBinding{Policy: "direct"},
		Random: bytes.NewReader(append(
			bytes.Repeat([]byte{0x52}, 32), bytes.Repeat([]byte{0x63}, 32)...,
		)),
	}, func(_ context.Context, runtimeSecrets map[string][]byte) error {
		events.add("dispatch")
		challengeToken = runtimeSecrets[GitHubChallengeBrokerTokenInput()]
		otpToken = runtimeSecrets[GitHubBrokerTokenInput()]
		challengeResponse := pipelineChallengeExchange(
			t, runDirectory, challengeToken, "identity-challenge",
		)
		if !challengeResponse.OK || challengeResponse.Solution == nil ||
			challengeResponse.Solution.Token != "FIXTURE.CHALLENGE.TOKEN" {
			t.Fatalf("challenge response=%#v", challengeResponse)
		}
		otpResponse := pipelineBrokerExchange(t, runDirectory, otpToken, "identity-challenge")
		if !otpResponse.OK || otpResponse.Code != "86427531" {
			t.Fatalf("OTP response=%#v", otpResponse)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("run composed attempt broker: %v", err)
	}
	if challengeProvider.prepareCalls != 1 || challengeAttempt.solveCalls != 1 ||
		otpProvider.prepareCalls != 1 || otpProvider.pollCalls != 1 {
		t.Fatalf("calls challenge prepare=%d solve=%d OTP prepare=%d poll=%d",
			challengeProvider.prepareCalls, challengeAttempt.solveCalls,
			otpProvider.prepareCalls, otpProvider.pollCalls)
	}
	wantEvents := []string{"challenge-prepare", "prepare", "dispatch", "challenge-solve", "poll:github-signup"}
	if !reflect.DeepEqual(events.values(), wantEvents) {
		t.Fatalf("composed broker events=%#v want %#v", events.values(), wantEvents)
	}
	if !allOTPZero(challengeToken) || !allOTPZero(otpToken) {
		t.Fatal("operation capability buffers were not wiped")
	}
}

func TestGitHubAttemptBrokerMergesAndWipesInitialRuntimeSecrets(t *testing.T) {
	runDirectory := otpRunDirectory(t)
	provider := &recordingOTPProvider{
		modes:   map[string]bool{"fixture": true},
		prepare: OTPPrepareResult{Snapshot: "snapshot-fixture"},
	}
	pinnedProxy := []byte(liveProxyValue)
	var dispatchedProxy []byte
	err := runWithGitHubOTPBroker(context.Background(), GitHubOTPBrokerInput{
		Mode: "fixture", Purpose: attemptbroker.PurposeGitHubSignup,
		RunDirectory: runDirectory, IdentityRef: "identity-pinned-runtime",
		Deadline: time.Now().Add(2 * time.Second), Provider: provider,
		Resolver: &otpResolver{value: []byte("123456")},
		Random:   bytes.NewReader(bytes.Repeat([]byte{0x45}, 64)),
		InitialRuntimeSecrets: map[string][]byte{
			githubProxyInput: pinnedProxy,
		},
	}, func(_ context.Context, runtimeSecrets map[string][]byte) error {
		if len(runtimeSecrets[GitHubBrokerTokenInput()]) == 0 ||
			!bytes.Equal(runtimeSecrets[githubProxyInput], pinnedProxy) {
			t.Fatalf("merged runtime secrets=%#v", runtimeSecrets)
		}
		dispatchedProxy = runtimeSecrets[githubProxyInput]
		return nil
	})
	if err != nil {
		t.Fatalf("run broker with initial runtime secret: %v", err)
	}
	if !allOTPZero(pinnedProxy) || !allOTPZero(dispatchedProxy) {
		t.Fatal("initial runtime proxy was not wiped after dispatch")
	}
}

func TestOTPProviderFailureIsTypedAndDoesNotExposeProviderText(t *testing.T) {
	runDirectory := otpRunDirectory(t)
	provider := &recordingOTPProvider{
		modes: map[string]bool{"fixture": true},
		pollError: &OTPProviderError{
			Category: "transient_network", ReasonCode: "provider_timeout",
		},
	}
	var response attemptbroker.Response
	err := runWithGitHubOTPBroker(context.Background(), GitHubOTPBrokerInput{
		Mode: "fixture", RunDirectory: runDirectory, IdentityRef: "identity-pipeline-otp",
		Purpose:  attemptbroker.PurposeGitHubSignup,
		Deadline: time.Now().Add(2 * time.Second), Provider: provider,
		Resolver: &otpResolver{value: []byte("123456")},
		Random:   bytes.NewReader(bytes.Repeat([]byte{0x43}, 64)),
	}, func(_ context.Context, runtimeSecrets map[string][]byte) error {
		response = pipelineBrokerExchange(
			t, runDirectory, runtimeSecrets[GitHubBrokerTokenInput()], "identity-pipeline-otp",
		)
		return nil
	})
	if err != nil {
		t.Fatalf("run provider failure broker: %v", err)
	}
	if response.OK || response.Error == nil || response.Error.Category != "transient_network" ||
		response.Error.ReasonCode != "provider_timeout" {
		t.Fatalf("typed provider response=%#v", response)
	}
}

func TestUnavailableLiveOTPProviderStopsBeforePrepareAndDispatch(t *testing.T) {
	provider := &recordingOTPProvider{modes: map[string]bool{"fixture": true}}
	dispatchCalls := 0
	err := runWithGitHubOTPBroker(context.Background(), GitHubOTPBrokerInput{
		Mode: "live", RunDirectory: otpRunDirectory(t), IdentityRef: "identity-live",
		Deadline: time.Now().Add(time.Minute), Provider: provider,
	}, func(context.Context, map[string][]byte) error {
		dispatchCalls++
		return nil
	})
	if !errors.Is(err, ErrOTPProviderUnavailable) {
		t.Fatalf("unavailable live provider error=%v", err)
	}
	if provider.prepareCalls != 0 || provider.pollCalls != 0 || dispatchCalls != 0 {
		t.Fatalf("unavailable provider prepare=%d poll=%d dispatch=%d",
			provider.prepareCalls, provider.pollCalls, dispatchCalls)
	}
}

func TestFixtureOTPProviderIsFixtureOnly(t *testing.T) {
	provider := NewFixtureOTPProvider(secrets.Reference{
		Scheme: secrets.SchemeEnv, Locator: "FIXTURE_DELAYED_OTP",
	})
	if !provider.SupportsMode("fixture") || provider.SupportsMode("live") {
		t.Fatalf("fixture provider advertised an invalid mode")
	}
	prepared, err := provider.Prepare(context.Background(), OTPPrepareInput{
		IdentityRef: "identity-fixture", Deadline: time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("prepare fixture OTP provider: %v", err)
	}
	claim, err := provider.PollAndClaim(context.Background(), OTPPollInput{
		IdentityRef: "identity-fixture", Purpose: attemptbroker.PurposeGitHubSignup,
		Deadline: time.Now().Add(time.Minute), Snapshot: prepared.Snapshot,
	})
	if err != nil || claim.SecretReference.String() != "env://FIXTURE_DELAYED_OTP" {
		t.Fatalf("fixture OTP claim=%#v error=%v", claim, err)
	}
}

func otpRunDirectory(t *testing.T) string {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "keypool-otp-")
	if err != nil {
		t.Fatalf("create short OTP run directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	if err := os.Chmod(directory, 0o700); err != nil {
		t.Fatalf("restrict OTP run directory: %v", err)
	}
	return directory
}

func pipelineBrokerExchange(
	t *testing.T,
	runDirectory string,
	token []byte,
	identityRef string,
) attemptbroker.Response {
	t.Helper()
	connection, err := net.DialTimeout(
		"unix", filepath.Join(runDirectory, filepath.FromSlash(attemptbroker.SocketRelativePath)), time.Second,
	)
	if err != nil {
		t.Fatalf("dial pipeline OTP broker: %v", err)
	}
	defer connection.Close()
	request := map[string]string{
		"schemaVersion": "v1", "operation": attemptbroker.OperationMailOTPPoll,
		"capabilityToken": string(token), "identityRef": identityRef,
		"purpose": attemptbroker.PurposeGitHubSignup,
	}
	frame, _ := json.Marshal(request)
	if _, err := connection.Write(append(frame, '\n')); err != nil {
		t.Fatalf("write pipeline OTP request: %v", err)
	}
	responseFrame, err := bufio.NewReader(io.LimitReader(
		connection, attemptbroker.MaxFrameBytes+2,
	)).ReadBytes('\n')
	if err != nil {
		t.Fatalf("read pipeline OTP response: %v", err)
	}
	var response attemptbroker.Response
	if err := json.Unmarshal(responseFrame[:len(responseFrame)-1], &response); err != nil {
		t.Fatalf("decode pipeline OTP response: %v", err)
	}
	return response
}

func pipelineChallengeExchange(
	t *testing.T,
	runDirectory string,
	token []byte,
	identityRef string,
) attemptbroker.Response {
	t.Helper()
	connection, err := net.DialTimeout(
		"unix", filepath.Join(runDirectory, filepath.FromSlash(attemptbroker.SocketRelativePath)), time.Second,
	)
	if err != nil {
		t.Fatalf("dial pipeline challenge broker: %v", err)
	}
	defer connection.Close()
	request := map[string]any{
		"schemaVersion": "v1", "operation": attemptbroker.OperationChallengeSolve,
		"capabilityToken": string(token), "identityRef": identityRef,
		"purpose": attemptbroker.PurposeGitHubSignup,
		"challenge": map[string]any{
			"schemaVersion": "v1", "type": attemptbroker.ChallengeTurnstile,
			"websiteURL": "https://github.com/signup", "siteKey": "0x4AAAAAAFixtureKey",
		},
	}
	frame, _ := json.Marshal(request)
	if _, err := connection.Write(append(frame, '\n')); err != nil {
		t.Fatalf("write pipeline challenge request: %v", err)
	}
	responseFrame, err := bufio.NewReader(io.LimitReader(
		connection, attemptbroker.MaxFrameBytes+2,
	)).ReadBytes('\n')
	if err != nil {
		t.Fatalf("read pipeline challenge response: %v", err)
	}
	var response attemptbroker.Response
	if err := json.Unmarshal(responseFrame[:len(responseFrame)-1], &response); err != nil {
		t.Fatalf("decode pipeline challenge response: %v", err)
	}
	return response
}

type recordingOTPProvider struct {
	modes        map[string]bool
	events       *lockedEvents
	prepare      OTPPrepareResult
	claim        OTPClaimResult
	prepareError error
	pollError    error
	prepareCalls int
	pollCalls    int
}

type recordingChallengeProvider struct {
	events       *lockedEvents
	attempt      ChallengeAttempt
	prepareCalls int
}

func (provider *recordingChallengeProvider) Prepare(
	_ context.Context,
	input ChallengePrepareInput,
) (ChallengeAttempt, error) {
	provider.prepareCalls++
	if provider.events != nil {
		provider.events.add("challenge-prepare")
	}
	if input.Mode != "live" || input.IdentityRef != "identity-challenge" ||
		input.BrowserProxy.Policy != "direct" {
		return nil, ErrChallengeProviderFailed
	}
	return provider.attempt, nil
}

type recordingChallengeAttempt struct {
	events     *lockedEvents
	solveCalls int
}

func (attempt *recordingChallengeAttempt) Solve(
	_ context.Context,
	request attemptbroker.ChallengeRequest,
) (attemptbroker.ChallengeSolution, error) {
	attempt.solveCalls++
	if attempt.events != nil {
		attempt.events.add("challenge-solve")
	}
	if request.Challenge.Type != attemptbroker.ChallengeTurnstile {
		return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
			"unsupported_capability", "unsupported",
		)
	}
	return attemptbroker.ChallengeSolution{
		Kind: attemptbroker.SolutionToken, Token: []byte("FIXTURE.CHALLENGE.TOKEN"),
	}, nil
}

func (provider *recordingOTPProvider) SupportsMode(mode string) bool {
	return provider != nil && provider.modes[mode]
}

func (provider *recordingOTPProvider) Prepare(
	_ context.Context,
	_ OTPPrepareInput,
) (OTPPrepareResult, error) {
	provider.prepareCalls++
	if provider.events != nil {
		provider.events.add("prepare")
	}
	return provider.prepare, provider.prepareError
}

func (provider *recordingOTPProvider) PollAndClaim(
	_ context.Context,
	input OTPPollInput,
) (OTPClaimResult, error) {
	provider.pollCalls++
	if provider.events != nil {
		provider.events.add("poll:" + input.Purpose)
	}
	return provider.claim, provider.pollError
}

type otpResolver struct {
	value  []byte
	events *lockedEvents
}

func (resolver *otpResolver) Resolve(context.Context, secrets.Reference) ([]byte, error) {
	if resolver.events != nil {
		resolver.events.add("resolve")
	}
	return resolver.value, nil
}

type recordingOTPRedactor struct {
	mutex    sync.Mutex
	values   [][]byte
	sawToken bool
	sawCode  bool
}

func (redactor *recordingOTPRedactor) AddSecret(value []byte) {
	redactor.mutex.Lock()
	defer redactor.mutex.Unlock()
	copyValue := append([]byte(nil), value...)
	redactor.values = append(redactor.values, copyValue)
	if bytes.Equal(copyValue, []byte("86427531")) {
		redactor.sawCode = true
	} else if len(copyValue) >= 32 {
		redactor.sawToken = true
	}
}

func (redactor *recordingOTPRedactor) RedactString(value string) string { return value }

type lockedEvents struct {
	mutex sync.Mutex
	items []string
}

func (events *lockedEvents) add(value string) {
	events.mutex.Lock()
	defer events.mutex.Unlock()
	events.items = append(events.items, value)
}

func (events *lockedEvents) values() []string {
	events.mutex.Lock()
	defer events.mutex.Unlock()
	return append([]string(nil), events.items...)
}

func allOTPZero(value []byte) bool {
	for _, item := range value {
		if item != 0 {
			return false
		}
	}
	return true
}
