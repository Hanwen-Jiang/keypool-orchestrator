package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var (
	ErrOTPProviderUnavailable = errors.New("OTP provider mode is unavailable")
	ErrOTPProviderFailed      = errors.New("OTP provider operation failed")
	otpIdentityPattern        = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
)

func GitHubBrokerTokenInput() string {
	return strings.Join([]string{"github", "broker", "token"}, ".")
}

func GitHubChallengeBrokerTokenInput() string {
	return strings.Join([]string{"github", "broker", "challenge", "token"}, ".")
}

type OTPPrepareInput struct {
	Mode                   string
	ProviderTask           string
	Purpose                string
	JobID                  string
	AttemptID              string
	ProfileRevisionID      string
	RunDirectory           string
	ResolvedConfigJSON     string
	IdentityRef            string
	MailboxLease           contracts.ResourceLease
	AddressSecretReference secrets.Reference
	Deadline               time.Time
}

type OTPPrepareResult struct {
	Snapshot        any
	ResourceUpdates []contracts.ResourceUpdate
}

type OTPPollInput struct {
	IdentityRef string
	Purpose     string
	Deadline    time.Time
	Snapshot    any
}

type OTPClaimResult struct {
	SecretReference secrets.Reference
	ResourceUpdates []contracts.ResourceUpdate
}

type OTPProvider interface {
	SupportsMode(string) bool
	Prepare(context.Context, OTPPrepareInput) (OTPPrepareResult, error)
	PollAndClaim(context.Context, OTPPollInput) (OTPClaimResult, error)
}

type OTPProviderError struct {
	Category   string
	ReasonCode string
	Checkpoint string
}

func (providerError *OTPProviderError) Error() string {
	return "OTP provider failed"
}

type OTPUpdateApplier func(context.Context, []contracts.ResourceUpdate) error

type GitHubOTPBrokerInput struct {
	Mode                   string
	ProviderTask           string
	Purpose                string
	JobID                  string
	AttemptID              string
	ProfileRevisionID      string
	ResolvedConfigJSON     string
	RunDirectory           string
	IdentityRef            string
	MailboxLease           contracts.ResourceLease
	AddressSecretReference secrets.Reference
	Deadline               time.Time
	Provider               OTPProvider
	Resolver               secrets.Resolver
	Redactor               secrets.Redactor
	Random                 io.Reader
	ApplyUpdates           OTPUpdateApplier
	ChallengeProvider      ChallengeProvider
	BrowserProxy           BrowserProxyBinding
	InitialRuntimeSecrets  map[string][]byte
}

type OTPDispatch func(context.Context, map[string][]byte) error

func runWithGitHubOTPBroker(
	ctx context.Context,
	input GitHubOTPBrokerInput,
	dispatch OTPDispatch,
) error {
	if input.Provider == nil || !input.Provider.SupportsMode(input.Mode) {
		return ErrOTPProviderUnavailable
	}
	if ctx == nil || dispatch == nil || input.Resolver == nil ||
		!otpIdentityPattern.MatchString(input.IdentityRef) ||
		(input.Mode != "fixture" && input.Mode != "live") || !input.Deadline.After(time.Now()) {
		return ErrOTPProviderFailed
	}
	if input.Mode == "live" && !validLiveOTPPreparation(input) {
		return ErrOTPProviderFailed
	}
	redactor := input.Redactor
	if redactor == nil {
		redactor = secrets.NewRedactor()
	}
	defer func() {
		for name, value := range input.InitialRuntimeSecrets {
			secrets.Wipe(value)
			delete(input.InitialRuntimeSecrets, name)
		}
	}()
	runtimeSecrets := make(map[string][]byte, len(input.InitialRuntimeSecrets)+3)
	if len(input.InitialRuntimeSecrets) > 1 {
		return ErrOTPProviderFailed
	}
	for name, value := range input.InitialRuntimeSecrets {
		if name != githubProxyInput || !validPinnedProxyURL(value) {
			return ErrOTPProviderFailed
		}
		redactor.AddSecret(value)
		runtimeSecrets[name] = value
	}
	defer func() {
		for name, value := range runtimeSecrets {
			secrets.Wipe(value)
			delete(runtimeSecrets, name)
		}
	}()
	challengeAttempt, err := prepareChallengeAttempt(ctx, input.ChallengeProvider, ChallengePrepareInput{
		Mode: input.Mode, JobID: input.JobID, AttemptID: input.AttemptID,
		ProfileRevisionID: input.ProfileRevisionID, ResolvedConfigJSON: input.ResolvedConfigJSON,
		RunDirectory: input.RunDirectory, IdentityRef: input.IdentityRef, Purpose: input.Purpose,
		Deadline: input.Deadline, BrowserProxy: input.BrowserProxy, Redactor: redactor,
	})
	if err != nil {
		return err
	}
	if source, ok := challengeAttempt.(challengeRuntimeSecretSource); ok {
		challengeRuntimeSecrets := source.RuntimeSecrets()
		defer func() {
			for name, value := range challengeRuntimeSecrets {
				secrets.Wipe(value)
				delete(challengeRuntimeSecrets, name)
			}
		}()
		if len(challengeRuntimeSecrets) > 1 {
			return ErrChallengeProviderFailed
		}
		for name, value := range challengeRuntimeSecrets {
			if name != githubProxyInput || !validPinnedProxyURL(value) {
				return ErrChallengeProviderFailed
			}
			if existing, duplicate := runtimeSecrets[name]; duplicate {
				if !bytes.Equal(existing, value) {
					return ErrChallengeProviderFailed
				}
				continue
			}
			redactor.AddSecret(value)
			runtimeSecrets[name] = value
		}
	}
	prepared, err := input.Provider.Prepare(ctx, OTPPrepareInput{
		Mode: input.Mode, ProviderTask: input.ProviderTask,
		Purpose: input.Purpose, JobID: input.JobID, AttemptID: input.AttemptID,
		ProfileRevisionID: input.ProfileRevisionID, RunDirectory: input.RunDirectory,
		ResolvedConfigJSON: input.ResolvedConfigJSON,
		IdentityRef:        input.IdentityRef, MailboxLease: input.MailboxLease,
		AddressSecretReference: input.AddressSecretReference,
		Deadline:               input.Deadline,
	})
	if err != nil {
		if contextError(ctx, err) != nil {
			return contextError(ctx, err)
		}
		var providerError *OTPProviderError
		if errors.As(err, &providerError) {
			return otpProviderWorkflowFailure(providerError)
		}
		return ErrOTPProviderFailed
	}
	if err := applyOTPUpdates(ctx, input.ApplyUpdates, prepared.ResourceUpdates); err != nil {
		return err
	}

	brokerOptions := attemptbroker.Options{
		RunDirectory: input.RunDirectory,
		IdentityRef:  input.IdentityRef,
		Purpose:      input.Purpose,
		Deadline:     input.Deadline,
		Random:       input.Random,
		Redactor:     redactor,
		Handler: func(handlerContext context.Context, request attemptbroker.Request) ([]byte, error) {
			if request.Purpose != input.Purpose {
				return nil, attemptbroker.NewFailure("invalid_config", "invalid_request")
			}
			claim, err := input.Provider.PollAndClaim(handlerContext, OTPPollInput{
				IdentityRef: request.IdentityRef,
				Purpose:     request.Purpose,
				Deadline:    input.Deadline,
				Snapshot:    prepared.Snapshot,
			})
			if err != nil {
				if contextError(handlerContext, err) != nil {
					return nil, contextError(handlerContext, err)
				}
				return nil, brokerProviderFailure(err)
			}
			if _, err := secrets.ParseReference(claim.SecretReference.String()); err != nil {
				return nil, attemptbroker.NewFailure("fatal", "provider_failed")
			}
			if err := applyOTPUpdates(handlerContext, input.ApplyUpdates, claim.ResourceUpdates); err != nil {
				return nil, attemptbroker.NewFailure("fatal", "provider_failed")
			}
			code, err := input.Resolver.Resolve(handlerContext, claim.SecretReference)
			if err != nil {
				secrets.Wipe(code)
				return nil, attemptbroker.NewFailure("fatal", "provider_failed")
			}
			if claim.SecretReference.Scheme == secrets.SchemeFile {
				code = normalizeFileTextSecret(code)
			}
			redactor.AddSecret(code)
			return code, nil
		},
	}
	if challengeAttempt != nil {
		brokerOptions.ChallengeHandler = func(
			handlerContext context.Context,
			request attemptbroker.ChallengeRequest,
		) (attemptbroker.ChallengeSolution, error) {
			if request.Purpose != input.Purpose || request.IdentityRef != input.IdentityRef {
				return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
					"invalid_config", "invalid_request",
				)
			}
			return challengeAttempt.Solve(handlerContext, request)
		}
	}
	server, err := attemptbroker.Start(ctx, brokerOptions)
	if err != nil {
		return fmt.Errorf("start GitHub OTP broker: %w", err)
	}
	token := server.CapabilityTokenFor(attemptbroker.OperationMailOTPPoll)
	if len(token) == 0 {
		_ = server.Close()
		return ErrOTPProviderFailed
	}
	tokenInput := GitHubBrokerTokenInput()
	runtimeSecrets[tokenInput] = token
	if challengeAttempt != nil {
		challengeToken := server.CapabilityTokenFor(attemptbroker.OperationChallengeSolve)
		if len(challengeToken) == 0 {
			_ = server.Close()
			secrets.Wipe(token)
			return ErrChallengeProviderFailed
		}
		runtimeSecrets[GitHubChallengeBrokerTokenInput()] = challengeToken
	}
	dispatchErr := dispatch(ctx, runtimeSecrets)
	closeErr := server.Close()
	if dispatchErr != nil {
		return dispatchErr
	}
	if closeErr != nil {
		return fmt.Errorf("close GitHub OTP broker: %w", closeErr)
	}
	return nil
}

func normalizeFileTextSecret(value []byte) []byte {
	end := len(value)
	if end > 0 && value[end-1] == '\n' {
		value[end-1] = 0
		end--
		if end > 0 && value[end-1] == '\r' {
			value[end-1] = 0
			end--
		}
	}
	return value[:end]
}

func validLiveOTPPreparation(input GitHubOTPBrokerInput) bool {
	if input.ProviderTask != "mail.otp.poll" ||
		!validOTPPurpose(input.Purpose) ||
		!otpIdentityPattern.MatchString(input.JobID) ||
		!otpIdentityPattern.MatchString(input.AttemptID) ||
		!otpIdentityPattern.MatchString(input.ProfileRevisionID) ||
		input.ResolvedConfigJSON == "" ||
		input.MailboxLease.ResourceType != "mailbox" ||
		!otpIdentityPattern.MatchString(input.MailboxLease.ResourceID) ||
		!otpIdentityPattern.MatchString(input.MailboxLease.LeaseID) ||
		!input.MailboxLease.ExpiresAt.After(time.Now()) {
		return false
	}
	_, err := secrets.ParseReference(input.AddressSecretReference.String())
	return err == nil
}

func applyOTPUpdates(
	ctx context.Context,
	apply OTPUpdateApplier,
	updates []contracts.ResourceUpdate,
) error {
	if len(updates) == 0 {
		return nil
	}
	if apply == nil || apply(ctx, updates) != nil {
		return ErrOTPProviderFailed
	}
	return nil
}

func brokerProviderFailure(err error) error {
	var providerError *OTPProviderError
	if errors.As(err, &providerError) {
		return attemptbroker.NewFailure(providerError.Category, providerError.ReasonCode)
	}
	return attemptbroker.NewFailure("fatal", "provider_failed")
}

func otpProviderWorkflowFailure(providerError *OTPProviderError) error {
	if providerError == nil {
		return ErrOTPProviderFailed
	}
	failure := &workflow.TypedError{
		Category: workflow.ErrorCategory(providerError.Category),
		Message:  "OTP provider preparation failed", ReasonCode: providerError.ReasonCode,
		Checkpoint: providerError.Checkpoint,
		Cause:      ErrOTPProviderFailed,
	}
	if failure.Category == workflow.ErrorStaleRemoteConfig && failure.Checkpoint == "" {
		failure.Checkpoint = "worker.mail.mapping"
	}
	if failure.Category == workflow.ErrorManualRequired && failure.Checkpoint == "" {
		failure.Checkpoint = "mail.otp.resend"
	}
	if err := failure.Validate(); err != nil {
		return ErrOTPProviderFailed
	}
	return failure
}

func contextError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

type FixtureOTPProvider struct {
	reference secrets.Reference
}

type fixtureOTPSnapshot struct {
	identityRef string
	reference   secrets.Reference
}

func NewFixtureOTPProvider(reference secrets.Reference) *FixtureOTPProvider {
	return &FixtureOTPProvider{reference: reference}
}

func (provider *FixtureOTPProvider) SupportsMode(mode string) bool {
	return provider != nil && mode == "fixture"
}

func (provider *FixtureOTPProvider) Prepare(
	ctx context.Context,
	input OTPPrepareInput,
) (OTPPrepareResult, error) {
	if provider == nil || ctx == nil || ctx.Err() != nil ||
		!otpIdentityPattern.MatchString(input.IdentityRef) || !input.Deadline.After(time.Now()) {
		return OTPPrepareResult{}, ErrOTPProviderFailed
	}
	if _, err := secrets.ParseReference(provider.reference.String()); err != nil {
		return OTPPrepareResult{}, ErrOTPProviderFailed
	}
	return OTPPrepareResult{Snapshot: fixtureOTPSnapshot{
		identityRef: input.IdentityRef,
		reference:   provider.reference,
	}}, nil
}

func (provider *FixtureOTPProvider) PollAndClaim(
	ctx context.Context,
	input OTPPollInput,
) (OTPClaimResult, error) {
	snapshot, ok := input.Snapshot.(fixtureOTPSnapshot)
	if provider == nil || ctx == nil || ctx.Err() != nil || !ok ||
		snapshot.identityRef != input.IdentityRef || !validOTPPurpose(input.Purpose) ||
		!input.Deadline.After(time.Now()) {
		return OTPClaimResult{}, ErrOTPProviderFailed
	}
	return OTPClaimResult{SecretReference: snapshot.reference}, nil
}

func validOTPPurpose(value string) bool {
	return value == attemptbroker.PurposeGitHubSignup ||
		value == attemptbroker.PurposeGitHubDeviceVerification
}
