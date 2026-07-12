package pipeline

import (
	"context"
	"errors"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

var ErrChallengeProviderFailed = errors.New("challenge provider operation failed")

type ChallengeProvider interface {
	Prepare(context.Context, ChallengePrepareInput) (ChallengeAttempt, error)
}

type ChallengeAttempt interface {
	Solve(context.Context, attemptbroker.ChallengeRequest) (attemptbroker.ChallengeSolution, error)
}

type challengeRuntimeSecretSource interface {
	RuntimeSecrets() map[string][]byte
}

type ChallengePrepareInput struct {
	Mode               string
	JobID              string
	AttemptID          string
	ProfileRevisionID  string
	ResolvedConfigJSON string
	RunDirectory       string
	IdentityRef        string
	Purpose            string
	Deadline           time.Time
	BrowserProxy       BrowserProxyBinding
	Redactor           secrets.Redactor
}

type BrowserProxyBinding struct {
	Policy          string
	Lease           *contracts.ResourceLease
	SecretReference *secrets.Reference
	PinnedURL       []byte
}

func prepareChallengeAttempt(
	ctx context.Context,
	provider ChallengeProvider,
	input ChallengePrepareInput,
) (ChallengeAttempt, error) {
	if provider == nil {
		return nil, nil
	}
	attempt, err := provider.Prepare(ctx, input)
	if err == nil {
		return attempt, nil
	}
	if contextError(ctx, err) != nil {
		return nil, contextError(ctx, err)
	}
	var typed *workflow.TypedError
	if errors.As(err, &typed) && typed.Validate() == nil {
		return nil, typed
	}
	return nil, ErrChallengeProviderFailed
}
