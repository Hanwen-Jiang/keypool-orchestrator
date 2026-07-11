package credentials

import (
	"context"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type ProbeKind string

const (
	ProbeModels    ProbeKind = "models"
	ProbeGroups    ProbeKind = "groups"
	ProbeBalance   ProbeKind = "balance"
	ProbeKeyHealth ProbeKind = "key_health"
)

type ProbeFailurePolicy string

const (
	ProbeFailureContinue ProbeFailurePolicy = "continue"
	ProbeFailurePause    ProbeFailurePolicy = "pause"
)

type ProbeConfig struct {
	Models        bool
	Groups        bool
	Balance       bool
	KeyHealth     bool
	Timeout       time.Duration
	FailurePolicy ProbeFailurePolicy
}

type ProbeRequest struct {
	CredentialID string
	APIBaseURL   string
	SecretRef    string
	Kinds        []ProbeKind
}

type ProbeObservation struct {
	Models    []string
	Groups    []UpstreamGroup
	Balance   *Balance
	KeyHealth *bool
}

type ProbeExecutor interface {
	Probe(context.Context, ProbeRequest) (ProbeObservation, error)
}

type ProbeFailure struct {
	Category workflow.ErrorCategory
	Policy   ProbeFailurePolicy
	Summary  string
}

type ProbeOutcome struct {
	Credential  UpstreamCredential
	Observation ProbeObservation
	Failure     *ProbeFailure
}

func RunOptionalProbes(
	ctx context.Context,
	credential UpstreamCredential,
	config ProbeConfig,
	executor ProbeExecutor,
) (ProbeOutcome, error) {
	kinds := configuredProbeKinds(config)
	cloned := cloneCredential(credential)
	if len(kinds) == 0 {
		return ProbeOutcome{Credential: cloned}, nil
	}
	policy := config.FailurePolicy
	if policy == "" {
		policy = ProbeFailureContinue
	}
	if policy != ProbeFailureContinue && policy != ProbeFailurePause {
		return ProbeOutcome{}, fmt.Errorf("unsupported probe failure policy %q", policy)
	}
	if executor == nil {
		return ProbeOutcome{}, fmt.Errorf("probe executor is required when probes are enabled")
	}
	if config.Timeout < 0 {
		return ProbeOutcome{}, fmt.Errorf("probe timeout cannot be negative")
	}
	timeout := config.Timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	if timeout > 30*time.Second {
		timeout = 30 * time.Second
	}
	probeContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	observation, probeErr := executor.Probe(probeContext, ProbeRequest{
		CredentialID: credential.CredentialID,
		APIBaseURL:   credential.APIBaseURL,
		SecretRef:    credential.SecretRef,
		Kinds:        append([]ProbeKind(nil), kinds...),
	})
	if probeErr != nil || probeContext.Err() != nil {
		category := workflow.ErrorFatal
		if probeContext.Err() != nil {
			category = workflow.ErrorTransientNetwork
		} else if typed, ok := probeErr.(*workflow.TypedError); ok && typed.Category.Valid() {
			category = typed.Category
		}
		return ProbeOutcome{
			Credential: cloned,
			Failure: &ProbeFailure{
				Category: category,
				Policy:   policy,
				Summary:  "optional credential probe failed",
			},
		}, nil
	}
	filtered := ProbeObservation{}
	if config.Models {
		filtered.Models = stableStrings(observation.Models)
		cloned.Models = append([]string(nil), filtered.Models...)
	}
	if config.Groups {
		filtered.Groups = append([]UpstreamGroup(nil), observation.Groups...)
	}
	if config.Balance {
		filtered.Balance = cloneBalance(observation.Balance)
		if filtered.Balance != nil {
			cloned.Balance = cloneBalance(filtered.Balance)
		}
	}
	if config.KeyHealth && observation.KeyHealth != nil {
		value := *observation.KeyHealth
		filtered.KeyHealth = &value
	}
	if err := validateContract(cloned); err != nil {
		return ProbeOutcome{
			Credential: cloneCredential(credential),
			Failure: &ProbeFailure{
				Category: workflow.ErrorFatal,
				Policy:   policy,
				Summary:  "optional credential probe failed",
			},
		}, nil
	}
	return ProbeOutcome{Credential: cloned, Observation: filtered}, nil
}

func configuredProbeKinds(config ProbeConfig) []ProbeKind {
	kinds := make([]ProbeKind, 0, 4)
	if config.Models {
		kinds = append(kinds, ProbeModels)
	}
	if config.Groups {
		kinds = append(kinds, ProbeGroups)
	}
	if config.Balance {
		kinds = append(kinds, ProbeBalance)
	}
	if config.KeyHealth {
		kinds = append(kinds, ProbeKeyHealth)
	}
	return kinds
}

func cloneCredential(credential UpstreamCredential) UpstreamCredential {
	cloned := credential
	cloned.ProtocolHints = append([]string(nil), credential.ProtocolHints...)
	cloned.Models = append([]string(nil), credential.Models...)
	cloned.Balance = cloneBalance(credential.Balance)
	if credential.UpstreamGroup != nil {
		group := *credential.UpstreamGroup
		cloned.UpstreamGroup = &group
	}
	cloned.Provenance.ConnectorVersions = cloneStrings(credential.Provenance.ConnectorVersions)
	cloned.Provenance.InputHashes = cloneStrings(credential.Provenance.InputHashes)
	return cloned
}
