package pipeline

import (
	"context"
	"errors"
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	proxyruntime "github.com/keypool-orchestrator/keypool-orchestrator/internal/proxy"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/resources"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const githubProxySiteID = "github.com"

type liveGitHubResolvedProxy struct {
	policy         string
	affinity       string
	browser        BrowserProxyBinding
	pinnedURL      []byte
	managedBinding *proxyruntime.Binding
}

func (runner *Runner) acquireLiveGitHubProxy(
	ctx context.Context,
	job jobs.Job,
	attempt jobs.Attempt,
	config githubBrowserConfig,
	existingAffinity *string,
	purpose string,
	leased *[]resources.LeasedResource,
	contractLeases *[]contracts.ResourceLease,
) (*liveGitHubResolvedProxy, error) {
	if runner == nil || ctx == nil || leased == nil || contractLeases == nil {
		return nil, invalidGitHubProductionConfig()
	}
	if config.ProxyProviderID != "" {
		if existingAffinity != nil && *existingAffinity == "" {
			if config.ProxyPolicy != proxyruntime.PolicyOptional {
				return nil, invalidLiveGitHubSessionBinding()
			}
			return directLiveGitHubProxy(), nil
		}
		if runner.proxyManager == nil {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorUnsupportedCapability,
				Message:  "controller proxy runtime is unavailable",
			}
		}
		policy := config.ProxyPolicy
		affinity := ""
		if existingAffinity != nil {
			policy = proxyruntime.PolicyRequired
			affinity = *existingAffinity
		}
		binding, err := runner.proxyManager.Acquire(ctx, proxyruntime.AcquireInput{
			Policy: policy, JobID: job.ID, AttemptID: attempt.ID,
			ProfileRevisionID: job.ProfileRevisionID, ResolvedConfigJSON: job.ResolvedConfigJSON,
			ProviderID: config.ProxyProviderID, SiteID: githubProxySiteID,
			RequiredTags: config.ProxyTags, TTL: runner.leaseTTL,
			AffinityResourceID: affinity,
		})
		if err != nil {
			return nil, projectLiveGitHubProxyError(ctx, err)
		}
		resolved := &liveGitHubResolvedProxy{managedBinding: binding}
		if binding.Direct {
			resolved.policy = proxyruntime.PolicyDirect
			resolved.browser.Policy = proxyruntime.PolicyDirect
			return resolved, nil
		}
		contractLease, err := workerLease(binding.Lease)
		if err != nil {
			_ = runner.proxyManager.Release(context.WithoutCancel(ctx), binding, proxyruntime.Outcome{
				Kind: proxyruntime.OutcomeNeutral, ReasonCode: "invalid_worker_lease",
			})
			return nil, err
		}
		*contractLeases = append(*contractLeases, contractLease)
		leaseCopy := contractLease
		resolved.policy = config.ProxyPolicy
		resolved.affinity = binding.ResourceID
		resolved.pinnedURL = binding.URL
		resolved.browser = BrowserProxyBinding{
			Policy: config.ProxyPolicy, Lease: &leaseCopy, PinnedURL: binding.URL,
		}
		return resolved, nil
	}

	if config.ProxyResourceID != "" {
		if existingAffinity != nil && *existingAffinity != config.ProxyResourceID {
			return nil, invalidLiveGitHubSessionBinding()
		}
		_, contractLease, err := runner.leaseLiveGitHubResource(
			ctx, job, attempt, "proxy", config.ProxyResourceID, purpose,
			nil, leased, contractLeases,
		)
		if err != nil {
			return nil, err
		}
		reference, err := secrets.ParseReference(config.ProxySecretRef)
		if err != nil {
			return nil, invalidGitHubProductionConfig()
		}
		value, err := runner.secretResolver.Resolve(ctx, reference)
		if contextError(ctx, err) != nil {
			secrets.Wipe(value)
			return nil, contextError(ctx, err)
		}
		if err != nil || !validPinnedProxyURL(value) {
			secrets.Wipe(value)
			return nil, invalidGitHubProductionConfig()
		}
		leaseCopy := contractLease
		referenceCopy := reference
		return &liveGitHubResolvedProxy{
			policy: config.ProxyPolicy, affinity: config.ProxyResourceID, pinnedURL: value,
			browser: BrowserProxyBinding{
				Policy: config.ProxyPolicy, Lease: &leaseCopy,
				SecretReference: &referenceCopy, PinnedURL: value,
			},
		}, nil
	}

	if existingAffinity != nil && *existingAffinity != "" {
		return nil, invalidLiveGitHubSessionBinding()
	}
	if config.ProxyPolicy == proxyruntime.PolicyRequired {
		return nil, invalidGitHubProductionConfig()
	}
	return directLiveGitHubProxy(), nil
}

func directLiveGitHubProxy() *liveGitHubResolvedProxy {
	return &liveGitHubResolvedProxy{
		policy:  proxyruntime.PolicyDirect,
		browser: BrowserProxyBinding{Policy: proxyruntime.PolicyDirect},
	}
}

func (binding *liveGitHubResolvedProxy) browserRequest(config githubBrowserConfig) map[string]any {
	browser := map[string]any{"headless": config.Headless, "proxyPolicy": binding.policy}
	if config.Locale != "" {
		browser["locale"] = config.Locale
	}
	if config.TimezoneID != "" {
		browser["timezoneId"] = config.TimezoneID
	}
	if binding.affinity != "" {
		browser["proxyResourceId"] = binding.affinity
		browser["proxySecret"] = githubProxyInput
	}
	return browser
}

func (binding *liveGitHubResolvedProxy) runtimeSecrets() map[string][]byte {
	if binding == nil || binding.affinity == "" || len(binding.pinnedURL) == 0 {
		return nil
	}
	return map[string][]byte{githubProxyInput: binding.pinnedURL}
}

func (binding *liveGitHubResolvedProxy) release(
	ctx context.Context,
	manager *proxyruntime.Manager,
	proxySucceeded bool,
) error {
	if binding == nil {
		return nil
	}
	if binding.managedBinding == nil {
		secrets.Wipe(binding.pinnedURL)
		return nil
	}
	outcome := proxyruntime.Outcome{
		Kind: proxyruntime.OutcomeNeutral, ReasonCode: "attempt_complete",
	}
	if proxySucceeded && binding.affinity != "" {
		outcome = proxyruntime.Outcome{
			Kind: proxyruntime.OutcomeSuccess, ProxyAttributable: true,
			ReasonCode: "browser_completed",
		}
	}
	return manager.Release(context.WithoutCancel(ctx), binding.managedBinding, outcome)
}

func projectLiveGitHubProxyError(ctx context.Context, err error) error {
	if contextError(ctx, err) != nil {
		return contextError(ctx, err)
	}
	switch {
	case errors.Is(err, proxyruntime.ErrInvalidConfiguration):
		return &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig, Message: "proxy provider configuration is invalid",
			Cause: err,
		}
	case errors.Is(err, proxyruntime.ErrNoUsableProxy), errors.Is(err, proxyruntime.ErrProviderUnavailable):
		return &workflow.TypedError{
			Category: workflow.ErrorTransientNetwork, Message: "proxy provider is unavailable",
			Cause: err,
		}
	default:
		return fmt.Errorf("acquire controller proxy: %w", err)
	}
}
