package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/solver"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const (
	remoteSolverConnectorID = "solver-documented-api"
	localSolverConnectorID  = "solver-local-supervised"
)

var challengeFieldName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.:-]{0,63}$`)

type localChallengeSolver interface {
	Solve(context.Context, solver.SolveRequest) (attemptbroker.ChallengeSolution, error)
	Close() error
}

type localSolverStart func(
	context.Context,
	solver.Config,
	solver.StartRequest,
) (localChallengeSolver, error)

type configuredChallengeProviderOptions struct {
	Process    workers.ProcessSpec
	Dispatch   compatibilityOTPDispatch
	Resolver   secrets.Resolver
	StartLocal localSolverStart
	Now        func() time.Time
}

type ConfiguredChallengeProvider struct {
	process    workers.ProcessSpec
	dispatch   compatibilityOTPDispatch
	resolver   secrets.Resolver
	startLocal localSolverStart
	now        func() time.Time
}

type remoteChallengeAttempt struct {
	provider     *ConfiguredChallengeProvider
	input        ChallengePrepareInput
	config       remoteChallengeConfig
	capabilities map[string]struct{}
	tokenRef     *secrets.Reference
}

type localChallengeAttempt struct {
	provider     *ConfiguredChallengeProvider
	input        ChallengePrepareInput
	config       solver.Config
	capabilities map[string]struct{}
	proxyPolicy  string
	proxyURL     []byte
}

type remoteChallengeConfig struct {
	ProviderID        string
	CreateEndpoint    string
	PollEndpoint      string
	CancelEndpoint    string
	AllowInsecureHTTP bool
	TimeoutMS         int
	PollIntervalMS    int
	MaxPolls          int
	MaxResponseBytes  int
	ProxyPolicy       string
}

type remoteChallengeWire struct {
	Provider          string   `json:"provider"`
	TokenRef          *string  `json:"token_ref,omitempty"`
	Capabilities      []string `json:"capabilities"`
	CreateEndpoint    string   `json:"create_endpoint"`
	PollEndpoint      string   `json:"poll_endpoint"`
	CancelEndpoint    string   `json:"cancel_endpoint"`
	AllowInsecureHTTP bool     `json:"allow_insecure_http"`
	TimeoutMS         int      `json:"timeout_ms"`
	PollIntervalMS    int      `json:"poll_interval_ms"`
	MaxPolls          int      `json:"max_polls"`
	MaxResponseBytes  int      `json:"max_response_bytes"`
	ProxyPolicy       string   `json:"proxy_policy"`
}

type localChallengeWire struct {
	ExecutablePath     string   `json:"executable_path"`
	ConfigPath         string   `json:"config_path"`
	Arguments          []string `json:"arguments,omitempty"`
	Capabilities       []string `json:"capabilities"`
	ReadinessTimeoutMS int      `json:"readiness_timeout_ms"`
	ShutdownTimeoutMS  int      `json:"shutdown_timeout_ms"`
	PollIntervalMS     int      `json:"poll_interval_ms"`
	MaxPolls           int      `json:"max_polls"`
	MaxStartAttempts   int      `json:"max_start_attempts"`
	ProxyPolicy        string   `json:"proxy_policy"`
}

func newConfiguredChallengeProvider(
	options configuredChallengeProviderOptions,
) (*ConfiguredChallengeProvider, error) {
	if strings.TrimSpace(options.Process.Command) == "" || options.Dispatch == nil ||
		options.Resolver == nil {
		return nil, fmt.Errorf("configured challenge provider dependencies are required")
	}
	startLocal := options.StartLocal
	if startLocal == nil {
		startLocal = func(
			ctx context.Context,
			config solver.Config,
			request solver.StartRequest,
		) (localChallengeSolver, error) {
			return solver.Start(ctx, config, request)
		}
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &ConfiguredChallengeProvider{
		process: options.Process, dispatch: options.Dispatch, resolver: options.Resolver,
		startLocal: startLocal, now: now,
	}, nil
}

func (provider *ConfiguredChallengeProvider) Prepare(
	ctx context.Context,
	input ChallengePrepareInput,
) (ChallengeAttempt, error) {
	if err := provider.validatePrepareInput(ctx, input); err != nil {
		return nil, err
	}
	connectorID, rawConfig, selected, err := decodeChallengeSelection(input.ResolvedConfigJSON)
	if err != nil {
		return nil, invalidChallengeConfiguration()
	}
	if !selected {
		return nil, nil
	}
	if !validBrowserProxyBinding(input.BrowserProxy, input.Deadline, provider.now()) {
		return nil, invalidChallengeConfiguration()
	}
	switch connectorID {
	case remoteSolverConnectorID:
		config, capabilities, tokenRef, err := decodeRemoteChallengeConfig(rawConfig)
		if err != nil || config.ProxyPolicy != "providerless" ||
			input.BrowserProxy.Policy != "direct" || input.BrowserProxy.Lease != nil ||
			input.BrowserProxy.SecretReference != nil || len(input.BrowserProxy.PinnedURL) != 0 {
			return nil, invalidChallengeConfiguration()
		}
		return &remoteChallengeAttempt{
			provider: provider, input: cloneChallengePrepareInput(input), config: config,
			capabilities: capabilities, tokenRef: tokenRef,
		}, nil
	case localSolverConnectorID:
		config, capabilities, proxyPolicy, err := decodeLocalChallengeConfig(rawConfig, input)
		if err != nil {
			return nil, invalidChallengeConfiguration()
		}
		var proxyURL []byte
		if proxyPolicy == "required" {
			if len(input.BrowserProxy.PinnedURL) != 0 {
				proxyURL = append([]byte(nil), input.BrowserProxy.PinnedURL...)
			} else {
				proxyURL, err = provider.resolver.Resolve(ctx, *input.BrowserProxy.SecretReference)
				if contextError(ctx, err) != nil {
					secrets.Wipe(proxyURL)
					return nil, contextError(ctx, err)
				}
			}
			if err != nil || !validPinnedProxyURL(proxyURL) {
				secrets.Wipe(proxyURL)
				return nil, invalidChallengeConfiguration()
			}
			input.Redactor.AddSecret(proxyURL)
		}
		return &localChallengeAttempt{
			provider: provider, input: cloneChallengePrepareInput(input), config: config,
			capabilities: capabilities, proxyPolicy: proxyPolicy, proxyURL: proxyURL,
		}, nil
	default:
		return nil, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "selected challenge provider is unsupported",
			Cause:    ErrChallengeProviderFailed,
		}
	}
}

func (provider *ConfiguredChallengeProvider) validatePrepareInput(
	ctx context.Context,
	input ChallengePrepareInput,
) error {
	if provider == nil || ctx == nil || ctx.Err() != nil || input.Mode != "live" ||
		!otpIdentityPattern.MatchString(input.JobID) ||
		!otpIdentityPattern.MatchString(input.AttemptID) ||
		!otpIdentityPattern.MatchString(input.ProfileRevisionID) ||
		!otpIdentityPattern.MatchString(input.IdentityRef) || !validOTPPurpose(input.Purpose) ||
		!filepath.IsAbs(input.RunDirectory) || input.ResolvedConfigJSON == "" ||
		!input.Deadline.After(provider.now()) || input.Redactor == nil {
		return invalidChallengeConfiguration()
	}
	info, err := os.Lstat(input.RunDirectory)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() || info.Mode().Perm() != 0o700 {
		return invalidChallengeConfiguration()
	}
	return nil
}

func validBrowserProxyBinding(
	binding BrowserProxyBinding,
	deadline time.Time,
	now time.Time,
) bool {
	materialPresent := binding.SecretReference != nil || len(binding.PinnedURL) != 0
	present := binding.Lease != nil || materialPresent
	if (binding.Lease != nil) != materialPresent {
		return false
	}
	switch binding.Policy {
	case "direct":
		return !present
	case "optional":
		if !present {
			return true
		}
	case "required":
		if !present {
			return false
		}
	default:
		return false
	}
	lease := binding.Lease
	if lease.ResourceType != "proxy" || !otpIdentityPattern.MatchString(lease.LeaseID) ||
		!otpIdentityPattern.MatchString(lease.ResourceID) || !lease.ExpiresAt.After(now) ||
		deadline.After(lease.ExpiresAt) {
		return false
	}
	if len(binding.PinnedURL) != 0 && !validPinnedProxyURL(binding.PinnedURL) {
		return false
	}
	if binding.SecretReference != nil {
		if _, err := secrets.ParseReference(binding.SecretReference.String()); err != nil {
			return false
		}
	}
	return true
}

func decodeChallengeSelection(encoded string) (string, json.RawMessage, bool, error) {
	root, err := compatibilityRawObject([]byte(encoded))
	if err != nil {
		return "", nil, false, err
	}
	config, err := compatibilityNestedObject(root, "config")
	if err != nil {
		return "", nil, false, err
	}
	connectorsRaw, exists := config["connectors"]
	if !exists {
		return "", nil, false, nil
	}
	connectors, err := compatibilityRawObject(connectorsRaw)
	if err != nil {
		return "", nil, false, err
	}
	selectionRaw, exists := connectors["solver"]
	if !exists {
		return "", nil, false, nil
	}
	var connectorID string
	if json.Unmarshal(selectionRaw, &connectorID) != nil || connectorID == "" {
		return "", nil, false, fmt.Errorf("solver selection is invalid")
	}
	rawConfig, exists := config["solver"]
	if !exists {
		return "", nil, false, fmt.Errorf("solver configuration is missing")
	}
	if _, err := compatibilityRawObject(rawConfig); err != nil {
		return "", nil, false, err
	}
	return connectorID, append(json.RawMessage(nil), rawConfig...), true, nil
}

func decodeRemoteChallengeConfig(
	raw json.RawMessage,
) (remoteChallengeConfig, map[string]struct{}, *secrets.Reference, error) {
	fields, err := compatibilityRawObject(raw)
	if err != nil || !rawFieldsAllowed(fields, []string{
		"provider", "capabilities", "create_endpoint", "poll_endpoint", "cancel_endpoint",
		"allow_insecure_http", "timeout_ms", "poll_interval_ms", "max_polls",
		"max_response_bytes", "proxy_policy",
	}, []string{"token_ref"}) {
		return remoteChallengeConfig{}, nil, nil, fmt.Errorf("remote solver fields are invalid")
	}
	var wire remoteChallengeWire
	if compatibilityStrictDecode(raw, &wire) != nil {
		return remoteChallengeConfig{}, nil, nil, fmt.Errorf("remote solver configuration is invalid")
	}
	verified := map[string]map[string]struct{}{
		"2captcha": {
			attemptbroker.ChallengeTurnstile: {}, attemptbroker.ChallengeHCaptcha: {},
			attemptbroker.ChallengeTencent: {},
		},
		"yescaptcha": {
			attemptbroker.ChallengeTurnstile: {}, attemptbroker.ChallengeHCaptcha: {},
		},
	}[wire.Provider]
	capabilities, err := validateSelectedCapabilities(wire.Capabilities, verified)
	if err != nil || wire.ProxyPolicy != "providerless" || wire.TimeoutMS < 100 ||
		wire.TimeoutMS > 30_000 || wire.PollIntervalMS < 25 || wire.PollIntervalMS > 10_000 ||
		wire.MaxPolls < 1 || wire.MaxPolls > 120 || wire.MaxResponseBytes < 1024 ||
		wire.MaxResponseBytes > 1024*1024 {
		return remoteChallengeConfig{}, nil, nil, fmt.Errorf("remote solver bounds are invalid")
	}
	endpoints := []string{wire.CreateEndpoint, wire.PollEndpoint, wire.CancelEndpoint}
	origin := ""
	for _, endpoint := range endpoints {
		parsed, err := validChallengeEndpoint(endpoint, wire.AllowInsecureHTTP)
		if err != nil {
			return remoteChallengeConfig{}, nil, nil, err
		}
		currentOrigin := strings.ToLower(parsed.Scheme + "://" + parsed.Host)
		if origin != "" && currentOrigin != origin {
			return remoteChallengeConfig{}, nil, nil, fmt.Errorf("remote solver origins differ")
		}
		origin = currentOrigin
	}
	var tokenRef *secrets.Reference
	if wire.TokenRef != nil {
		parsed, err := secrets.ParseReference(*wire.TokenRef)
		if err != nil {
			return remoteChallengeConfig{}, nil, nil, err
		}
		tokenRef = &parsed
	}
	return remoteChallengeConfig{
		ProviderID: wire.Provider, CreateEndpoint: wire.CreateEndpoint,
		PollEndpoint: wire.PollEndpoint, CancelEndpoint: wire.CancelEndpoint,
		AllowInsecureHTTP: wire.AllowInsecureHTTP, TimeoutMS: wire.TimeoutMS,
		PollIntervalMS: wire.PollIntervalMS, MaxPolls: wire.MaxPolls,
		MaxResponseBytes: wire.MaxResponseBytes, ProxyPolicy: wire.ProxyPolicy,
	}, capabilities, tokenRef, nil
}

func decodeLocalChallengeConfig(
	raw json.RawMessage,
	input ChallengePrepareInput,
) (solver.Config, map[string]struct{}, string, error) {
	fields, err := compatibilityRawObject(raw)
	if err != nil || !rawFieldsAllowed(fields, []string{
		"executable_path", "config_path", "capabilities", "readiness_timeout_ms",
		"shutdown_timeout_ms", "poll_interval_ms", "max_polls", "max_start_attempts",
		"proxy_policy",
	}, []string{"arguments"}) {
		return solver.Config{}, nil, "", fmt.Errorf("local solver fields are invalid")
	}
	var wire localChallengeWire
	if compatibilityStrictDecode(raw, &wire) != nil ||
		!validLocalExecutable(wire.ExecutablePath) || !validLocalConfig(wire.ConfigPath) ||
		len(wire.Arguments) > 16 || wire.ReadinessTimeoutMS < 20 ||
		wire.ReadinessTimeoutMS > 30_000 || wire.ShutdownTimeoutMS < 20 ||
		wire.ShutdownTimeoutMS > 10_000 || wire.PollIntervalMS < 5 ||
		wire.PollIntervalMS > 10_000 || wire.MaxPolls < 1 || wire.MaxPolls > 600 ||
		wire.MaxStartAttempts < 1 || wire.MaxStartAttempts > 3 {
		return solver.Config{}, nil, "", fmt.Errorf("local solver configuration is invalid")
	}
	for _, argument := range wire.Arguments {
		if argument == "" || len([]byte(argument)) > 4096 || strings.ContainsRune(argument, 0) {
			return solver.Config{}, nil, "", fmt.Errorf("local solver argument is invalid")
		}
	}
	capabilities, err := validateSelectedCapabilities(wire.Capabilities, map[string]struct{}{
		attemptbroker.ChallengeTurnstile: {},
	})
	if err != nil {
		return solver.Config{}, nil, "", err
	}
	switch wire.ProxyPolicy {
	case "providerless":
		if input.BrowserProxy.Policy != "direct" || input.BrowserProxy.Lease != nil ||
			input.BrowserProxy.SecretReference != nil || len(input.BrowserProxy.PinnedURL) != 0 {
			return solver.Config{}, nil, "", fmt.Errorf("local providerless affinity is invalid")
		}
	case "required":
		if input.BrowserProxy.Lease == nil ||
			(input.BrowserProxy.SecretReference == nil && len(input.BrowserProxy.PinnedURL) == 0) {
			return solver.Config{}, nil, "", fmt.Errorf("local proxy affinity is missing")
		}
	default:
		return solver.Config{}, nil, "", fmt.Errorf("local proxy policy is invalid")
	}
	return solver.Config{
		Enabled: true, ExecutablePath: wire.ExecutablePath,
		Arguments: append([]string(nil), wire.Arguments...), ConfigPath: wire.ConfigPath,
		RunDirectory:     input.RunDirectory,
		ReadinessTimeout: time.Duration(wire.ReadinessTimeoutMS) * time.Millisecond,
		ShutdownTimeout:  time.Duration(wire.ShutdownTimeoutMS) * time.Millisecond,
		PollInterval:     time.Duration(wire.PollIntervalMS) * time.Millisecond,
		MaxPolls:         wire.MaxPolls, MaxStartAttempts: wire.MaxStartAttempts,
		Redactor: input.Redactor,
	}, capabilities, wire.ProxyPolicy, nil
}

func rawFieldsAllowed(
	fields map[string]json.RawMessage,
	required []string,
	optional []string,
) bool {
	allowed := make(map[string]struct{}, len(required)+len(optional))
	for _, name := range required {
		allowed[name] = struct{}{}
		if _, exists := fields[name]; !exists {
			return false
		}
	}
	for _, name := range optional {
		allowed[name] = struct{}{}
	}
	for name := range fields {
		if _, exists := allowed[name]; !exists {
			return false
		}
	}
	return true
}

func validateSelectedCapabilities(
	values []string,
	verified map[string]struct{},
) (map[string]struct{}, error) {
	if len(values) == 0 || len(values) > 8 || verified == nil {
		return nil, fmt.Errorf("solver capabilities are invalid")
	}
	result := make(map[string]struct{}, len(values))
	for _, value := range values {
		if _, ok := verified[value]; !ok {
			return nil, fmt.Errorf("solver capability is unverified")
		}
		if _, duplicate := result[value]; duplicate {
			return nil, fmt.Errorf("solver capability is duplicated")
		}
		result[value] = struct{}{}
	}
	return result, nil
}

func validChallengeEndpoint(value string, allowInsecure bool) (*url.URL, error) {
	if value == "" || len([]byte(value)) > attemptbroker.MaxChallengeURLBytes ||
		strings.TrimSpace(value) != value || strings.ContainsAny(value, "\x00\r\n") {
		return nil, fmt.Errorf("remote solver endpoint is invalid")
	}
	parsed, err := url.ParseRequestURI(value)
	if err != nil || parsed.User != nil || parsed.Hostname() == "" || parsed.Fragment != "" ||
		(parsed.Scheme != "https" && (parsed.Scheme != "http" || !allowInsecure)) {
		return nil, fmt.Errorf("remote solver endpoint is invalid")
	}
	return parsed, nil
}

func validLocalExecutable(path string) bool {
	if !filepath.IsAbs(path) {
		return false
	}
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() &&
		info.Mode().Perm()&0o111 != 0
}

func validLocalConfig(path string) bool {
	if !filepath.IsAbs(path) {
		return false
	}
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() &&
		info.Mode().Perm()&0o077 == 0
}

func (attempt *remoteChallengeAttempt) Solve(
	ctx context.Context,
	request attemptbroker.ChallengeRequest,
) (attemptbroker.ChallengeSolution, error) {
	if err := validatePreparedChallengeRequest(ctx, attempt.input, request, attempt.capabilities); err != nil {
		return attemptbroker.ChallengeSolution{}, err
	}
	providerConfig := map[string]any{
		"providerId":        attempt.config.ProviderID,
		"createEndpoint":    attempt.config.CreateEndpoint,
		"pollEndpoint":      attempt.config.PollEndpoint,
		"cancelEndpoint":    attempt.config.CancelEndpoint,
		"allowInsecureHTTP": attempt.config.AllowInsecureHTTP,
		"timeoutMs":         attempt.config.TimeoutMS,
		"pollIntervalMs":    attempt.config.PollIntervalMS,
		"maxPolls":          attempt.config.MaxPolls,
		"maxResponseBytes":  attempt.config.MaxResponseBytes,
		"proxyPolicy":       attempt.config.ProxyPolicy,
	}
	secretReferences := map[string]secrets.Reference{}
	if attempt.tokenRef != nil {
		providerConfig["tokenInput"] = remoteSolverTokenInput()
		secretReferences[remoteSolverTokenInput()] = *attempt.tokenRef
	}
	workerRequest := contracts.JobRequest{
		SchemaVersion: "v1", ProtocolVersion: workers.ProtocolV1,
		JobID: attempt.input.JobID, AttemptID: attempt.input.AttemptID,
		ProfileRevisionID: attempt.input.ProfileRevisionID,
		TaskType:          "challenge.solve", Deadline: attempt.input.Deadline,
		RunDirectory: attempt.input.RunDirectory,
		Config: map[string]any{
			"mode": "live", "provider": providerConfig,
			"challenge": challengeWorkerValue(request.Challenge),
		},
		TransientSecrets: map[string]string{}, Leases: []contracts.ResourceLease{},
	}
	result, err := attempt.provider.dispatch(ctx, workers.DispatchInput{
		Mode: "live", Process: attempt.provider.process, Request: workerRequest,
		SecretReferences: secretReferences,
	})
	defer removeChallengeArtifacts(attempt.input.RunDirectory)
	if err != nil {
		return attemptbroker.ChallengeSolution{}, projectChallengeDispatchFailure(ctx, err)
	}
	if validateCompatibilityResultProvenance(result, workerRequest) != nil {
		return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure("fatal", "provider_failed")
	}
	if err := requireSucceeded(result); err != nil {
		return attemptbroker.ChallengeSolution{}, projectChallengeDispatchFailure(ctx, err)
	}
	solution, err := consumeRemoteChallengeResult(
		ctx, attempt.provider.resolver, attempt.input, request.Challenge, result,
	)
	if err != nil {
		return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure("fatal", "provider_failed")
	}
	return solution, nil
}

func remoteSolverTokenInput() string {
	return strings.Join([]string{"solver", "token"}, ".")
}

func (attempt *localChallengeAttempt) Solve(
	ctx context.Context,
	request attemptbroker.ChallengeRequest,
) (attemptbroker.ChallengeSolution, error) {
	if err := validatePreparedChallengeRequest(ctx, attempt.input, request, attempt.capabilities); err != nil {
		return attemptbroker.ChallengeSolution{}, err
	}
	var proxy *solver.ProxyLease
	if attempt.proxyPolicy == "required" {
		if !validPinnedProxyURL(attempt.proxyURL) {
			return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
				"invalid_config", "invalid_request",
			)
		}
		defer secrets.Wipe(attempt.proxyURL)
		lease := attempt.input.BrowserProxy.Lease
		proxy = &solver.ProxyLease{
			LeaseID: lease.LeaseID, ResourceID: lease.ResourceID,
			URL: attempt.proxyURL, ExpiresAt: lease.ExpiresAt,
		}
	}
	local, err := attempt.provider.startLocal(ctx, attempt.config, solver.StartRequest{
		Selected: true, AttemptID: attempt.input.AttemptID,
	})
	if err != nil {
		return attemptbroker.ChallengeSolution{}, projectLocalSolverStartError(ctx, err)
	}
	solution, solveErr := local.Solve(ctx, solver.SolveRequest{
		IdentityRef: request.IdentityRef, Purpose: request.Purpose,
		Challenge: request.Challenge, Proxy: proxy,
	})
	closeErr := local.Close()
	if solveErr != nil {
		return attemptbroker.ChallengeSolution{}, solveErr
	}
	if closeErr != nil {
		return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
			"transient_network", "provider_unavailable",
		)
	}
	return solution, nil
}

func (attempt *localChallengeAttempt) RuntimeSecrets() map[string][]byte {
	if attempt == nil || len(attempt.proxyURL) == 0 {
		return nil
	}
	return map[string][]byte{githubProxyInput: attempt.proxyURL}
}

func validPinnedProxyURL(value []byte) bool {
	if !validChallengeSecret(value, 4096) {
		return false
	}
	parsed, err := url.Parse(string(value))
	return err == nil && parsed.Host != "" &&
		(parsed.Scheme == "http" || parsed.Scheme == "https" || parsed.Scheme == "socks5")
}

func validatePreparedChallengeRequest(
	ctx context.Context,
	input ChallengePrepareInput,
	request attemptbroker.ChallengeRequest,
	capabilities map[string]struct{},
) error {
	if ctx == nil || ctx.Err() != nil {
		if ctx != nil {
			return ctx.Err()
		}
		return attemptbroker.NewFailure("invalid_config", "invalid_request")
	}
	if request.IdentityRef != input.IdentityRef || request.Purpose != input.Purpose ||
		!input.Deadline.After(time.Now()) {
		return attemptbroker.NewFailure("invalid_config", "invalid_request")
	}
	if _, ok := capabilities[request.Challenge.Type]; !ok {
		return attemptbroker.NewFailure("manual_required", "manual_action_required")
	}
	return nil
}

func challengeWorkerValue(challenge attemptbroker.Challenge) map[string]any {
	value := map[string]any{
		"schemaVersion": challenge.SchemaVersion, "type": challenge.Type,
		"websiteURL": challenge.WebsiteURL, "siteKey": challenge.SiteKey,
	}
	if len(challenge.Metadata) > 0 {
		metadata := make(map[string]string, len(challenge.Metadata))
		for name, item := range challenge.Metadata {
			metadata[name] = item
		}
		value["metadata"] = metadata
	}
	return value
}

func consumeRemoteChallengeResult(
	ctx context.Context,
	resolver secrets.Resolver,
	input ChallengePrepareInput,
	challenge attemptbroker.Challenge,
	result contracts.JobResult,
) (attemptbroker.ChallengeSolution, error) {
	if len(result.Outputs) != 1 || len(result.ResourceUpdates) != 0 ||
		!compatibilityExactKeys(result.Diagnostics.Fields, "challengeType") ||
		result.Diagnostics.Fields["challengeType"] != challenge.Type {
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge result shape is invalid")
	}
	output := result.Outputs[0]
	if output["kind"] != "challenge-solution" || output["challengeType"] != challenge.Type {
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge output binding is invalid")
	}
	switch challenge.Type {
	case attemptbroker.ChallengeTurnstile, attemptbroker.ChallengeHCaptcha,
		attemptbroker.ChallengeFunCaptcha:
		return consumeRemoteToken(ctx, resolver, input, result, output)
	case attemptbroker.ChallengeTencent:
		return consumeRemoteFields(ctx, resolver, input, challenge, result, output)
	default:
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge result type is unsupported")
	}
}

func consumeRemoteToken(
	ctx context.Context,
	resolver secrets.Resolver,
	input ChallengePrepareInput,
	result contracts.JobResult,
	output map[string]any,
) (attemptbroker.ChallengeSolution, error) {
	const artifactRef = "artifacts/challenge-solution.secret"
	if !compatibilityExactKeys(output,
		"kind", "challengeType", "tokenRef", "secretArtifactRef") ||
		output["secretArtifactRef"] != artifactRef ||
		!reflect.DeepEqual(result.Diagnostics.ArtifactRefs, []string{artifactRef}) {
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge token output is invalid")
	}
	valueRef, ok := output["tokenRef"].(string)
	if !ok {
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge token reference is invalid")
	}
	reference, err := validateCompatibilitySecretFile(input.RunDirectory, artifactRef, valueRef)
	if err != nil {
		return attemptbroker.ChallengeSolution{}, err
	}
	token, err := resolver.Resolve(ctx, reference)
	token = normalizeFileTextSecret(token)
	if err != nil || !validChallengeSecret(token, attemptbroker.MaxChallengeSecretBytes) {
		secrets.Wipe(token)
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge token is invalid")
	}
	input.Redactor.AddSecret(token)
	return attemptbroker.ChallengeSolution{Kind: attemptbroker.SolutionToken, Token: token}, nil
}

func consumeRemoteFields(
	ctx context.Context,
	resolver secrets.Resolver,
	input ChallengePrepareInput,
	challenge attemptbroker.Challenge,
	result contracts.JobResult,
	output map[string]any,
) (attemptbroker.ChallengeSolution, error) {
	const artifactRef = "artifacts/challenge-fields.secret"
	if !compatibilityExactKeys(output,
		"kind", "challengeType", "fieldsRef", "fieldsArtifactRef") ||
		output["fieldsArtifactRef"] != artifactRef ||
		!reflect.DeepEqual(result.Diagnostics.ArtifactRefs, []string{artifactRef}) {
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge fields output is invalid")
	}
	valueRef, ok := output["fieldsRef"].(string)
	if !ok {
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge fields reference is invalid")
	}
	reference, err := validateCompatibilitySecretFile(input.RunDirectory, artifactRef, valueRef)
	if err != nil {
		return attemptbroker.ChallengeSolution{}, err
	}
	encoded, err := resolver.Resolve(ctx, reference)
	if err != nil || len(encoded) == 0 || len(encoded) > attemptbroker.MaxChallengeFields*attemptbroker.MaxChallengeFieldValueBytes {
		secrets.Wipe(encoded)
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge fields are invalid")
	}
	defer secrets.Wipe(encoded)
	values, err := decodeUniqueStringObject(encoded)
	if err != nil {
		return attemptbroker.ChallengeSolution{}, err
	}
	names := []string{
		"tencent_captcha_ticket", "tencent_captcha_randstr", "tencent_captcha_app_id",
	}
	if len(values) != len(names) {
		return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge fields are incomplete")
	}
	fields := make([]attemptbroker.ChallengeField, 0, len(names))
	for _, name := range names {
		value, exists := values[name]
		if !exists || !challengeFieldName.MatchString(name) ||
			!validChallengeSecret([]byte(value), attemptbroker.MaxChallengeFieldValueBytes) ||
			(name == "tencent_captcha_app_id" && value != challenge.SiteKey) {
			return attemptbroker.ChallengeSolution{}, fmt.Errorf("challenge field is invalid")
		}
		fieldValue := []byte(value)
		input.Redactor.AddSecret(fieldValue)
		fields = append(fields, attemptbroker.ChallengeField{Name: name, Value: fieldValue})
	}
	return attemptbroker.ChallengeSolution{Kind: attemptbroker.SolutionFields, Fields: fields}, nil
}

func decodeUniqueStringObject(payload []byte) (map[string]string, error) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("challenge fields object is invalid")
	}
	result := make(map[string]string)
	for decoder.More() {
		nameToken, err := decoder.Token()
		name, ok := nameToken.(string)
		if err != nil || !ok {
			return nil, fmt.Errorf("challenge field name is invalid")
		}
		if _, duplicate := result[name]; duplicate {
			return nil, fmt.Errorf("challenge field is duplicated")
		}
		var value string
		if decoder.Decode(&value) != nil {
			return nil, fmt.Errorf("challenge field value is invalid")
		}
		result[name] = value
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') {
		return nil, fmt.Errorf("challenge fields object is invalid")
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("challenge fields contain trailing JSON")
	}
	return result, nil
}

func validChallengeSecret(value []byte, maximum int) bool {
	if len(value) == 0 || len(value) > maximum || !utf8.Valid(value) {
		return false
	}
	return bytes.IndexFunc(value, func(character rune) bool {
		return character < 0x20 || character == 0x7f
	}) == -1
}

func removeChallengeArtifacts(runDirectory string) {
	artifactDirectory := filepath.Join(runDirectory, "artifacts")
	directoryInfo, err := os.Lstat(artifactDirectory)
	if err != nil || directoryInfo.Mode()&os.ModeSymlink != 0 || !directoryInfo.IsDir() {
		return
	}
	for _, relative := range []string{
		"challenge-solution.secret", "challenge-fields.secret",
	} {
		target := filepath.Join(artifactDirectory, relative)
		info, statErr := os.Lstat(target)
		if statErr == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
			_ = os.Remove(target)
		}
	}
}

func projectChallengeDispatchFailure(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, workers.ErrUnsupportedCapability) {
		return attemptbroker.NewFailure("unsupported_capability", "unsupported")
	}
	if errors.Is(err, workers.ErrWorkerUnavailable) || errors.Is(err, workers.ErrWorkerInterrupted) {
		return attemptbroker.NewFailure("transient_network", "provider_unavailable")
	}
	var typed *workflow.TypedError
	if errors.As(err, &typed) {
		switch typed.Category {
		case workflow.ErrorTransientNetwork:
			return attemptbroker.NewFailure("transient_network", "provider_unavailable")
		case workflow.ErrorStaleRemoteConfig:
			return attemptbroker.NewFailure("stale_remote_config", "stale_config")
		case workflow.ErrorInvalidConfig:
			return attemptbroker.NewFailure("invalid_config", "invalid_request")
		case workflow.ErrorUnsupportedCapability:
			return attemptbroker.NewFailure("unsupported_capability", "unsupported")
		case workflow.ErrorManualRequired:
			return attemptbroker.NewFailure("manual_required", "manual_action_required")
		}
	}
	return attemptbroker.NewFailure("fatal", "provider_failed")
}

func projectLocalSolverStartError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	switch {
	case errors.Is(err, solver.ErrInvalidConfig), errors.Is(err, solver.ErrDisabled):
		return attemptbroker.NewFailure("invalid_config", "invalid_request")
	case errors.Is(err, solver.ErrUnavailable):
		return attemptbroker.NewFailure("transient_network", "provider_unavailable")
	default:
		return attemptbroker.NewFailure("fatal", "provider_failed")
	}
}

func cloneChallengePrepareInput(input ChallengePrepareInput) ChallengePrepareInput {
	cloned := input
	if input.BrowserProxy.Lease != nil {
		lease := *input.BrowserProxy.Lease
		if input.BrowserProxy.Lease.Metadata != nil {
			lease.Metadata = cloneCompatibilityObject(input.BrowserProxy.Lease.Metadata)
		}
		cloned.BrowserProxy.Lease = &lease
	}
	if input.BrowserProxy.SecretReference != nil {
		reference := *input.BrowserProxy.SecretReference
		cloned.BrowserProxy.SecretReference = &reference
	}
	cloned.BrowserProxy.PinnedURL = append([]byte(nil), input.BrowserProxy.PinnedURL...)
	return cloned
}

func invalidChallengeConfiguration() error {
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  "challenge provider configuration is invalid",
		Cause:    ErrChallengeProviderFailed,
	}
}
