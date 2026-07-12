package pipeline

import (
	"bytes"
	"encoding/json"
	"io"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const (
	githubModeFixture = "fixture"
	githubModeLive    = "live"
)

var (
	githubConfigIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	githubUsernamePattern = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$`)
	githubLocalePattern   = regexp.MustCompile(`^[A-Za-z]{2,3}(?:-[A-Za-z0-9]{2,8})*$`)
	githubTimezonePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_+.-]*(?:/[A-Za-z0-9][A-Za-z0-9_+.-]*)*$`)
	githubVersionPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$`)
)

type githubProductionConfig struct {
	Mode                string
	SessionID           string
	SourceIdentityRef   string
	Username            string
	EmailSecretRef      string
	PasswordSecretRef   string
	OTPSecretRef        string
	LifecycleFixtureRef string
	MailboxResourceID   string
	OTP                 githubOTPConfig
	Browser             githubBrowserConfig
}

type githubOTPConfig struct {
	ProviderTask string
}

type githubBrowserConfig struct {
	Headless        bool
	Locale          string
	TimezoneID      string
	ProxyPolicy     string
	ProxyResourceID string
	ProxySecretRef  string
	ProxyProviderID string
	ProxyTags       []string
}

type githubOAuthConfig struct {
	Mode              string
	Live              githubProductionConfig
	OAuthFixtureRef   string
	SelectedGroupIDs  []string
	KeySecretRefs     map[string]string
	ConnectorVersions map[string]string
	SinkID            string
	SinkMapping       map[string]any
}

type githubFixtureProductionWire struct {
	Mode                *string `json:"mode"`
	SessionID           *string `json:"sessionId"`
	SourceIdentityRef   *string `json:"sourceIdentityRef"`
	EmailSecretRef      *string `json:"emailSecretRef"`
	PasswordSecretRef   *string `json:"passwordSecretRef"`
	OTPSecretRef        *string `json:"otpSecretRef"`
	LifecycleFixtureRef *string `json:"lifecycleFixtureRef"`
}

type githubLiveProductionWire struct {
	Mode              *string            `json:"mode"`
	SourceIdentityRef *string            `json:"sourceIdentityRef"`
	Username          *string            `json:"username"`
	EmailSecretRef    *string            `json:"emailSecretRef"`
	PasswordSecretRef *string            `json:"passwordSecretRef"`
	MailboxResourceID *string            `json:"mailboxResourceId"`
	OTP               *githubOTPWire     `json:"otp"`
	Browser           *githubBrowserWire `json:"browser"`
}

type githubOTPWire struct {
	ProviderTask *string `json:"providerTask"`
}

type githubBrowserWire struct {
	Headless        *bool     `json:"headless"`
	Locale          *string   `json:"locale"`
	TimezoneID      *string   `json:"timezoneId"`
	ProxyPolicy     *string   `json:"proxyPolicy"`
	ProxyResourceID *string   `json:"proxyResourceId"`
	ProxySecretRef  *string   `json:"proxySecretRef"`
	ProxyProviderID *string   `json:"proxyProviderId"`
	ProxyTags       *[]string `json:"proxyTags"`
}

type githubOAuthWire struct {
	Mode              *string            `json:"mode"`
	OAuthFixtureRef   *string            `json:"oauthFixtureRef"`
	SelectedGroupIDs  *[]string          `json:"selectedGroupIds"`
	KeySecretRefs     *map[string]string `json:"keySecretRefs"`
	ConnectorVersions *map[string]string `json:"connectorVersions"`
	SinkID            *string            `json:"sinkId"`
	SinkMapping       *map[string]any    `json:"sinkMapping"`
}

func decodeGitHubProductionConfig(job jobs.Job) (githubProductionConfig, error) {
	raw, err := rawGitHubSessionConfig(job)
	if err != nil {
		return githubProductionConfig{}, invalidGitHubProductionConfig()
	}
	mode, err := githubConfigMode(raw)
	if err != nil {
		return githubProductionConfig{}, invalidGitHubProductionConfig()
	}
	switch mode {
	case githubModeFixture:
		var wire githubFixtureProductionWire
		if strictGitHubDecode(raw, &wire) != nil || !validGitHubFixtureProduction(wire) {
			return githubProductionConfig{}, invalidGitHubProductionConfig()
		}
		return githubProductionConfig{
			Mode:                githubModeFixture,
			SessionID:           *wire.SessionID,
			SourceIdentityRef:   *wire.SourceIdentityRef,
			EmailSecretRef:      *wire.EmailSecretRef,
			PasswordSecretRef:   *wire.PasswordSecretRef,
			OTPSecretRef:        *wire.OTPSecretRef,
			LifecycleFixtureRef: *wire.LifecycleFixtureRef,
		}, nil
	case githubModeLive:
		var wire githubLiveProductionWire
		if strictGitHubDecode(raw, &wire) != nil || !validGitHubLiveProduction(wire) {
			return githubProductionConfig{}, invalidGitHubProductionConfig()
		}
		config := githubProductionConfig{
			Mode:              githubModeLive,
			SourceIdentityRef: *wire.SourceIdentityRef,
			Username:          *wire.Username,
			EmailSecretRef:    *wire.EmailSecretRef,
			PasswordSecretRef: *wire.PasswordSecretRef,
			MailboxResourceID: *wire.MailboxResourceID,
			OTP: githubOTPConfig{
				ProviderTask: *wire.OTP.ProviderTask,
			},
			Browser: githubBrowserConfig{
				Headless:    *wire.Browser.Headless,
				ProxyPolicy: *wire.Browser.ProxyPolicy,
			},
		}
		if wire.Browser.Locale != nil {
			config.Browser.Locale = *wire.Browser.Locale
		}
		if wire.Browser.TimezoneID != nil {
			config.Browser.TimezoneID = *wire.Browser.TimezoneID
		}
		if wire.Browser.ProxyResourceID != nil {
			config.Browser.ProxyResourceID = *wire.Browser.ProxyResourceID
		}
		if wire.Browser.ProxySecretRef != nil {
			config.Browser.ProxySecretRef = *wire.Browser.ProxySecretRef
		}
		if wire.Browser.ProxyProviderID != nil {
			config.Browser.ProxyProviderID = *wire.Browser.ProxyProviderID
		}
		if wire.Browser.ProxyTags != nil {
			config.Browser.ProxyTags = append([]string(nil), (*wire.Browser.ProxyTags)...)
		}
		return config, nil
	default:
		return githubProductionConfig{}, invalidGitHubProductionConfig()
	}
}

func decodeGitHubOAuthConfig(job jobs.Job) (githubOAuthConfig, error) {
	raw, err := rawGitHubSessionConfig(job)
	if err != nil {
		return githubOAuthConfig{}, invalidGitHubOAuthConfig()
	}
	mode, err := githubConfigMode(raw)
	if err != nil {
		return githubOAuthConfig{}, invalidGitHubOAuthConfig()
	}
	switch mode {
	case githubModeFixture:
		var wire githubOAuthWire
		if strictGitHubDecode(raw, &wire) != nil || !validGitHubOAuth(wire) {
			return githubOAuthConfig{}, invalidGitHubOAuthConfig()
		}
		return githubOAuthConfig{
			Mode:              githubModeFixture,
			OAuthFixtureRef:   *wire.OAuthFixtureRef,
			SelectedGroupIDs:  append([]string(nil), (*wire.SelectedGroupIDs)...),
			KeySecretRefs:     cloneStringMap(*wire.KeySecretRefs),
			ConnectorVersions: cloneStringMap(*wire.ConnectorVersions),
			SinkID:            *wire.SinkID,
			SinkMapping:       *wire.SinkMapping,
		}, nil
	case githubModeLive:
		production, err := decodeGitHubProductionConfig(job)
		if err != nil {
			return githubOAuthConfig{}, invalidGitHubOAuthConfig()
		}
		return githubOAuthConfig{Mode: githubModeLive, Live: production}, nil
	default:
		return githubOAuthConfig{}, invalidGitHubOAuthConfig()
	}
}

func rawGitHubSessionConfig(job jobs.Job) (json.RawMessage, error) {
	var snapshot struct {
		Config map[string]json.RawMessage `json:"config"`
	}
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &snapshot); err != nil {
		return nil, err
	}
	raw, exists := snapshot.Config["githubSession"]
	if !exists || len(raw) == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	return raw, nil
}

func githubConfigMode(raw json.RawMessage) (string, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return "", io.ErrUnexpectedEOF
	}
	encoded, exists := fields["mode"]
	if !exists {
		return "", io.ErrUnexpectedEOF
	}
	var mode string
	if err := json.Unmarshal(encoded, &mode); err != nil || mode == "" {
		return "", io.ErrUnexpectedEOF
	}
	return mode, nil
}

func strictGitHubDecode(raw json.RawMessage, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	return nil
}

func validGitHubFixtureProduction(wire githubFixtureProductionWire) bool {
	return stringMatches(wire.Mode, func(value string) bool { return value == githubModeFixture }) &&
		stringMatches(wire.SessionID, githubConfigIDPattern.MatchString) &&
		stringMatches(wire.SourceIdentityRef, githubConfigIDPattern.MatchString) &&
		validSecretReference(wire.EmailSecretRef) &&
		validSecretReference(wire.PasswordSecretRef) &&
		validSecretReference(wire.OTPSecretRef) &&
		stringMatches(wire.LifecycleFixtureRef, validFixtureReference)
}

func validGitHubLiveProduction(wire githubLiveProductionWire) bool {
	if !stringMatches(wire.Mode, func(value string) bool { return value == githubModeLive }) ||
		!stringMatches(wire.SourceIdentityRef, githubConfigIDPattern.MatchString) ||
		!stringMatches(wire.Username, validGitHubUsername) ||
		!validSecretReference(wire.EmailSecretRef) ||
		!validSecretReference(wire.PasswordSecretRef) ||
		!stringMatches(wire.MailboxResourceID, githubConfigIDPattern.MatchString) ||
		wire.OTP == nil ||
		!stringMatches(wire.OTP.ProviderTask, func(value string) bool { return value == "mail.otp.poll" }) ||
		wire.Browser == nil {
		return false
	}
	return validGitHubBrowser(*wire.Browser)
}

func validGitHubBrowser(wire githubBrowserWire) bool {
	if wire.Headless == nil || wire.ProxyPolicy == nil {
		return false
	}
	if wire.Locale != nil && (len(*wire.Locale) > 32 || !githubLocalePattern.MatchString(*wire.Locale)) {
		return false
	}
	if wire.TimezoneID != nil && (len(*wire.TimezoneID) > 64 || !githubTimezonePattern.MatchString(*wire.TimezoneID)) {
		return false
	}
	resourcePresent := wire.ProxyResourceID != nil
	secretPresent := wire.ProxySecretRef != nil
	providerPresent := wire.ProxyProviderID != nil
	tagsPresent := wire.ProxyTags != nil
	if resourcePresent && !githubConfigIDPattern.MatchString(*wire.ProxyResourceID) {
		return false
	}
	if secretPresent && !validSecretReference(wire.ProxySecretRef) {
		return false
	}
	if providerPresent && !githubConfigIDPattern.MatchString(*wire.ProxyProviderID) {
		return false
	}
	if tagsPresent && !validGitHubProxyTags(*wire.ProxyTags) {
		return false
	}
	switch *wire.ProxyPolicy {
	case "direct":
		return !resourcePresent && !secretPresent && !providerPresent && !tagsPresent
	case "optional":
		if resourcePresent != secretPresent || (resourcePresent && providerPresent) {
			return false
		}
		return !tagsPresent || providerPresent
	case "required":
		if resourcePresent != secretPresent || (resourcePresent && providerPresent) {
			return false
		}
		return (resourcePresent && secretPresent) || providerPresent
	default:
		return false
	}
}

func validGitHubProxyTags(values []string) bool {
	if len(values) > 16 {
		return false
	}
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if !githubConfigIDPattern.MatchString(value) {
			return false
		}
		if _, duplicate := seen[value]; duplicate {
			return false
		}
		seen[value] = struct{}{}
	}
	return true
}

func validGitHubOAuth(wire githubOAuthWire) bool {
	if !stringMatches(wire.Mode, func(value string) bool { return value == githubModeFixture }) ||
		!stringMatches(wire.OAuthFixtureRef, validFixtureReference) ||
		wire.SelectedGroupIDs == nil || len(*wire.SelectedGroupIDs) == 0 ||
		wire.KeySecretRefs == nil || len(*wire.KeySecretRefs) == 0 ||
		wire.ConnectorVersions == nil || len(*wire.ConnectorVersions) == 0 ||
		!stringMatches(wire.SinkID, githubConfigIDPattern.MatchString) ||
		wire.SinkMapping == nil || *wire.SinkMapping == nil {
		return false
	}
	seenGroups := make(map[string]struct{}, len(*wire.SelectedGroupIDs))
	for _, identifier := range *wire.SelectedGroupIDs {
		if !githubConfigIDPattern.MatchString(identifier) {
			return false
		}
		if _, duplicate := seenGroups[identifier]; duplicate {
			return false
		}
		seenGroups[identifier] = struct{}{}
	}
	for inputName, reference := range *wire.KeySecretRefs {
		if !githubConfigIDPattern.MatchString(inputName) || !validSecretReference(&reference) {
			return false
		}
	}
	for connectorID, version := range *wire.ConnectorVersions {
		if !githubConfigIDPattern.MatchString(connectorID) || !githubVersionPattern.MatchString(version) {
			return false
		}
	}
	return true
}

func validGitHubUsername(value string) bool {
	return githubUsernamePattern.MatchString(value) && !strings.Contains(value, "--")
}

func validSecretReference(raw *string) bool {
	if raw == nil {
		return false
	}
	_, err := secrets.ParseReference(*raw)
	return err == nil
}

func validFixtureReference(value string) bool {
	if value == "" || strings.ContainsAny(value, "\x00\r\n") || filepath.IsAbs(value) {
		return false
	}
	cleaned := filepath.Clean(filepath.FromSlash(value))
	return cleaned != "." && cleaned != ".." && !strings.HasPrefix(cleaned, ".."+string(filepath.Separator))
}

func stringMatches(value *string, matches func(string) bool) bool {
	return value != nil && matches(*value)
}

func cloneStringMap(input map[string]string) map[string]string {
	result := make(map[string]string, len(input))
	for key, value := range input {
		result[key] = value
	}
	return result
}

func invalidGitHubProductionConfig() error {
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  "GitHub production configuration is invalid",
	}
}

func invalidGitHubOAuthConfig() error {
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  "GitHub OAuth configuration is invalid",
	}
}
