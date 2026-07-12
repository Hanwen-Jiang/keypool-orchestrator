package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestGitHubProductionConfigAcceptsDisjointFixtureAndLiveShapes(t *testing.T) {
	fixture, err := decodeGitHubProductionConfig(githubConfigJob(t, fixtureGitHubProductionConfig()))
	if err != nil {
		t.Fatalf("decode fixture GitHub production config: %v", err)
	}
	if fixture.Mode != "fixture" || fixture.SessionID != "session-fixture" ||
		fixture.OTPSecretRef != "env://FIXTURE_GITHUB_OTP" {
		t.Fatalf("fixture GitHub production config=%#v", fixture)
	}

	live, err := decodeGitHubProductionConfig(githubConfigJob(t, liveGitHubProductionConfig("direct")))
	if err != nil {
		t.Fatalf("decode live GitHub production config: %v", err)
	}
	if live.Mode != "live" || live.SessionID != "" || live.OTP.ProviderTask != "mail.otp.poll" ||
		live.Browser.ProxyPolicy != "direct" || live.Browser.ProxyResourceID != "" {
		t.Fatalf("live GitHub production config=%#v", live)
	}
}

func TestGitHubProductionConfigRejectsMissingModeAndCrossModeFields(t *testing.T) {
	tests := []struct {
		name   string
		config map[string]any
	}{
		{name: "missing mode", config: withoutGitHubField(fixtureGitHubProductionConfig(), "mode")},
		{name: "unknown mode", config: withGitHubField(fixtureGitHubProductionConfig(), "mode", "automatic")},
		{name: "fixture missing OTP", config: withoutGitHubField(fixtureGitHubProductionConfig(), "otpSecretRef")},
		{name: "fixture with browser", config: withGitHubField(fixtureGitHubProductionConfig(), "browser", directBrowserConfig())},
		{name: "fixture with live mailbox", config: withGitHubField(fixtureGitHubProductionConfig(), "mailboxResourceId", "mailbox-live")},
		{name: "live with session ID", config: withGitHubField(liveGitHubProductionConfig("direct"), "sessionId", "fixture-session")},
		{name: "live with fixture OTP", config: withGitHubField(liveGitHubProductionConfig("direct"), "otpSecretRef", "env://FIXTURE_OTP")},
		{name: "live with fixture lifecycle", config: withGitHubField(liveGitHubProductionConfig("direct"), "lifecycleFixtureRef", "github-node/github-lifecycle.json")},
		{name: "unknown top-level field", config: withGitHubField(liveGitHubProductionConfig("direct"), "broker", map[string]any{})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := decodeGitHubProductionConfig(githubConfigJob(t, test.config)); err == nil {
				t.Fatalf("invalid GitHub production config was accepted: %#v", test.config)
			}
		})
	}
}

func TestGitHubBrowserConfigRejectsUnknownKeysAndEnforcesProxyPolicies(t *testing.T) {
	for _, field := range []string{
		"executablePath", "args", "env", "userDataDir", "origin", "script", "url",
	} {
		t.Run("unknown "+field, func(t *testing.T) {
			config := liveGitHubProductionConfig("direct")
			browser := cloneGitHubMap(config["browser"].(map[string]any))
			browser[field] = "forbidden"
			config["browser"] = browser
			if _, err := decodeGitHubProductionConfig(githubConfigJob(t, config)); err == nil {
				t.Fatalf("browser field %q was accepted", field)
			}
		})
	}

	tests := []struct {
		name    string
		browser map[string]any
		valid   bool
	}{
		{name: "direct", browser: directBrowserConfig(), valid: true},
		{name: "direct with resource", browser: withBrowserFields(directBrowserConfig(), map[string]any{
			"proxyResourceId": "proxy-a", "proxySecretRef": "env://PROXY_A",
		})},
		{name: "required pair", browser: withBrowserFields(requiredBrowserConfig(), map[string]any{
			"proxyResourceId": "proxy-a", "proxySecretRef": "env://PROXY_A",
		}), valid: true},
		{name: "required missing pair", browser: requiredBrowserConfig()},
		{name: "optional direct", browser: optionalBrowserConfig(), valid: true},
		{name: "optional pair", browser: withBrowserFields(optionalBrowserConfig(), map[string]any{
			"proxyResourceId": "proxy-a", "proxySecretRef": "env://PROXY_A",
		}), valid: true},
		{name: "optional resource only", browser: withBrowserFields(optionalBrowserConfig(), map[string]any{
			"proxyResourceId": "proxy-a",
		})},
		{name: "optional secret only", browser: withBrowserFields(optionalBrowserConfig(), map[string]any{
			"proxySecretRef": "env://PROXY_A",
		})},
		{name: "required provider", browser: withBrowserFields(requiredBrowserConfig(), map[string]any{
			"proxyProviderId": "proxy-static-secret", "proxyTags": []any{"region-us", "residential"},
		}), valid: true},
		{name: "optional provider", browser: withBrowserFields(optionalBrowserConfig(), map[string]any{
			"proxyProviderId": "proxy-rotating-gateway",
		}), valid: true},
		{name: "direct provider", browser: withBrowserFields(directBrowserConfig(), map[string]any{
			"proxyProviderId": "proxy-static-secret",
		})},
		{name: "required provider and exact pair", browser: withBrowserFields(requiredBrowserConfig(), map[string]any{
			"proxyProviderId": "proxy-static-secret", "proxyResourceId": "proxy-a", "proxySecretRef": "env://PROXY_A",
		})},
		{name: "tags without provider", browser: withBrowserFields(requiredBrowserConfig(), map[string]any{
			"proxyTags": []any{"region-us"},
		})},
		{name: "duplicate tags", browser: withBrowserFields(requiredBrowserConfig(), map[string]any{
			"proxyProviderId": "proxy-static-secret", "proxyTags": []any{"region-us", "region-us"},
		})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := liveGitHubProductionConfig("direct")
			config["browser"] = test.browser
			_, err := decodeGitHubProductionConfig(githubConfigJob(t, config))
			if test.valid && err != nil {
				t.Fatalf("valid proxy policy rejected: %v", err)
			}
			if !test.valid && err == nil {
				t.Fatalf("invalid proxy policy was accepted: %#v", test.browser)
			}
		})
	}

	for name, browser := range map[string]map[string]any{
		"missing headless":   withoutGitHubField(directBrowserConfig(), "headless"),
		"invalid locale":     withBrowserFields(directBrowserConfig(), map[string]any{"locale": "invalid locale"}),
		"invalid timezone":   withBrowserFields(directBrowserConfig(), map[string]any{"timezoneId": "../timezone"}),
		"unknown nested key": withBrowserFields(directBrowserConfig(), map[string]any{"viewport": map[string]any{}}),
	} {
		t.Run(name, func(t *testing.T) {
			config := liveGitHubProductionConfig("direct")
			config["browser"] = browser
			if _, err := decodeGitHubProductionConfig(githubConfigJob(t, config)); err == nil {
				t.Fatalf("invalid browser configuration was accepted: %#v", browser)
			}
		})
	}
}

func TestGitHubProductionConfigErrorsDoNotReflectSecretInputs(t *testing.T) {
	const marker = "DO_NOT_REFLECT_GITHUB_SECRET_MARKER"
	config := liveGitHubProductionConfig("direct")
	config["emailSecretRef"] = "unsupported://" + marker
	_, err := decodeGitHubProductionConfig(githubConfigJob(t, config))
	if err == nil {
		t.Fatal("invalid GitHub secret reference was accepted")
	}
	assertConfigErrorDoesNotReflect(t, err, marker)
}

func TestGitHubLiveProductionFailsClosedUntilResourceCompositionIsAvailable(t *testing.T) {
	job := githubConfigJob(t, liveGitHubProductionConfig("direct"))
	job.ID = "job-live-config"
	job.Protocol = "gh-session"
	job.JobType = "github.session.produce"
	attempt := jobs.Attempt{ID: "attempt-live-config", JobID: job.ID}

	_, err := (&Runner{}).runGitHubSessionProduction(context.Background(), job, attempt)
	var failure *workflow.TypedError
	if !errors.As(err, &failure) || failure.Category != workflow.ErrorUnsupportedCapability {
		t.Fatalf("live GitHub production error=%#v", err)
	}
}

func TestGitHubOAuthConfigSupportsDisjointFixtureAndLiveModes(t *testing.T) {
	valid := map[string]any{
		"mode":              "fixture",
		"oauthFixtureRef":   "github-node/oauth-consume.json",
		"selectedGroupIds":  []any{"group-default"},
		"keySecretRefs":     map[string]any{"group-default": "env://FIXTURE_GROUP_KEY"},
		"connectorVersions": map[string]any{"github-node": "0.2.0"},
		"sinkId":            "sink-local",
		"sinkMapping":       map[string]any{"groups": []any{"group-default"}},
	}
	decoded, err := decodeGitHubOAuthConfig(githubConfigJob(t, valid))
	if err != nil || decoded.Mode != "fixture" || len(decoded.SelectedGroupIDs) != 1 {
		t.Fatalf("fixture OAuth config=%#v error=%v", decoded, err)
	}
	live := liveGitHubProductionConfig("direct")
	liveDecoded, err := decodeGitHubOAuthConfig(githubConfigJob(t, live))
	if err != nil {
		t.Fatalf("live OAuth config rejected: %v", err)
	}
	if liveDecoded.Mode != githubModeLive {
		t.Fatalf("live OAuth mode=%q", liveDecoded.Mode)
	}
	for _, invalid := range []map[string]any{
		withGitHubField(valid, "mode", "live"),
		withoutGitHubField(valid, "oauthFixtureRef"),
		withGitHubField(valid, "browser", directBrowserConfig()),
		withGitHubField(valid, "sessionId", "fixture-session"),
	} {
		if _, err := decodeGitHubOAuthConfig(githubConfigJob(t, invalid)); err == nil {
			t.Fatalf("invalid OAuth config was accepted: %#v", invalid)
		}
	}
}

func githubConfigJob(t *testing.T, config map[string]any) jobs.Job {
	t.Helper()
	encoded, err := json.Marshal(map[string]any{
		"config": map[string]any{"githubSession": config},
	})
	if err != nil {
		t.Fatalf("encode GitHub job config: %v", err)
	}
	return jobs.Job{ResolvedConfigJSON: string(encoded)}
}

func fixtureGitHubProductionConfig() map[string]any {
	return map[string]any{
		"mode":                "fixture",
		"sessionId":           "session-fixture",
		"sourceIdentityRef":   "identity-fixture",
		"emailSecretRef":      "env://FIXTURE_GITHUB_EMAIL",
		"passwordSecretRef":   "env://FIXTURE_GITHUB_PASSWORD",
		"otpSecretRef":        "env://FIXTURE_GITHUB_OTP",
		"lifecycleFixtureRef": "github-node/github-lifecycle.json",
	}
}

func liveGitHubProductionConfig(proxyPolicy string) map[string]any {
	return map[string]any{
		"mode":              "live",
		"sourceIdentityRef": "identity-live",
		"username":          "live-user",
		"emailSecretRef":    "env://LIVE_GITHUB_EMAIL",
		"passwordSecretRef": "env://LIVE_GITHUB_PASSWORD",
		"mailboxResourceId": "mailbox-live",
		"otp":               map[string]any{"providerTask": "mail.otp.poll"},
		"browser":           browserConfig(proxyPolicy),
	}
}

func directBrowserConfig() map[string]any   { return browserConfig("direct") }
func requiredBrowserConfig() map[string]any { return browserConfig("required") }
func optionalBrowserConfig() map[string]any { return browserConfig("optional") }

func browserConfig(proxyPolicy string) map[string]any {
	return map[string]any{
		"headless": true, "locale": "en-US", "timezoneId": "UTC", "proxyPolicy": proxyPolicy,
	}
}

func withBrowserFields(value map[string]any, fields map[string]any) map[string]any {
	result := cloneGitHubMap(value)
	for name, item := range fields {
		result[name] = item
	}
	return result
}

func withGitHubField(value map[string]any, name string, item any) map[string]any {
	result := cloneGitHubMap(value)
	result[name] = item
	return result
}

func withoutGitHubField(value map[string]any, name string) map[string]any {
	result := cloneGitHubMap(value)
	delete(result, name)
	return result
}

func cloneGitHubMap(value map[string]any) map[string]any {
	encoded, _ := json.Marshal(value)
	var result map[string]any
	_ = json.Unmarshal(encoded, &result)
	return result
}

func assertConfigErrorDoesNotReflect(t *testing.T, err error, marker string) {
	t.Helper()
	if err != nil && strings.Contains(err.Error(), marker) {
		t.Fatalf("config error reflected input marker: %v", err)
	}
}
