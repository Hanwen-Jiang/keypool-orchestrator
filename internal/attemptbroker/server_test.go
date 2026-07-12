package attemptbroker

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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBrokerCreatesOwnerOnlySocketHandlesOneUseAndWipesSecrets(t *testing.T) {
	runDirectory := brokerRunDirectory(t)
	registrar := &recordingRegistrar{}
	var calls atomic.Int32
	var returnedBuffers [][]byte
	server := startTestBroker(t, runDirectory, registrar, func(_ context.Context, request Request) ([]byte, error) {
		calls.Add(1)
		code := []byte("86427531")
		returnedBuffers = append(returnedBuffers, code)
		return code, nil
	})
	token := server.CapabilityToken()
	if len(token) < 32 || !registrar.contains(token) {
		t.Fatalf("broker capability token was not generated and registered")
	}
	assertBrokerFilesystem(t, runDirectory, server.SocketPath())

	response := exchangeBrokerFrame(t, server.SocketPath(), requestFrame(token, PurposeGitHubSignup))
	if !response.OK || response.Code != "86427531" {
		t.Fatalf("broker response=%#v", response)
	}
	duplicate := exchangeBrokerFrame(
		t, server.SocketPath(), requestFrame(token, PurposeGitHubSignup),
	)
	if duplicate.OK || duplicate.Error == nil || duplicate.Error.ReasonCode != "invalid_request" {
		t.Fatalf("duplicate broker response=%#v", duplicate)
	}
	if calls.Load() != 1 {
		t.Fatalf("provider calls=%d want 1", calls.Load())
	}
	for _, buffer := range returnedBuffers {
		if !allZero(buffer) {
			t.Fatalf("provider code buffer was not wiped")
		}
	}
	if err := server.Close(); err != nil {
		t.Fatalf("close broker: %v", err)
	}
	assertBrokerRemoved(t, runDirectory)
	if !allZero(token) {
		t.Fatalf("caller capability token copy was not wiped after close")
	}
}

func TestBrokerSolvesClosedChallengeOnceAndRedactsTypedResults(t *testing.T) {
	tests := []struct {
		name      string
		challenge Challenge
		solution  func() ChallengeSolution
		assert    func(*testing.T, Response)
		secrets   [][]byte
	}{
		{
			name: "token",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeTurnstile,
				WebsiteURL: "https://github.com/signup", SiteKey: "0x4AAAAAAFixtureKey",
				Metadata: map[string]string{"action": "signup"},
			},
			solution: func() ChallengeSolution {
				return ChallengeSolution{Kind: SolutionToken, Token: []byte("FIXTURE.CHALLENGE.TOKEN")}
			},
			assert: func(t *testing.T, response Response) {
				t.Helper()
				if response.Solution == nil || response.Solution.Kind != SolutionToken ||
					response.Solution.Token != "FIXTURE.CHALLENGE.TOKEN" {
					t.Fatalf("token solution=%#v", response.Solution)
				}
			},
			secrets: [][]byte{[]byte("FIXTURE.CHALLENGE.TOKEN")},
		},
		{
			name: "fields",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeTencent,
				WebsiteURL: "https://github.com/signup", SiteKey: "197704874",
			},
			solution: func() ChallengeSolution {
				return ChallengeSolution{Kind: SolutionFields, Fields: []ChallengeField{
					{Name: "tencent_captcha_ticket", Value: []byte("FIXTURE_TICKET")},
					{Name: "tencent_captcha_randstr", Value: []byte("FIXTURE_RANDSTR")},
					{Name: "tencent_captcha_app_id", Value: []byte("197704874")},
				}}
			},
			assert: func(t *testing.T, response Response) {
				t.Helper()
				if response.Solution == nil || response.Solution.Kind != SolutionFields ||
					response.Solution.Fields["tencent_captcha_ticket"] != "FIXTURE_TICKET" ||
					response.Solution.Fields["tencent_captcha_randstr"] != "FIXTURE_RANDSTR" ||
					response.Solution.Fields["tencent_captcha_app_id"] != "197704874" {
					t.Fatalf("field solution=%#v", response.Solution)
				}
			},
			secrets: [][]byte{
				[]byte("FIXTURE_TICKET"), []byte("FIXTURE_RANDSTR"), []byte("197704874"),
			},
		},
		{
			name: "coordinates",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeGoCaptchaCoordinates,
				WebsiteURL: "https://github.com/signup", SiteKey: "fixture-captcha-key",
				Metadata: map[string]string{"imageRef": "artifacts/challenge.png"},
				Bounds:   &CoordinateBounds{Width: 320, Height: 240},
			},
			solution: func() ChallengeSolution {
				return ChallengeSolution{Kind: SolutionCoordinates, Coordinates: []Coordinate{
					{X: 12, Y: 34}, {X: 56, Y: 78},
				}}
			},
			assert: func(t *testing.T, response Response) {
				t.Helper()
				if response.Solution == nil || response.Solution.Kind != SolutionCoordinates ||
					len(response.Solution.Coordinates) != 2 ||
					response.Solution.Coordinates[1] != (Coordinate{X: 56, Y: 78}) {
					t.Fatalf("coordinate solution=%#v", response.Solution)
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runDirectory := brokerRunDirectory(t)
			registrar := &recordingRegistrar{}
			var calls atomic.Int32
			var returned ChallengeSolution
			server := startTestChallengeBroker(
				t, runDirectory, registrar,
				func(_ context.Context, request ChallengeRequest) (ChallengeSolution, error) {
					calls.Add(1)
					if request.IdentityRef != "identity-broker" || request.Purpose != PurposeGitHubSignup ||
						request.Challenge.Type != test.challenge.Type ||
						request.Challenge.WebsiteURL != test.challenge.WebsiteURL {
						t.Fatalf("challenge request=%#v", request)
					}
					returned = test.solution()
					return returned, nil
				},
			)
			token := server.CapabilityToken()
			frame := challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, test.challenge)
			response := exchangeBrokerFrame(t, server.SocketPath(), frame)
			if !response.OK || response.Code != "" || response.Error != nil {
				t.Fatalf("challenge response=%#v", response)
			}
			test.assert(t, response)
			for _, secret := range test.secrets {
				if !registrar.contains(secret) {
					t.Fatalf("challenge secret was not registered: %q", secret)
				}
			}
			if response := exchangeBrokerFrame(t, server.SocketPath(), frame); response.OK ||
				response.Error == nil || response.Error.ReasonCode != "invalid_request" {
				t.Fatalf("replayed challenge response=%#v", response)
			}
			if calls.Load() != 1 {
				t.Fatalf("challenge provider calls=%d want 1", calls.Load())
			}
			for _, field := range returned.Fields {
				if !allZero(field.Value) {
					t.Fatalf("challenge field buffer was not wiped")
				}
			}
			if !allZero(returned.Token) {
				t.Fatalf("challenge token buffer was not wiped")
			}
		})
	}
}

func TestBrokerIssuesIndependentSingleUseTokensForOTPAndChallenge(t *testing.T) {
	runDirectory := brokerRunDirectory(t)
	var otpCalls atomic.Int32
	var challengeCalls atomic.Int32
	server, err := Start(context.Background(), Options{
		RunDirectory: runDirectory,
		IdentityRef:  "identity-broker",
		Purpose:      PurposeGitHubSignup,
		Deadline:     time.Now().Add(2 * time.Second),
		Random: bytes.NewReader(append(
			append(
				bytes.Repeat([]byte{0x3d}, capabilityTokenBytes),
				bytes.Repeat([]byte{0x3d}, capabilityTokenBytes)...,
			),
			bytes.Repeat([]byte{0x4e}, capabilityTokenBytes)...,
		)),
		Handler: func(context.Context, Request) ([]byte, error) {
			otpCalls.Add(1)
			return []byte("86427531"), nil
		},
		ChallengeHandler: func(context.Context, ChallengeRequest) (ChallengeSolution, error) {
			challengeCalls.Add(1)
			return ChallengeSolution{Kind: SolutionToken, Token: []byte("FIXTURE.CHALLENGE.TOKEN")}, nil
		},
	})
	if err != nil {
		t.Fatalf("start dual-operation broker: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	otpToken := server.CapabilityTokenFor(OperationMailOTPPoll)
	challengeToken := server.CapabilityTokenFor(OperationChallengeSolve)
	if len(otpToken) == 0 || len(challengeToken) == 0 || bytes.Equal(otpToken, challengeToken) {
		t.Fatalf("operation tokens were not independently generated")
	}

	challenge := Challenge{
		SchemaVersion: "v1", Type: ChallengeTurnstile,
		WebsiteURL: "https://github.com/signup", SiteKey: "0x4AAAAAAFixtureKey",
	}
	crossed := exchangeBrokerFrame(
		t, server.SocketPath(),
		challengeRequestFrame(otpToken, "identity-broker", PurposeGitHubSignup, challenge),
	)
	if crossed.OK || crossed.Error == nil || crossed.Error.ReasonCode != "invalid_request" {
		t.Fatalf("cross-operation token response=%#v", crossed)
	}
	solved := exchangeBrokerFrame(
		t, server.SocketPath(),
		challengeRequestFrame(challengeToken, "identity-broker", PurposeGitHubSignup, challenge),
	)
	if !solved.OK || solved.Solution == nil || solved.Solution.Token != "FIXTURE.CHALLENGE.TOKEN" {
		t.Fatalf("challenge response=%#v", solved)
	}
	replayed := exchangeBrokerFrame(
		t, server.SocketPath(),
		challengeRequestFrame(challengeToken, "identity-broker", PurposeGitHubSignup, challenge),
	)
	if replayed.OK || replayed.Error == nil || replayed.Error.ReasonCode != "invalid_request" {
		t.Fatalf("replayed challenge response=%#v", replayed)
	}
	otp := exchangeBrokerFrame(t, server.SocketPath(), requestFrame(otpToken, PurposeGitHubSignup))
	if !otp.OK || otp.Code != "86427531" {
		t.Fatalf("OTP response=%#v", otp)
	}
	if otpCalls.Load() != 1 || challengeCalls.Load() != 1 {
		t.Fatalf("provider calls OTP=%d challenge=%d", otpCalls.Load(), challengeCalls.Load())
	}
}

func TestBrokerRejectsInvalidChallengeShapesBeforeProvider(t *testing.T) {
	valid := Challenge{
		SchemaVersion: "v1", Type: ChallengeTurnstile,
		WebsiteURL: "https://github.com/signup", SiteKey: "0x4AAAAAAFixtureKey",
	}
	tests := []struct {
		name  string
		frame func([]byte) []byte
	}{
		{
			name: "OTP request contains challenge field",
			frame: func(token []byte) []byte {
				return rawFrame(map[string]any{
					"schemaVersion": "v1", "operation": OperationMailOTPPoll,
					"capabilityToken": string(token), "identityRef": "identity-broker",
					"purpose": PurposeGitHubSignup, "challenge": challengeWireValue(valid),
				})
			},
		},
		{
			name: "challenge request contains OTP field",
			frame: func(token []byte) []byte {
				return rawFrame(map[string]any{
					"schemaVersion": "v1", "operation": OperationChallengeSolve,
					"capabilityToken": string(token), "identityRef": "identity-broker",
					"purpose": PurposeGitHubSignup, "challenge": challengeWireValue(valid),
					"code": "123456",
				})
			},
		},
		{
			name: "unknown challenge type",
			frame: func(token []byte) []byte {
				challenge := valid
				challenge.Type = "invented-challenge"
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "oversized website URL",
			frame: func(token []byte) []byte {
				challenge := valid
				challenge.WebsiteURL = "https://github.com/" + strings.Repeat("a", MaxChallengeURLBytes)
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "oversized site key",
			frame: func(token []byte) []byte {
				challenge := valid
				challenge.SiteKey = strings.Repeat("k", MaxChallengeSiteKeyBytes+1)
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "unknown metadata key",
			frame: func(token []byte) []byte {
				challenge := valid
				challenge.Metadata = map[string]string{"proxyURL": "http://proxy.invalid"}
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "oversized metadata value",
			frame: func(token []byte) []byte {
				challenge := valid
				challenge.Metadata = map[string]string{
					"action": strings.Repeat("a", MaxChallengeMetadataValueBytes+1),
				}
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "arbitrary metadata JSON",
			frame: func(token []byte) []byte {
				value := challengeWireValue(valid)
				value["metadata"] = map[string]any{"action": map[string]any{"nested": true}}
				return rawChallengeRequestFrame(
					token, "identity-broker", PurposeGitHubSignup, value,
				)
			},
		},
		{
			name: "coordinate bounds exceed limit",
			frame: func(token []byte) []byte {
				challenge := Challenge{
					SchemaVersion: "v1", Type: ChallengeSlide,
					WebsiteURL: "https://github.com/signup",
					Bounds:     &CoordinateBounds{Width: MaxChallengeDimension + 1, Height: 240},
				}
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "coordinate shape has no bounds",
			frame: func(token []byte) []byte {
				challenge := Challenge{
					SchemaVersion: "v1", Type: ChallengeGoCaptchaCoordinates,
					WebsiteURL: "https://github.com/signup", SiteKey: "fixture-key",
				}
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "token shape contains bounds",
			frame: func(token []byte) []byte {
				challenge := valid
				challenge.Bounds = &CoordinateBounds{Width: 320, Height: 240}
				return challengeRequestFrame(token, "identity-broker", PurposeGitHubSignup, challenge)
			},
		},
		{
			name: "duplicate top-level field",
			frame: func(token []byte) []byte {
				return []byte(`{"schemaVersion":"v1","operation":"challenge.solve","capabilityToken":"` +
					string(token) + `","identityRef":"identity-broker","purpose":"github-signup",` +
					`"purpose":"github-signup","challenge":{"schemaVersion":"v1","type":"turnstile",` +
					`"websiteURL":"https://github.com/signup","siteKey":"fixture-key"}}` + "\n")
			},
		},
		{
			name: "duplicate nested challenge field",
			frame: func(token []byte) []byte {
				return []byte(`{"schemaVersion":"v1","operation":"challenge.solve","capabilityToken":"` +
					string(token) + `","identityRef":"identity-broker","purpose":"github-signup",` +
					`"challenge":{"schemaVersion":"v1","type":"turnstile","type":"hcaptcha",` +
					`"websiteURL":"https://github.com/signup","siteKey":"fixture-key"}}` + "\n")
			},
		},
		{
			name: "duplicate metadata field",
			frame: func(token []byte) []byte {
				return []byte(`{"schemaVersion":"v1","operation":"challenge.solve","capabilityToken":"` +
					string(token) + `","identityRef":"identity-broker","purpose":"github-signup",` +
					`"challenge":{"schemaVersion":"v1","type":"turnstile",` +
					`"websiteURL":"https://github.com/signup","siteKey":"fixture-key",` +
					`"metadata":{"action":"signup","action":"login"}}}` + "\n")
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runDirectory := brokerRunDirectory(t)
			var calls atomic.Int32
			server := startTestChallengeBroker(
				t, runDirectory, nil,
				func(context.Context, ChallengeRequest) (ChallengeSolution, error) {
					calls.Add(1)
					return ChallengeSolution{Kind: SolutionToken, Token: []byte("fixture-token")}, nil
				},
			)
			response := exchangeBrokerFrame(
				t, server.SocketPath(), test.frame(server.CapabilityToken()),
			)
			if response.OK || response.Error == nil || response.Error.Category != "invalid_config" ||
				response.Error.ReasonCode != "invalid_request" {
				t.Fatalf("invalid challenge response=%#v", response)
			}
			if calls.Load() != 0 {
				t.Fatalf("invalid challenge called provider %d time(s)", calls.Load())
			}
		})
	}
}

func TestBrokerRejectsInvalidChallengeSolutionsWithoutProjection(t *testing.T) {
	tests := []struct {
		name      string
		challenge Challenge
		solution  ChallengeSolution
	}{
		{
			name: "wrong variant",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeTencent,
				WebsiteURL: "https://github.com/signup", SiteKey: "197704874",
			},
			solution: ChallengeSolution{Kind: SolutionToken, Token: []byte("PRIVATE_PROVIDER_VALUE")},
		},
		{
			name: "unknown field",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeTencent,
				WebsiteURL: "https://github.com/signup", SiteKey: "197704874",
			},
			solution: ChallengeSolution{Kind: SolutionFields, Fields: []ChallengeField{
				{Name: "provider_debug", Value: []byte("PRIVATE_PROVIDER_VALUE")},
			}},
		},
		{
			name: "coordinate outside declared bounds",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeGoCaptchaCoordinates,
				WebsiteURL: "https://github.com/signup", SiteKey: "fixture-key",
				Bounds: &CoordinateBounds{Width: 320, Height: 240},
			},
			solution: ChallengeSolution{
				Kind: SolutionCoordinates, Coordinates: []Coordinate{{X: 320, Y: 10}},
			},
		},
		{
			name: "duplicate coordinates",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeSlide,
				WebsiteURL: "https://github.com/signup",
				Bounds:     &CoordinateBounds{Width: 320, Height: 240},
			},
			solution: ChallengeSolution{
				Kind:        SolutionCoordinates,
				Coordinates: []Coordinate{{X: 12, Y: 34}, {X: 12, Y: 34}},
			},
		},
		{
			name: "oversized token",
			challenge: Challenge{
				SchemaVersion: "v1", Type: ChallengeTurnstile,
				WebsiteURL: "https://github.com/signup", SiteKey: "fixture-key",
			},
			solution: ChallengeSolution{
				Kind: SolutionToken, Token: bytes.Repeat([]byte("x"), MaxChallengeSecretBytes+1),
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runDirectory := brokerRunDirectory(t)
			server := startTestChallengeBroker(
				t, runDirectory, nil,
				func(context.Context, ChallengeRequest) (ChallengeSolution, error) {
					return test.solution, nil
				},
			)
			response := exchangeBrokerFrame(t, server.SocketPath(), challengeRequestFrame(
				server.CapabilityToken(), "identity-broker", PurposeGitHubSignup, test.challenge,
			))
			if response.OK || response.Error == nil || response.Error.Category != "fatal" ||
				response.Error.ReasonCode != "provider_failed" {
				t.Fatalf("invalid challenge solution response=%#v", response)
			}
			encoded, _ := json.Marshal(response)
			if bytes.Contains(encoded, []byte("PRIVATE_PROVIDER_VALUE")) {
				t.Fatalf("invalid provider value leaked in response")
			}
		})
	}
}

func TestBrokerRejectsClosedProtocolViolationsBeforeProvider(t *testing.T) {
	tests := []struct {
		name       string
		frame      func([]byte) []byte
		category   string
		reasonCode string
	}{
		{
			name: "wrong token",
			frame: func(_ []byte) []byte {
				return requestFrame([]byte("wrong-token"), PurposeGitHubSignup)
			},
			category: "invalid_config", reasonCode: "invalid_request",
		},
		{
			name: "wrong identity",
			frame: func(token []byte) []byte {
				return closedRequestFrame(token, "identity-other", OperationMailOTPPoll, PurposeGitHubSignup)
			},
			category: "invalid_config", reasonCode: "invalid_request",
		},
		{
			name: "wrong purpose",
			frame: func(token []byte) []byte {
				return closedRequestFrame(token, "identity-broker", OperationMailOTPPoll, "unknown")
			},
			category: "invalid_config", reasonCode: "invalid_request",
		},
		{
			name: "unsupported operation",
			frame: func(token []byte) []byte {
				return closedRequestFrame(token, "identity-broker", "mail.message.read", PurposeGitHubSignup)
			},
			category: "unsupported_capability", reasonCode: "unsupported",
		},
		{
			name: "unknown field",
			frame: func(token []byte) []byte {
				return []byte(`{"schemaVersion":"v1","operation":"mail.otp.poll","capabilityToken":"` +
					string(token) + `","identityRef":"identity-broker","purpose":"github-signup","extra":true}` + "\n")
			},
			category: "invalid_config", reasonCode: "invalid_request",
		},
		{
			name: "trailing frame",
			frame: func(token []byte) []byte {
				return append(requestFrame(token, PurposeGitHubSignup), []byte("{}\n")...)
			},
			category: "invalid_config", reasonCode: "invalid_request",
		},
		{
			name:     "malformed json",
			frame:    func(_ []byte) []byte { return []byte("{not-json}\n") },
			category: "invalid_config", reasonCode: "invalid_request",
		},
		{
			name: "oversized",
			frame: func(_ []byte) []byte {
				return append(bytes.Repeat([]byte("x"), MaxFrameBytes+1), '\n')
			},
			category: "invalid_config", reasonCode: "invalid_request",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runDirectory := brokerRunDirectory(t)
			var calls atomic.Int32
			server := startTestBroker(t, runDirectory, nil, func(context.Context, Request) ([]byte, error) {
				calls.Add(1)
				return []byte("123456"), nil
			})
			token := server.CapabilityToken()
			response := exchangeBrokerFrame(t, server.SocketPath(), test.frame(token))
			if response.OK || response.Error == nil ||
				response.Error.Category != test.category || response.Error.ReasonCode != test.reasonCode {
				t.Fatalf("protocol rejection=%#v", response)
			}
			if calls.Load() != 0 {
				t.Fatalf("invalid request called provider %d time(s)", calls.Load())
			}
			encoded, _ := json.Marshal(response)
			if bytes.Contains(encoded, token) {
				t.Fatalf("protocol response contains capability token")
			}
			_ = server.Close()
		})
	}
}

func TestBrokerProjectsOnlyTypedProviderFailures(t *testing.T) {
	for _, test := range []struct {
		name       string
		err        error
		category   string
		reasonCode string
	}{
		{
			name: "typed timeout", err: NewFailure("transient_network", "provider_timeout"),
			category: "transient_network", reasonCode: "provider_timeout",
		},
		{
			name: "unexpected provider text", err: errors.New("PRIVATE_PROVIDER_FAILURE_TEXT"),
			category: "fatal", reasonCode: "provider_failed",
		},
		{
			name: "invalid typed pair", err: NewFailure("fatal", "provider_timeout"),
			category: "fatal", reasonCode: "provider_failed",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			runDirectory := brokerRunDirectory(t)
			server := startTestBroker(t, runDirectory, nil, func(context.Context, Request) ([]byte, error) {
				return nil, test.err
			})
			response := exchangeBrokerFrame(
				t, server.SocketPath(), requestFrame(server.CapabilityToken(), PurposeGitHubSignup),
			)
			if response.OK || response.Error == nil ||
				response.Error.Category != test.category || response.Error.ReasonCode != test.reasonCode {
				t.Fatalf("provider failure response=%#v", response)
			}
			if strings.Contains(response.Error.ReasonCode, "PRIVATE") {
				t.Fatalf("provider failure text leaked")
			}
			_ = server.Close()
		})
	}
}

func TestBrokerDeadlineAndCancellationCloseConnectionsAndRemoveSocket(t *testing.T) {
	t.Run("deadline", func(t *testing.T) {
		runDirectory := brokerRunDirectory(t)
		server, err := Start(context.Background(), Options{
			RunDirectory: runDirectory,
			IdentityRef:  "identity-broker",
			Purpose:      PurposeGitHubSignup,
			Deadline:     time.Now().Add(40 * time.Millisecond),
			Random:       bytes.NewReader(bytes.Repeat([]byte{0x2a}, 64)),
			Handler: func(context.Context, Request) ([]byte, error) {
				return []byte("123456"), nil
			},
		})
		if err != nil {
			t.Fatalf("start deadline broker: %v", err)
		}
		if err := server.Wait(); err != nil {
			t.Fatalf("wait deadline broker: %v", err)
		}
		assertBrokerRemoved(t, runDirectory)
	})

	t.Run("active cancellation", func(t *testing.T) {
		runDirectory := brokerRunDirectory(t)
		ctx, cancel := context.WithCancel(context.Background())
		handlerStarted := make(chan struct{})
		server, err := Start(ctx, Options{
			RunDirectory: runDirectory,
			IdentityRef:  "identity-broker",
			Purpose:      PurposeGitHubSignup,
			Deadline:     time.Now().Add(2 * time.Second),
			Random:       bytes.NewReader(bytes.Repeat([]byte{0x2b}, 64)),
			Handler: func(ctx context.Context, _ Request) ([]byte, error) {
				close(handlerStarted)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("start cancellation broker: %v", err)
		}
		connection, err := net.Dial("unix", server.SocketPath())
		if err != nil {
			t.Fatalf("dial cancellation broker: %v", err)
		}
		if _, err := connection.Write(requestFrame(server.CapabilityToken(), PurposeGitHubSignup)); err != nil {
			t.Fatalf("write cancellation request: %v", err)
		}
		<-handlerStarted
		cancel()
		_ = connection.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := io.ReadAll(connection); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read cancelled connection: %v", err)
		}
		_ = connection.Close()
		if err := server.Wait(); err != nil {
			t.Fatalf("wait cancelled broker: %v", err)
		}
		assertBrokerRemoved(t, runDirectory)
	})
}

func TestChallengeBrokerCancellationReachesProviderAndClosesConnection(t *testing.T) {
	runDirectory := brokerRunDirectory(t)
	ctx, cancel := context.WithCancel(context.Background())
	handlerStarted := make(chan struct{})
	handlerStopped := make(chan struct{})
	server, err := Start(ctx, Options{
		RunDirectory: runDirectory,
		IdentityRef:  "identity-broker",
		Purpose:      PurposeGitHubSignup,
		Deadline:     time.Now().Add(2 * time.Second),
		Random:       bytes.NewReader(bytes.Repeat([]byte{0x2d}, 64)),
		ChallengeHandler: func(handlerContext context.Context, _ ChallengeRequest) (ChallengeSolution, error) {
			close(handlerStarted)
			<-handlerContext.Done()
			close(handlerStopped)
			return ChallengeSolution{}, handlerContext.Err()
		},
	})
	if err != nil {
		t.Fatalf("start cancellation challenge broker: %v", err)
	}
	connection, err := net.Dial("unix", server.SocketPath())
	if err != nil {
		t.Fatalf("dial cancellation challenge broker: %v", err)
	}
	frame := challengeRequestFrame(
		server.CapabilityToken(), "identity-broker", PurposeGitHubSignup,
		Challenge{
			SchemaVersion: "v1", Type: ChallengeTurnstile,
			WebsiteURL: "https://github.com/signup", SiteKey: "fixture-key",
		},
	)
	if _, err := connection.Write(frame); err != nil {
		t.Fatalf("write cancellation challenge request: %v", err)
	}
	<-handlerStarted
	cancel()
	_ = connection.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadAll(connection); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read cancelled challenge connection: %v", err)
	}
	_ = connection.Close()
	<-handlerStopped
	if err := server.Wait(); err != nil {
		t.Fatalf("wait cancelled challenge broker: %v", err)
	}
	assertBrokerRemoved(t, runDirectory)
}

func TestBrokerRejectsRunDirectoriesOutsideTheOwnerOnlyAttemptBoundary(t *testing.T) {
	base, err := os.MkdirTemp("/tmp", "keypool-broker-boundary-")
	if err != nil {
		t.Fatalf("create broker boundary root: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	permissive := filepath.Join(base, "permissive")
	if err := os.Mkdir(permissive, 0o755); err != nil {
		t.Fatalf("create permissive broker directory: %v", err)
	}
	realDirectory := filepath.Join(base, "real")
	if err := os.Mkdir(realDirectory, 0o700); err != nil {
		t.Fatalf("create real broker directory: %v", err)
	}
	symlinkDirectory := filepath.Join(base, "link")
	if err := os.Symlink(realDirectory, symlinkDirectory); err != nil {
		t.Fatalf("create broker directory symlink: %v", err)
	}
	for _, directory := range []string{"relative-attempt", permissive, symlinkDirectory} {
		server, err := Start(context.Background(), Options{
			RunDirectory: directory,
			IdentityRef:  "identity-broker",
			Purpose:      PurposeGitHubSignup,
			Deadline:     time.Now().Add(time.Minute),
			Handler: func(context.Context, Request) ([]byte, error) {
				return []byte("123456"), nil
			},
		})
		if err == nil || server != nil {
			t.Fatalf("invalid broker directory %q was accepted", directory)
		}
	}
	if _, err := os.Lstat(filepath.Join(realDirectory, "broker")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected directory created broker state: %v", err)
	}
}

func startTestBroker(
	t *testing.T,
	runDirectory string,
	registrar SecretRegistrar,
	handler Handler,
) *Server {
	t.Helper()
	server, err := Start(context.Background(), Options{
		RunDirectory: runDirectory,
		IdentityRef:  "identity-broker",
		Purpose:      PurposeGitHubSignup,
		Deadline:     time.Now().Add(2 * time.Second),
		Random:       bytes.NewReader(bytes.Repeat([]byte{0x2a}, 64)),
		Redactor:     registrar,
		Handler:      handler,
	})
	if err != nil {
		t.Fatalf("start test broker: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
}

func startTestChallengeBroker(
	t *testing.T,
	runDirectory string,
	registrar SecretRegistrar,
	handler ChallengeHandler,
) *Server {
	t.Helper()
	server, err := Start(context.Background(), Options{
		RunDirectory:     runDirectory,
		IdentityRef:      "identity-broker",
		Purpose:          PurposeGitHubSignup,
		Deadline:         time.Now().Add(2 * time.Second),
		Random:           bytes.NewReader(bytes.Repeat([]byte{0x2c}, 64)),
		Redactor:         registrar,
		ChallengeHandler: handler,
	})
	if err != nil {
		t.Fatalf("start test challenge broker: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
}

func brokerRunDirectory(t *testing.T) string {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "keypool-broker-")
	if err != nil {
		t.Fatalf("create short broker run directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	if err := os.Chmod(directory, 0o700); err != nil {
		t.Fatalf("restrict broker run directory: %v", err)
	}
	return directory
}

func assertBrokerFilesystem(t *testing.T, runDirectory, socketPath string) {
	t.Helper()
	wantSocket := filepath.Join(runDirectory, filepath.FromSlash(SocketRelativePath))
	if socketPath != wantSocket {
		t.Fatalf("socket path=%q want %q", socketPath, wantSocket)
	}
	brokerInfo, err := os.Stat(filepath.Dir(socketPath))
	if err != nil || !brokerInfo.IsDir() || brokerInfo.Mode().Perm() != 0o700 {
		t.Fatalf("broker directory info=%v error=%v", brokerInfo, err)
	}
	socketInfo, err := os.Lstat(socketPath)
	if err != nil || socketInfo.Mode()&os.ModeSocket == 0 || socketInfo.Mode().Perm()&0o077 != 0 {
		t.Fatalf("broker socket info=%v error=%v", socketInfo, err)
	}
}

func assertBrokerRemoved(t *testing.T, runDirectory string) {
	t.Helper()
	_, err := os.Lstat(filepath.Join(runDirectory, "broker"))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("broker directory remains after cleanup: %v", err)
	}
}

func requestFrame(token []byte, purpose string) []byte {
	return closedRequestFrame(token, "identity-broker", OperationMailOTPPoll, purpose)
}

func closedRequestFrame(token []byte, identityRef, operation, purpose string) []byte {
	value := map[string]string{
		"schemaVersion":   "v1",
		"operation":       operation,
		"capabilityToken": string(token),
		"identityRef":     identityRef,
		"purpose":         purpose,
	}
	encoded, _ := json.Marshal(value)
	return append(encoded, '\n')
}

func challengeRequestFrame(
	token []byte,
	identityRef string,
	purpose string,
	challenge Challenge,
) []byte {
	return rawChallengeRequestFrame(token, identityRef, purpose, challengeWireValue(challenge))
}

func rawChallengeRequestFrame(
	token []byte,
	identityRef string,
	purpose string,
	challenge map[string]any,
) []byte {
	return rawFrame(map[string]any{
		"schemaVersion": "v1", "operation": OperationChallengeSolve,
		"capabilityToken": string(token), "identityRef": identityRef,
		"purpose": purpose, "challenge": challenge,
	})
}

func challengeWireValue(challenge Challenge) map[string]any {
	value := map[string]any{
		"schemaVersion": challenge.SchemaVersion,
		"type":          challenge.Type, "websiteURL": challenge.WebsiteURL,
	}
	if challenge.SiteKey != "" {
		value["siteKey"] = challenge.SiteKey
	}
	if challenge.Metadata != nil {
		value["metadata"] = challenge.Metadata
	}
	if challenge.Bounds != nil {
		value["bounds"] = challenge.Bounds
	}
	return value
}

func rawFrame(value any) []byte {
	encoded, _ := json.Marshal(value)
	return append(encoded, '\n')
}

func exchangeBrokerFrame(t *testing.T, socketPath string, frame []byte) Response {
	t.Helper()
	connection, err := net.DialTimeout("unix", socketPath, time.Second)
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	defer connection.Close()
	if _, err := connection.Write(frame); err != nil {
		t.Fatalf("write broker frame: %v", err)
	}
	reader := bufio.NewReader(io.LimitReader(connection, MaxFrameBytes+2))
	responseFrame, err := reader.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read broker response: %v", err)
	}
	if len(responseFrame)-1 > MaxFrameBytes || reader.Buffered() != 0 {
		t.Fatalf("broker returned an invalid frame")
	}
	var response Response
	if err := json.Unmarshal(responseFrame[:len(responseFrame)-1], &response); err != nil {
		t.Fatalf("decode broker response: %v", err)
	}
	return response
}

type recordingRegistrar struct {
	mutex  sync.Mutex
	values [][]byte
}

func (registrar *recordingRegistrar) AddSecret(value []byte) {
	registrar.mutex.Lock()
	defer registrar.mutex.Unlock()
	registrar.values = append(registrar.values, append([]byte(nil), value...))
}

func (registrar *recordingRegistrar) contains(value []byte) bool {
	registrar.mutex.Lock()
	defer registrar.mutex.Unlock()
	for _, candidate := range registrar.values {
		if bytes.Equal(candidate, value) {
			return true
		}
	}
	return false
}

func allZero(value []byte) bool {
	for _, item := range value {
		if item != 0 {
			return false
		}
	}
	return true
}
