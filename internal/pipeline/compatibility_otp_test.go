package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestCompatibilityOTPProviderSnapshotsThenPollsWithExactBindings(t *testing.T) {
	now := time.Now().UTC()
	runDirectory := otpRunDirectory(t)
	claims := &compatibilityClaimReader{messageIDs: []string{"message-already-claimed"}}
	var calls []workers.DispatchInput
	provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
		Process: workers.ProcessSpec{Command: "/fixture/compatibility"},
		Claims:  claims,
		Now:     func() time.Time { return now },
		Dispatch: func(_ context.Context, input workers.DispatchInput) (contracts.JobResult, error) {
			calls = append(calls, input)
			config := input.Request.Config
			phase, _ := config["phase"].(string)
			snapshotID, _ := config["snapshotResourceId"].(string)
			switch phase {
			case "snapshot":
				return compatibilitySnapshotResult(input.Request, snapshotID, now), nil
			case "poll":
				artifactRef := "artifacts/mail-otp-github-signup.secret"
				artifactPath := filepath.Join(input.Request.RunDirectory, filepath.FromSlash(artifactRef))
				if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
					t.Fatalf("create compatibility OTP artifact directory: %v", err)
				}
				if err := os.WriteFile(artifactPath, []byte("86427531\n"), 0o600); err != nil {
					t.Fatalf("write compatibility OTP artifact: %v", err)
				}
				return compatibilityClaimResult(input.Request, snapshotID, artifactRef, now), nil
			default:
				return contracts.JobResult{}, errors.New("unexpected compatibility OTP phase")
			}
		},
	})
	if err != nil {
		t.Fatalf("create compatibility OTP provider: %v", err)
	}
	prepareInput := compatibilityPrepareInput(now, runDirectory, compatibilityAPIProfileJSON(t))

	prepared, err := provider.Prepare(context.Background(), prepareInput)
	if err != nil {
		t.Fatalf("prepare compatibility OTP provider: %v", err)
	}
	claim, err := provider.PollAndClaim(context.Background(), OTPPollInput{
		IdentityRef: prepareInput.IdentityRef,
		Purpose:     prepareInput.Purpose,
		Deadline:    prepareInput.Deadline,
		Snapshot:    prepared.Snapshot,
	})
	if err != nil {
		t.Fatalf("poll compatibility OTP provider: %v", err)
	}

	if len(calls) != 2 || calls[0].Mode != "live" || calls[1].Mode != "live" ||
		calls[0].Process.Command != "/fixture/compatibility" {
		t.Fatalf("compatibility dispatch calls=%#v", calls)
	}
	for index, call := range calls {
		request := call.Request
		if request.JobID != prepareInput.JobID || request.AttemptID != prepareInput.AttemptID ||
			request.ProfileRevisionID != prepareInput.ProfileRevisionID ||
			request.TaskType != "mail.otp.poll" || request.RunDirectory != runDirectory ||
			len(request.Leases) != 1 || !reflect.DeepEqual(request.Leases[0], prepareInput.MailboxLease) ||
			len(request.TransientSecrets) != 0 {
			t.Fatalf("compatibility request %d=%#v", index, request)
		}
		if !reflect.DeepEqual(call.SecretReferences, map[string]secrets.Reference{
			compatibilityMailAddressInput: prepareInput.AddressSecretReference,
			compatibilityMailAuthInput: {
				Scheme: secrets.SchemeEnv, Locator: "FIXTURE_MAIL_AUTH_REF",
			},
		}) {
			t.Fatalf("compatibility secret references %d=%#v", index, call.SecretReferences)
		}
		encoded, _ := json.Marshal(request.Config)
		if string(encoded) == "" || containsAny(string(encoded), "FIXTURE_MAIL_AUTH_VALUE", "recipient@") {
			t.Fatalf("compatibility config contains resolved secret: %s", encoded)
		}
	}
	api, ok := calls[0].Request.Config["api"].(map[string]any)
	if !ok || api["allowInsecureHTTP"] != false || api["pollIntervalMs"] != 250 ||
		api["maxResponseBytes"] != 65536 {
		t.Fatalf("translated compatibility API config=%#v", calls[0].Request.Config["api"])
	}
	pollConfig := calls[1].Request.Config
	if !reflect.DeepEqual(pollConfig["claimedMessageIds"], []string{"message-already-claimed"}) {
		t.Fatalf("compatibility claimed IDs=%#v", pollConfig["claimedMessageIds"])
	}
	if claims.mailboxID != "mailbox-live" || claims.limit != compatibilityClaimLimit {
		t.Fatalf("compatibility claim query=%#v", claims)
	}
	if len(prepared.ResourceUpdates) != 1 ||
		prepared.ResourceUpdates[0].ResourceType != "mail-snapshot" ||
		len(claim.ResourceUpdates) != 1 ||
		claim.ResourceUpdates[0].ResourceType != "mail-message" ||
		claim.ResourceUpdates[0].Data["materialArtifactRef"] !=
			"artifacts/mail-otp-github-signup.secret" ||
		claim.SecretReference.Scheme != secrets.SchemeFile {
		t.Fatalf("compatibility results prepared=%#v claim=%#v", prepared, claim)
	}
}

func TestCompatibilityOTPProviderRejectsProfileMismatchBeforeDispatch(t *testing.T) {
	now := time.Now().UTC()
	dispatchCalls := 0
	provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
		Process: workers.ProcessSpec{Command: "/fixture/compatibility"},
		Claims:  &compatibilityClaimReader{},
		Now:     func() time.Time { return now },
		Dispatch: func(context.Context, workers.DispatchInput) (contracts.JobResult, error) {
			dispatchCalls++
			return contracts.JobResult{}, nil
		},
	})
	if err != nil {
		t.Fatalf("create compatibility OTP provider: %v", err)
	}
	for _, profileJSON := range []string{
		`{"config":{"connectors":{"mail-message":"mail-message-imap"},"mail":{"message":{"source":"mail-api","api":{}}}}}`,
		`{"config":{"connectors":{"mail-message":"mail-message-api"},"mail":{"message":{"source":"mail-api","auth_ref":"literal-secret","api":{}}}}}`,
		`{"config":{"connectors":{"mail-message":"mail-message-api"},"mail":{"message":{"source":"mail-api","api":{},"unknown":true}}}}`,
	} {
		_, err := provider.Prepare(
			context.Background(),
			compatibilityPrepareInput(now, otpRunDirectory(t), profileJSON),
		)
		if err == nil {
			t.Fatalf("compatibility provider accepted profile %s", profileJSON)
		}
	}
	if dispatchCalls != 0 {
		t.Fatalf("invalid compatibility profiles dispatched %d time(s)", dispatchCalls)
	}
}

func TestCompatibilityMailConfigTranslatesIMAPAndPOP3WithoutGuessing(t *testing.T) {
	for _, test := range []struct {
		name      string
		connector string
		message   map[string]any
		field     string
		want      map[string]any
	}{
		{
			name: "imap", connector: "mail-message-imap", field: "imap",
			message: map[string]any{
				"source": "imap", "auth_ref": "env://FIXTURE_IMAP_AUTH_REF",
				"imap": map[string]any{
					"host": "imap.fixture.invalid", "port": 993, "tls_mode": "implicit",
					"folder": "INBOX", "timeout_ms": 12000,
					"max_messages": 100, "max_message_bytes": 1048576,
				},
			},
			want: map[string]any{
				"host": "imap.fixture.invalid", "port": 993, "tlsMode": "implicit",
				"folder": "INBOX", "timeoutMs": 12000,
				"maxMessages": 100, "maxMessageBytes": 1048576,
			},
		},
		{
			name: "pop3", connector: "mail-message-pop3", field: "pop3",
			message: map[string]any{
				"source": "pop3", "auth_ref": "env://FIXTURE_POP3_AUTH_REF",
				"pop3": map[string]any{
					"host": "pop.fixture.invalid", "port": 995, "tls_mode": "implicit",
					"timeout_ms": 12000, "max_messages": 100,
					"max_message_bytes": 1048576,
				},
			},
			want: map[string]any{
				"host": "pop.fixture.invalid", "port": 995, "tlsMode": "implicit",
				"timeoutMs": 12000, "maxMessages": 100, "maxMessageBytes": 1048576,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			profile := compatibilityProfileWithMessage(t, test.connector, test.message)
			decoded, err := decodeCompatibilityMailConfig(profile)
			if err != nil {
				t.Fatalf("decode %s compatibility config: %v", test.name, err)
			}
			if decoded.source != test.name || decoded.transportField != test.field ||
				decoded.authReference == nil || !reflect.DeepEqual(decoded.transport, test.want) {
				t.Fatalf("decoded %s compatibility config=%#v", test.name, decoded)
			}
		})
	}
}

func TestCompatibilityPrepareFailureKeepsTypedStaleCheckpoint(t *testing.T) {
	now := time.Now().UTC()
	provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
		Process: workers.ProcessSpec{Command: "/fixture/compatibility"},
		Claims:  &compatibilityClaimReader{}, Now: func() time.Time { return now },
		Dispatch: func(_ context.Context, input workers.DispatchInput) (contracts.JobResult, error) {
			return contracts.JobResult{
				SchemaVersion: "v1", JobID: input.Request.JobID, AttemptID: input.Request.AttemptID,
				Status: "failed", Outputs: []map[string]any{}, ResourceUpdates: []contracts.ResourceUpdate{},
				Diagnostics: contracts.Diagnostics{Summary: "mail mapping changed", ArtifactRefs: []string{}},
				Retry: contracts.RetryAdvice{
					Category: "stale_remote_config", ResumeCheckpoint: "worker.mail.mapping",
				},
				Error: &contracts.JobError{
					Category: "stale_remote_config", Message: "mail mapping changed",
					Retryable: false, Details: map[string]any{"field": "mail.mapping"},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("create stale compatibility provider: %v", err)
	}
	prepare := compatibilityPrepareInput(now, otpRunDirectory(t), compatibilityAPIProfileJSON(t))
	dispatchCalls := 0
	err = runWithGitHubOTPBroker(context.Background(), GitHubOTPBrokerInput{
		Mode: "live", ProviderTask: "mail.otp.poll", Purpose: prepare.Purpose,
		JobID: prepare.JobID, AttemptID: prepare.AttemptID,
		ProfileRevisionID:  prepare.ProfileRevisionID,
		ResolvedConfigJSON: prepare.ResolvedConfigJSON,
		RunDirectory:       prepare.RunDirectory, IdentityRef: prepare.IdentityRef,
		MailboxLease:           prepare.MailboxLease,
		AddressSecretReference: prepare.AddressSecretReference,
		Deadline:               prepare.Deadline, Provider: provider,
		Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
	}, func(context.Context, map[string][]byte) error {
		dispatchCalls++
		return nil
	})
	var typed *workflow.TypedError
	if !errors.As(err, &typed) || typed.Category != workflow.ErrorStaleRemoteConfig ||
		typed.Checkpoint != "worker.mail.mapping" || typed.ReasonCode != "stale_config" {
		t.Fatalf("compatibility stale preparation error=%#v raw=%v", typed, err)
	}
	if dispatchCalls != 0 {
		t.Fatalf("stale compatibility preparation reached GitHub dispatch %d time(s)", dispatchCalls)
	}
}

func TestCompatibilityDispatchFailureMappingIsClosedAndDoesNotFallback(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name        string
		dispatchErr error
		category    string
		reasonCode  string
		contextErr  error
	}{
		{name: "unavailable", dispatchErr: workers.ErrWorkerUnavailable, category: "transient_network", reasonCode: "provider_unavailable"},
		{name: "interrupted", dispatchErr: workers.ErrWorkerInterrupted, category: "transient_network", reasonCode: "provider_unavailable"},
		{name: "unsupported", dispatchErr: workers.ErrUnsupportedCapability, category: "unsupported_capability", reasonCode: "unsupported"},
		{name: "unexpected", dispatchErr: fmt.Errorf("PRIVATE_PROVIDER_PROCESS_TEXT"), category: "fatal", reasonCode: "provider_failed"},
		{name: "cancelled", dispatchErr: context.Canceled, contextErr: context.Canceled},
		{name: "deadline", dispatchErr: context.DeadlineExceeded, contextErr: context.DeadlineExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dispatchCalls := 0
			provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
				Process: workers.ProcessSpec{Command: "/fixture/compatibility"},
				Claims:  &compatibilityClaimReader{}, Now: func() time.Time { return now },
				Dispatch: func(context.Context, workers.DispatchInput) (contracts.JobResult, error) {
					dispatchCalls++
					return contracts.JobResult{}, test.dispatchErr
				},
			})
			if err != nil {
				t.Fatalf("create %s failure provider: %v", test.name, err)
			}
			_, err = provider.Prepare(
				context.Background(),
				compatibilityPrepareInput(now, otpRunDirectory(t), compatibilityAPIProfileJSON(t)),
			)
			if test.contextErr != nil {
				if !errors.Is(err, test.contextErr) {
					t.Fatalf("%s compatibility context error=%v", test.name, err)
				}
			} else {
				var providerError *OTPProviderError
				if !errors.As(err, &providerError) || providerError.Category != test.category ||
					providerError.ReasonCode != test.reasonCode ||
					strings.Contains(err.Error(), "PRIVATE_PROVIDER_PROCESS_TEXT") {
					t.Fatalf("%s compatibility provider error=%#v raw=%v", test.name, providerError, err)
				}
			}
			if dispatchCalls != 1 {
				t.Fatalf("%s compatibility dispatch calls=%d", test.name, dispatchCalls)
			}
		})
	}
}

func TestCompatibilitySnapshotValidationPreservesWorkerTimestampLexeme(t *testing.T) {
	now := time.Date(2030, time.January, 2, 3, 4, 5, 123400000, time.UTC)
	input := compatibilityPrepareInput(now, otpRunDirectory(t), compatibilityAPIProfileJSON(t))
	snapshotID := compatibilitySnapshotResourceID(
		input.JobID, input.AttemptID, input.MailboxLease.ResourceID, input.Purpose,
	)
	result := compatibilitySnapshotResult(contracts.JobRequest{
		JobID: input.JobID, AttemptID: input.AttemptID,
	}, snapshotID, now)
	const capturedAt = "2030-01-02T03:04:05.123450Z"
	result.Outputs[0]["capturedAt"] = capturedAt
	result.ResourceUpdates[0].Data["capturedAt"] = capturedAt

	_, parsed, update, err := validateCompatibilitySnapshotResult(
		result, input, snapshotID, now,
	)
	if err != nil {
		t.Fatalf("validate equivalent worker timestamp lexeme: %v", err)
	}
	if parsed.Nanosecond() != 123450000 || update.Data["capturedAt"] != capturedAt {
		t.Fatalf("validated worker timestamp parsed=%s update=%#v", parsed, update.Data)
	}
}

func compatibilityPrepareInput(now time.Time, runDirectory, profileJSON string) OTPPrepareInput {
	return OTPPrepareInput{
		Mode:                   "live",
		ProviderTask:           "mail.otp.poll",
		Purpose:                attemptbroker.PurposeGitHubSignup,
		JobID:                  "job-compatibility-otp",
		AttemptID:              "attempt-compatibility-otp",
		ProfileRevisionID:      "profile-compatibility-otp",
		RunDirectory:           runDirectory,
		ResolvedConfigJSON:     profileJSON,
		IdentityRef:            "identity-live",
		MailboxLease:           contracts.ResourceLease{LeaseID: "lease-mailbox-live", ResourceType: "mailbox", ResourceID: "mailbox-live", ExpiresAt: now.Add(2 * time.Minute)},
		AddressSecretReference: secrets.Reference{Scheme: secrets.SchemeEnv, Locator: "FIXTURE_MAIL_ADDRESS_REF"},
		Deadline:               now.Add(time.Minute),
	}
}

func compatibilityAPIProfileJSON(t *testing.T) string {
	t.Helper()
	value := map[string]any{
		"config": map[string]any{
			"connectors": map[string]any{"mail-message": "mail-message-api"},
			"mail": map[string]any{"message": map[string]any{
				"source": "mail-api", "auth_ref": "env://FIXTURE_MAIL_AUTH_REF",
				"api": map[string]any{
					"method": "POST", "url": "https://mail-api.invalid/messages",
					"allow_insecure_http":  false,
					"headers":              map[string]any{"X-Fixture-Auth": "Token {auth}"},
					"request_body":         map[string]any{"address": "{address}"},
					"items_path":           "data.messages",
					"next_cursor_path":     "data.next_cursor",
					"cursor_request_field": "cursor",
					"timeout_ms":           12000, "poll_interval_ms": 250,
					"max_pages": 3, "max_response_bytes": 65536, "max_messages": 50,
					"success_status_codes": []any{200},
					"fields": map[string]any{
						"message_id": "id", "sender": "from", "subject": "subject",
						"body_text": "text", "body_html": "html", "received_at": "received_at",
					},
				},
			}},
		},
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode compatibility API profile: %v", err)
	}
	return string(encoded)
}

func compatibilityProfileWithMessage(
	t *testing.T,
	connector string,
	message map[string]any,
) string {
	t.Helper()
	encoded, err := json.Marshal(map[string]any{
		"config": map[string]any{
			"connectors": map[string]any{"mail-message": connector},
			"mail":       map[string]any{"message": message},
		},
	})
	if err != nil {
		t.Fatalf("encode compatibility mail profile: %v", err)
	}
	return string(encoded)
}

func compatibilitySnapshotResult(
	request contracts.JobRequest,
	snapshotID string,
	now time.Time,
) contracts.JobResult {
	capturedAt := now.Format(time.RFC3339Nano)
	data := map[string]any{
		"mailboxResourceId": "mailbox-live", "identityRef": "identity-live",
		"purpose":    attemptbroker.PurposeGitHubSignup,
		"messageIds": []any{"message-before"}, "capturedAt": capturedAt,
	}
	return contracts.JobResult{
		SchemaVersion: "v1", JobID: request.JobID, AttemptID: request.AttemptID,
		Status: "succeeded",
		Outputs: []map[string]any{{
			"kind": "mail-snapshot", "resourceId": snapshotID,
			"mailboxResourceId": "mailbox-live", "identityRef": "identity-live",
			"purpose":    attemptbroker.PurposeGitHubSignup,
			"messageIds": []any{"message-before"}, "capturedAt": capturedAt,
		}},
		ResourceUpdates: []contracts.ResourceUpdate{{
			ResourceType: "mail-snapshot", ResourceID: snapshotID,
			Action: "create", State: "captured", Data: data,
		}},
		Diagnostics: contracts.Diagnostics{Summary: "mail snapshot captured", ArtifactRefs: []string{}},
	}
}

func compatibilityClaimResult(
	request contracts.JobRequest,
	snapshotID string,
	artifactRef string,
	now time.Time,
) contracts.JobResult {
	messageID := "message-new"
	return contracts.JobResult{
		SchemaVersion: "v1", JobID: request.JobID, AttemptID: request.AttemptID,
		Status: "succeeded",
		Outputs: []map[string]any{{
			"kind": "mail-otp", "mailboxResourceId": "mailbox-live",
			"messageId":         messageID,
			"valueRef":          (&secrets.Reference{Scheme: secrets.SchemeFile, Locator: filepath.Join(request.RunDirectory, filepath.FromSlash(artifactRef))}).String(),
			"secretArtifactRef": artifactRef,
		}},
		ResourceUpdates: []contracts.ResourceUpdate{{
			ResourceType: "mail-message",
			ResourceID:   compatibilityMailMessageResourceID("mailbox-live", messageID),
			Action:       "create", State: "claimed",
			Data: map[string]any{
				"mailboxResourceId": "mailbox-live", "messageId": messageID,
				"siteId": "github", "identityRef": "identity-live",
				"purpose":            attemptbroker.PurposeGitHubSignup,
				"snapshotResourceId": snapshotID, "claimedAt": now.Format(time.RFC3339Nano),
			},
		}},
		Diagnostics: contracts.Diagnostics{Summary: "mail OTP retrieved", ArtifactRefs: []string{artifactRef}},
	}
}

type compatibilityClaimReader struct {
	messageIDs []string
	mailboxID  string
	limit      int
}

func (reader *compatibilityClaimReader) MailMessageIDs(
	_ context.Context,
	mailboxID string,
	limit int,
) ([]string, error) {
	reader.mailboxID = mailboxID
	reader.limit = limit
	return append([]string(nil), reader.messageIDs...), nil
}

func containsAny(value string, candidates ...string) bool {
	for _, candidate := range candidates {
		if candidate != "" && len(value) >= len(candidate) {
			for index := 0; index+len(candidate) <= len(value); index++ {
				if value[index:index+len(candidate)] == candidate {
					return true
				}
			}
		}
	}
	return false
}
