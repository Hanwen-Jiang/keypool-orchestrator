package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

func TestCompatibilityOTPProviderRunsLiveAPIThroughRealStdioWorker(t *testing.T) {
	var requests atomic.Int32
	now := time.Now().UTC()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		call := requests.Add(1)
		if request.Method != http.MethodPost ||
			request.Header.Get("X-Fixture-Auth") != "Token FIXTURE_STDIO_MAIL_AUTH" {
			t.Errorf("compatibility mail request method=%s headers=%v", request.Method, request.Header)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		messages := []map[string]any{{
			"id": "message-before", "from": "GitHub <noreply@github.com>",
			"subject": "GitHub verification", "text": "Your verification code is: O1L2D3",
			"html": "", "received_at": now.Add(-time.Minute).Format(time.RFC3339Nano),
		}}
		if call > 1 {
			messages = append(messages, map[string]any{
				"id": "message-live", "from": "GitHub <noreply@github.com>",
				"subject": "GitHub verification", "text": "Your verification code is: F1X2T3",
				"html": "", "received_at": now.Add(time.Second).Format(time.RFC3339Nano),
			})
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"data": map[string]any{"messages": messages, "next_cursor": ""},
		})
	}))
	defer server.Close()

	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve compatibility repository root: %v", err)
	}
	repositoryRoot, err = filepath.EvalSymlinks(repositoryRoot)
	if err != nil {
		t.Fatalf("canonicalize compatibility repository root: %v", err)
	}
	t.Setenv("KEYPOOL_TEST_STDIO_MAIL_ADDRESS", "fixture.user@recipient.invalid")
	t.Setenv("KEYPOOL_TEST_STDIO_MAIL_AUTH", "FIXTURE_STDIO_MAIL_AUTH")
	process := workers.ProcessSpec{
		Command:   filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-compatibility.sh"),
		Directory: repositoryRoot,
		Env: []string{
			"KEYPOOL_APP_ROOT=" + repositoryRoot,
			"KEYPOOL_ENABLE_LIVE_WORKERS=1",
		},
	}
	supervisor := workers.NewSupervisor(workers.SupervisorOptions{
		Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
	})
	var lastResult contracts.JobResult
	var lastInput workers.DispatchInput
	provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
		Process: process, Claims: &compatibilityClaimReader{}, Now: time.Now,
		Dispatch: func(ctx context.Context, input workers.DispatchInput) (contracts.JobResult, error) {
			lastInput = input
			result, dispatchErr := supervisor.Dispatch(ctx, input, nil)
			lastResult = result
			return result, dispatchErr
		},
	})
	if err != nil {
		t.Fatalf("create real compatibility provider: %v", err)
	}
	runDirectory := otpRunDirectory(t)
	profile := compatibilityLoopbackAPIProfileJSON(t, server.URL)
	prepare := compatibilityPrepareInput(time.Now().UTC(), runDirectory, profile)
	prepare.AddressSecretReference = secrets.Reference{
		Scheme: secrets.SchemeEnv, Locator: "KEYPOOL_TEST_STDIO_MAIL_ADDRESS",
	}

	prepared, err := provider.Prepare(context.Background(), prepare)
	if err != nil {
		var providerError *OTPProviderError
		_ = errors.As(err, &providerError)
		provenanceErr := validateCompatibilityResultProvenance(lastResult, lastInput.Request)
		var snapshotErr error
		if site, ok := lastInput.Request.Config["site"].(map[string]any); ok {
			if requestedAfter, parseErr := compatibilityTime(site["requestedAfter"]); parseErr == nil {
				_, _, _, snapshotErr = validateCompatibilitySnapshotResult(
					lastResult, prepare,
					compatibilitySnapshotResourceID(
						prepare.JobID, prepare.AttemptID, prepare.MailboxLease.ResourceID, prepare.Purpose,
					),
					requestedAfter,
				)
			} else {
				snapshotErr = parseErr
			}
		}
		t.Fatalf(
			"prepare real compatibility provider: %v provider=%#v requests=%d status=%q worker_error=%#v outputs=%d updates=%d provenance=%v snapshot=%v",
			err, providerError, requests.Load(), lastResult.Status, lastResult.Error,
			len(lastResult.Outputs), len(lastResult.ResourceUpdates), provenanceErr, snapshotErr,
		)
	}
	claim, err := provider.PollAndClaim(context.Background(), OTPPollInput{
		IdentityRef: prepare.IdentityRef, Purpose: prepare.Purpose,
		Deadline: prepare.Deadline, Snapshot: prepared.Snapshot,
	})
	if err != nil {
		var providerError *OTPProviderError
		if errors.As(err, &providerError) {
			t.Fatalf(
				"poll real compatibility provider category=%s reason=%s requests=%d worker_error=%#v",
				providerError.Category, providerError.ReasonCode, requests.Load(), lastResult.Error,
			)
		}
		t.Fatalf("poll real compatibility provider: %v requests=%d", err, requests.Load())
	}
	resolved, err := secrets.NewResolver(secrets.ResolverOptions{}).Resolve(
		context.Background(), claim.SecretReference,
	)
	if err != nil {
		t.Fatalf("resolve real compatibility OTP: %v", err)
	}
	defer secrets.Wipe(resolved)
	if string(resolved) != "F1X2T3\n" || requests.Load() != 2 ||
		len(prepared.ResourceUpdates) != 1 || len(claim.ResourceUpdates) != 1 {
		t.Fatalf(
			"real compatibility result requests=%d prepared=%#v claim=%#v",
			requests.Load(), prepared, claim,
		)
	}
	info, err := os.Stat(claim.SecretReference.Locator)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("real compatibility OTP artifact info=%v error=%v", info, err)
	}
}

func TestCompatibilityRealStdioRejectsWrongOldAndReusedMessagesWithoutFallback(t *testing.T) {
	var requests atomic.Int32
	now := time.Now().UTC()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		call := requests.Add(1)
		if request.Method != http.MethodPost ||
			request.Header.Get("X-Fixture-Auth") != "Token FIXTURE_STDIO_MAIL_AUTH" {
			t.Errorf("compatibility rejection request method=%s headers=%v", request.Method, request.Header)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		messages := []map[string]any{{
			"id": "message-before", "from": "GitHub <noreply@github.com>",
			"subject": "GitHub verification", "text": "Your verification code is: O1L2D3",
			"html": "", "received_at": now.Add(-time.Minute).Format(time.RFC3339Nano),
		}}
		if call > 1 {
			messages = append(messages,
				map[string]any{
					"id": "message-wrong-site", "from": "Fixture <noreply@attacker.invalid>",
					"subject": "GitHub verification", "text": "Your verification code is: W1R2N3",
					"html": "", "received_at": now.Add(time.Second).Format(time.RFC3339Nano),
				},
				map[string]any{
					"id": "message-too-old", "from": "GitHub <noreply@github.com>",
					"subject": "GitHub verification", "text": "Your verification code is: O4L5D6",
					"html": "", "received_at": now.Add(-10 * time.Minute).Format(time.RFC3339Nano),
				},
				map[string]any{
					"id": "message-reused", "from": "GitHub <noreply@github.com>",
					"subject": "GitHub verification", "text": "Your verification code is: R4E5U6",
					"html": "", "received_at": now.Add(time.Second).Format(time.RFC3339Nano),
				},
			)
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"data": map[string]any{"messages": messages, "next_cursor": ""},
		})
	}))
	defer server.Close()

	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve rejection repository root: %v", err)
	}
	repositoryRoot, err = filepath.EvalSymlinks(repositoryRoot)
	if err != nil {
		t.Fatalf("canonicalize rejection repository root: %v", err)
	}
	t.Setenv("KEYPOOL_TEST_STDIO_MAIL_ADDRESS", "fixture.user@recipient.invalid")
	t.Setenv("KEYPOOL_TEST_STDIO_MAIL_AUTH", "FIXTURE_STDIO_MAIL_AUTH")
	process := workers.ProcessSpec{
		Command:   filepath.Join(repositoryRoot, "scripts", "worker-entrypoint-compatibility.sh"),
		Directory: repositoryRoot, Env: []string{
			"KEYPOOL_APP_ROOT=" + repositoryRoot,
			"KEYPOOL_ENABLE_LIVE_WORKERS=1",
		},
	}
	supervisor := workers.NewSupervisor(workers.SupervisorOptions{
		Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
	})
	var lastResult contracts.JobResult
	provider, err := newCompatibilityOTPProvider(compatibilityOTPProviderOptions{
		Process: process,
		Claims:  &compatibilityClaimReader{messageIDs: []string{"message-reused"}},
		Now:     time.Now,
		Dispatch: func(ctx context.Context, input workers.DispatchInput) (contracts.JobResult, error) {
			result, dispatchErr := supervisor.Dispatch(ctx, input, nil)
			lastResult = result
			return result, dispatchErr
		},
	})
	if err != nil {
		t.Fatalf("create rejection compatibility provider: %v", err)
	}
	runDirectory := otpRunDirectory(t)
	profile := compatibilityLoopbackAPIProfileJSON(t, server.URL)
	startedAt := time.Now().UTC()
	prepare := compatibilityPrepareInput(startedAt, runDirectory, profile)
	prepare.Deadline = startedAt.Add(2 * time.Second)
	prepare.MailboxLease.ExpiresAt = startedAt.Add(3 * time.Second)
	prepare.AddressSecretReference = secrets.Reference{
		Scheme: secrets.SchemeEnv, Locator: "KEYPOOL_TEST_STDIO_MAIL_ADDRESS",
	}
	prepared, err := provider.Prepare(context.Background(), prepare)
	if err != nil {
		t.Fatalf("prepare rejection compatibility provider: %v worker_error=%#v", err, lastResult.Error)
	}
	_, err = provider.PollAndClaim(context.Background(), OTPPollInput{
		IdentityRef: prepare.IdentityRef, Purpose: prepare.Purpose,
		Deadline: prepare.Deadline, Snapshot: prepared.Snapshot,
	})
	var providerError *OTPProviderError
	manualTimeout := errors.As(err, &providerError) && providerError.Category == "manual_required" &&
		providerError.ReasonCode == "manual_action_required" &&
		providerError.Checkpoint == "mail.otp.resend" && lastResult.Status == "failed"
	deadlineCancellation := (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) &&
		lastResult.Status == "cancelled"
	if !manualTimeout && !deadlineCancellation {
		t.Fatalf(
			"rejected-message compatibility error=%#v raw=%v requests=%d worker=%#v",
			providerError, err, requests.Load(), lastResult.Error,
		)
	}
	if requests.Load() < 2 {
		t.Fatalf("rejected-message requests=%d result=%#v", requests.Load(), lastResult)
	}
	artifact := filepath.Join(
		runDirectory, "artifacts", "mail-otp-github-signup.secret",
	)
	if _, statErr := os.Lstat(artifact); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("rejected messages created OTP artifact: %v", statErr)
	}
}

func compatibilityLoopbackAPIProfileJSON(t *testing.T, endpoint string) string {
	t.Helper()
	message := map[string]any{
		"source": "mail-api", "auth_ref": "env://KEYPOOL_TEST_STDIO_MAIL_AUTH",
		"api": map[string]any{
			"method": "POST", "url": endpoint, "allow_insecure_http": true,
			"headers":      map[string]any{"X-Fixture-Auth": "Token {auth}"},
			"request_body": map[string]any{"address": "{address}"},
			"items_path":   "data.messages", "next_cursor_path": "data.next_cursor",
			"cursor_request_field": "cursor", "timeout_ms": 2000,
			"poll_interval_ms": 25, "max_pages": 2, "max_response_bytes": 65536,
			"max_messages": 20, "success_status_codes": []any{200},
			"fields": map[string]any{
				"message_id": "id", "sender": "from", "subject": "subject",
				"body_text": "text", "body_html": "html", "received_at": "received_at",
			},
		},
	}
	return compatibilityProfileWithMessage(t, "mail-message-api", message)
}
