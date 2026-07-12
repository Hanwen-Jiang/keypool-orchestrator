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

func TestBrokerCreatesOwnerOnlySocketHandlesPurposesOnceAndWipesSecrets(t *testing.T) {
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

	for _, purpose := range []string{PurposeGitHubSignup, PurposeGitHubDeviceVerification} {
		response := exchangeBrokerFrame(t, server.SocketPath(), requestFrame(token, purpose))
		if !response.OK || response.Code != "86427531" {
			t.Fatalf("broker response=%#v", response)
		}
	}
	duplicate := exchangeBrokerFrame(
		t, server.SocketPath(), requestFrame(token, PurposeGitHubSignup),
	)
	if duplicate.OK || duplicate.Error == nil || duplicate.Error.ReasonCode != "invalid_request" {
		t.Fatalf("duplicate broker response=%#v", duplicate)
	}
	if calls.Load() != 2 {
		t.Fatalf("provider calls=%d want 2", calls.Load())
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
