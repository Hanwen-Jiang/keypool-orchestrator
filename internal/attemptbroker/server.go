package attemptbroker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"
	"unicode/utf8"
)

const capabilityTokenBytes = 32

var (
	identityPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	codePattern     = regexp.MustCompile(`^[A-Za-z0-9]{4,12}$`)
)

type Options struct {
	RunDirectory string
	IdentityRef  string
	Deadline     time.Time
	Random       io.Reader
	Redactor     SecretRegistrar
	Handler      Handler
}

type Server struct {
	ctx             context.Context
	cancel          context.CancelFunc
	listener        net.Listener
	brokerDirectory string
	socketPath      string
	identityRef     string
	deadline        time.Time
	handler         Handler
	redactor        SecretRegistrar

	mutex        sync.Mutex
	active       net.Conn
	token        []byte
	issuedTokens [][]byte
	usedPurposes map[string]bool
	serveErr     error
	done         chan struct{}
}

func Start(ctx context.Context, options Options) (*Server, error) {
	if ctx == nil || options.Handler == nil || !identityPattern.MatchString(options.IdentityRef) ||
		!options.Deadline.After(time.Now()) {
		return nil, fmt.Errorf("OTP broker configuration is invalid")
	}
	_, brokerDirectory, socketPath, err := prepareBrokerDirectory(options.RunDirectory)
	if err != nil {
		return nil, err
	}
	cleanup := func() { _ = os.RemoveAll(brokerDirectory) }
	randomSource := options.Random
	if randomSource == nil {
		randomSource = rand.Reader
	}
	token, err := generateCapabilityToken(randomSource)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("generate OTP broker capability: %w", err)
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		wipe(token)
		cleanup()
		return nil, fmt.Errorf("start OTP broker listener: %w", err)
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = listener.Close()
		wipe(token)
		cleanup()
		return nil, fmt.Errorf("restrict OTP broker socket: %w", err)
	}
	brokerContext, cancel := context.WithDeadline(ctx, options.Deadline)
	server := &Server{
		ctx: brokerContext, cancel: cancel, listener: listener,
		brokerDirectory: brokerDirectory, socketPath: socketPath,
		identityRef: options.IdentityRef, deadline: options.Deadline,
		handler: options.Handler, redactor: options.Redactor, token: token,
		usedPurposes: make(map[string]bool), done: make(chan struct{}),
	}
	if server.redactor != nil {
		server.redactor.AddSecret(server.token)
	}
	go server.watchContext()
	go server.serve()
	return server, nil
}

func (server *Server) CapabilityToken() []byte {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	if len(server.token) == 0 {
		return nil
	}
	value := append([]byte(nil), server.token...)
	server.issuedTokens = append(server.issuedTokens, value)
	return value
}

func (server *Server) SocketPath() string {
	if server == nil {
		return ""
	}
	return server.socketPath
}

func (server *Server) Wait() error {
	if server == nil || server.done == nil {
		return fmt.Errorf("OTP broker server is invalid")
	}
	<-server.done
	server.mutex.Lock()
	defer server.mutex.Unlock()
	return server.serveErr
}

func (server *Server) Close() error {
	if server == nil || server.done == nil {
		return nil
	}
	server.cancel()
	server.closeTransport()
	return server.Wait()
}

func (server *Server) watchContext() {
	select {
	case <-server.ctx.Done():
		server.closeTransport()
	case <-server.done:
	}
}

func (server *Server) serve() {
	defer func() {
		server.cancel()
		server.closeTransport()
		if err := os.RemoveAll(server.brokerDirectory); err != nil {
			server.setServeError(errors.New("remove OTP broker directory"))
		}
		server.wipeTokens()
		close(server.done)
	}()
	for {
		connection, err := server.listener.Accept()
		if err != nil {
			if server.ctx.Err() == nil {
				server.setServeError(errors.New("OTP broker listener failed"))
			}
			return
		}
		server.setActive(connection)
		server.handleConnection(connection)
		server.clearActive(connection)
	}
}

func (server *Server) handleConnection(connection net.Conn) {
	defer connection.Close()
	_ = connection.SetDeadline(server.deadline)
	wire, failure := readRequest(connection)
	if failure != nil {
		_ = writeFailure(connection, failure.Category, failure.ReasonCode)
		return
	}
	if wire.Operation != OperationMailOTPPoll {
		_ = writeFailure(connection, "unsupported_capability", "unsupported")
		return
	}
	if subtle.ConstantTimeCompare([]byte(wire.CapabilityToken), server.token) != 1 ||
		wire.IdentityRef != server.identityRef || !validPurpose(wire.Purpose) {
		_ = writeFailure(connection, "invalid_config", "invalid_request")
		return
	}
	if server.usedPurposes[wire.Purpose] {
		_ = writeFailure(connection, "invalid_config", "invalid_request")
		return
	}
	server.usedPurposes[wire.Purpose] = true
	code, err := server.handler(server.ctx, Request{
		IdentityRef: wire.IdentityRef,
		Purpose:     wire.Purpose,
	})
	defer wipe(code)
	if err != nil {
		if server.ctx.Err() != nil {
			return
		}
		category, reasonCode := projectFailure(err)
		_ = writeFailure(connection, category, reasonCode)
		return
	}
	if !codePattern.Match(code) {
		_ = writeFailure(connection, "fatal", "provider_failed")
		return
	}
	if server.redactor != nil {
		server.redactor.AddSecret(code)
	}
	_ = writeSuccess(connection, code)
}

func prepareBrokerDirectory(runDirectory string) (string, string, string, error) {
	if !filepath.IsAbs(runDirectory) {
		return "", "", "", fmt.Errorf("OTP broker run directory must be absolute")
	}
	info, err := os.Lstat(runDirectory)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() || info.Mode().Perm() != 0o700 {
		return "", "", "", fmt.Errorf("OTP broker run directory must be an owner-only directory")
	}
	absoluteRun, err := filepath.Abs(runDirectory)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve OTP broker run directory: %w", err)
	}
	brokerDirectory := filepath.Join(absoluteRun, "broker")
	socketPath := filepath.Join(absoluteRun, filepath.FromSlash(SocketRelativePath))
	if len([]byte(socketPath)) >= 100 {
		return "", "", "", fmt.Errorf("OTP broker socket path exceeds the portable limit")
	}
	relative, err := filepath.Rel(absoluteRun, socketPath)
	if err != nil || relative == ".." || filepath.IsAbs(relative) {
		return "", "", "", fmt.Errorf("OTP broker socket escapes the run directory")
	}
	if err := os.Mkdir(brokerDirectory, 0o700); err != nil {
		return "", "", "", fmt.Errorf("create OTP broker directory: %w", err)
	}
	if err := os.Chmod(brokerDirectory, 0o700); err != nil {
		_ = os.RemoveAll(brokerDirectory)
		return "", "", "", fmt.Errorf("restrict OTP broker directory: %w", err)
	}
	return absoluteRun, brokerDirectory, socketPath, nil
}

func generateCapabilityToken(randomSource io.Reader) ([]byte, error) {
	raw := make([]byte, capabilityTokenBytes)
	if _, err := io.ReadFull(randomSource, raw); err != nil {
		wipe(raw)
		return nil, err
	}
	encoded := make([]byte, base64.RawURLEncoding.EncodedLen(len(raw)))
	base64.RawURLEncoding.Encode(encoded, raw)
	wipe(raw)
	return encoded, nil
}

type wireRequest struct {
	SchemaVersion   string
	Operation       string
	CapabilityToken string
	IdentityRef     string
	Purpose         string
}

func readRequest(connection net.Conn) (wireRequest, *Failure) {
	reader := bufio.NewReaderSize(connection, MaxFrameBytes+2)
	frame, err := reader.ReadSlice('\n')
	if err != nil || len(frame) < 2 || len(frame)-1 > MaxFrameBytes || reader.Buffered() != 0 {
		return wireRequest{}, NewFailure("invalid_config", "invalid_request")
	}
	payload := frame[:len(frame)-1]
	if !utf8.Valid(payload) {
		return wireRequest{}, NewFailure("invalid_config", "invalid_request")
	}
	wire, ok := decodeWireRequest(payload)
	if !ok || wire.SchemaVersion != "v1" {
		return wireRequest{}, NewFailure("invalid_config", "invalid_request")
	}
	return wire, nil
}

func decodeWireRequest(payload []byte) (wireRequest, bool) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return wireRequest{}, false
	}
	fields := make(map[string]string, 5)
	for decoder.More() {
		nameToken, err := decoder.Token()
		name, ok := nameToken.(string)
		if err != nil || !ok {
			return wireRequest{}, false
		}
		if _, exists := fields[name]; exists {
			return wireRequest{}, false
		}
		var value string
		if err := decoder.Decode(&value); err != nil {
			return wireRequest{}, false
		}
		fields[name] = value
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') || len(fields) != 5 {
		return wireRequest{}, false
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return wireRequest{}, false
	}
	for _, name := range []string{
		"schemaVersion", "operation", "capabilityToken", "identityRef", "purpose",
	} {
		if _, exists := fields[name]; !exists {
			return wireRequest{}, false
		}
	}
	return wireRequest{
		SchemaVersion: fields["schemaVersion"], Operation: fields["operation"],
		CapabilityToken: fields["capabilityToken"], IdentityRef: fields["identityRef"],
		Purpose: fields["purpose"],
	}, true
}

func writeSuccess(connection net.Conn, code []byte) error {
	frame := make([]byte, 0, len(code)+42)
	frame = append(frame, `{"schemaVersion":"v1","ok":true,"code":"`...)
	frame = append(frame, code...)
	frame = append(frame, '"', '}', '\n')
	defer wipe(frame)
	return writeAll(connection, frame)
}

func writeFailure(connection net.Conn, category, reasonCode string) error {
	if !validFailure(category, reasonCode) {
		category, reasonCode = "fatal", "provider_failed"
	}
	frame, err := json.Marshal(Response{
		SchemaVersion: "v1",
		OK:            false,
		Error:         &ResponseError{Category: category, ReasonCode: reasonCode},
	})
	if err != nil {
		return err
	}
	frame = append(frame, '\n')
	defer wipe(frame)
	return writeAll(connection, frame)
}

func writeAll(writer io.Writer, value []byte) error {
	for len(value) > 0 {
		written, err := writer.Write(value)
		if err != nil {
			return err
		}
		value = value[written:]
	}
	return nil
}

func projectFailure(err error) (string, string) {
	var failure *Failure
	if errors.As(err, &failure) && validFailure(failure.Category, failure.ReasonCode) {
		return failure.Category, failure.ReasonCode
	}
	return "fatal", "provider_failed"
}

func validPurpose(value string) bool {
	return value == PurposeGitHubSignup || value == PurposeGitHubDeviceVerification
}

func (server *Server) setActive(connection net.Conn) {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	server.active = connection
}

func (server *Server) clearActive(connection net.Conn) {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	if server.active == connection {
		server.active = nil
	}
}

func (server *Server) closeTransport() {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	if server.listener != nil {
		_ = server.listener.Close()
	}
	if server.active != nil {
		_ = server.active.Close()
	}
}

func (server *Server) setServeError(err error) {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	if server.serveErr == nil {
		server.serveErr = err
	}
}

func (server *Server) wipeTokens() {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	wipe(server.token)
	server.token = nil
	for _, token := range server.issuedTokens {
		wipe(token)
	}
	server.issuedTokens = nil
}

func wipe(value []byte) {
	for index := range value {
		value[index] = 0
	}
}
