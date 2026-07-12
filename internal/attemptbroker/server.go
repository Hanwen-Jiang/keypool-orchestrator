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
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const capabilityTokenBytes = 32

var (
	identityPattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	codePattern      = regexp.MustCompile(`^[A-Za-z0-9]{4,12}$`)
	fieldNamePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.:-]{0,63}$`)
)

type Options struct {
	RunDirectory     string
	IdentityRef      string
	Purpose          string
	Deadline         time.Time
	Random           io.Reader
	Redactor         SecretRegistrar
	Handler          Handler
	ChallengeHandler ChallengeHandler
}

type Server struct {
	ctx              context.Context
	cancel           context.CancelFunc
	listener         net.Listener
	brokerDirectory  string
	socketPath       string
	identityRef      string
	purpose          string
	deadline         time.Time
	handler          Handler
	challengeHandler ChallengeHandler
	redactor         SecretRegistrar

	mutex        sync.Mutex
	active       net.Conn
	tokens       map[string][]byte
	issuedTokens [][]byte
	used         map[string]bool
	serveErr     error
	done         chan struct{}
}

func Start(ctx context.Context, options Options) (*Server, error) {
	if ctx == nil || (options.Handler == nil && options.ChallengeHandler == nil) ||
		!identityPattern.MatchString(options.IdentityRef) || !validPurpose(options.Purpose) ||
		!options.Deadline.After(time.Now()) {
		return nil, fmt.Errorf("attempt broker configuration is invalid")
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
	tokens := make(map[string][]byte, 2)
	for _, operation := range configuredOperations(options) {
		var token []byte
		for tokenAttempt := 0; tokenAttempt < 3; tokenAttempt++ {
			candidate, tokenErr := generateCapabilityToken(randomSource)
			if tokenErr != nil {
				wipeTokenMap(tokens)
				cleanup()
				return nil, fmt.Errorf("generate attempt broker capability: %w", tokenErr)
			}
			if !tokenMapContains(tokens, candidate) {
				token = candidate
				break
			}
			wipe(candidate)
		}
		if len(token) == 0 {
			wipeTokenMap(tokens)
			cleanup()
			return nil, fmt.Errorf("generate distinct attempt broker capability")
		}
		tokens[operation] = token
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		wipeTokenMap(tokens)
		cleanup()
		return nil, fmt.Errorf("start attempt broker listener: %w", err)
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = listener.Close()
		wipeTokenMap(tokens)
		cleanup()
		return nil, fmt.Errorf("restrict attempt broker socket: %w", err)
	}
	brokerContext, cancel := context.WithDeadline(ctx, options.Deadline)
	server := &Server{
		ctx: brokerContext, cancel: cancel, listener: listener,
		brokerDirectory: brokerDirectory, socketPath: socketPath,
		identityRef: options.IdentityRef, purpose: options.Purpose, deadline: options.Deadline,
		handler: options.Handler, challengeHandler: options.ChallengeHandler,
		redactor: options.Redactor, tokens: tokens, used: make(map[string]bool, len(tokens)),
		done: make(chan struct{}),
	}
	if server.redactor != nil {
		for _, token := range server.tokens {
			server.redactor.AddSecret(token)
		}
	}
	go server.watchContext()
	go server.serve()
	return server, nil
}

func (server *Server) CapabilityToken() []byte {
	if server == nil {
		return nil
	}
	operation := OperationChallengeSolve
	if server.handler != nil {
		operation = OperationMailOTPPoll
	}
	return server.CapabilityTokenFor(operation)
}

func (server *Server) CapabilityTokenFor(operation string) []byte {
	if server == nil {
		return nil
	}
	server.mutex.Lock()
	defer server.mutex.Unlock()
	token := server.tokens[operation]
	if len(token) == 0 {
		return nil
	}
	value := append([]byte(nil), token...)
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
		return fmt.Errorf("attempt broker server is invalid")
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
			server.setServeError(errors.New("remove attempt broker directory"))
		}
		server.wipeTokens()
		close(server.done)
	}()
	for {
		connection, err := server.listener.Accept()
		if err != nil {
			if server.ctx.Err() == nil {
				server.setServeError(errors.New("attempt broker listener failed"))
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
	if wire.Operation != OperationMailOTPPoll && wire.Operation != OperationChallengeSolve {
		_ = writeFailure(connection, "unsupported_capability", "unsupported")
		return
	}
	if !server.authorize(wire) {
		_ = writeFailure(connection, "invalid_config", "invalid_request")
		return
	}
	switch wire.Operation {
	case OperationMailOTPPoll:
		server.handleOTP(connection, wire)
	case OperationChallengeSolve:
		server.handleChallenge(connection, wire)
	}
}

func configuredOperations(options Options) []string {
	operations := make([]string, 0, 2)
	if options.Handler != nil {
		operations = append(operations, OperationMailOTPPoll)
	}
	if options.ChallengeHandler != nil {
		operations = append(operations, OperationChallengeSolve)
	}
	return operations
}

func (server *Server) authorize(wire wireRequest) bool {
	server.mutex.Lock()
	defer server.mutex.Unlock()
	token := server.tokens[wire.Operation]
	if len(token) == 0 || subtle.ConstantTimeCompare([]byte(wire.CapabilityToken), token) != 1 ||
		wire.IdentityRef != server.identityRef || wire.Purpose != server.purpose ||
		server.used[wire.Operation] {
		return false
	}
	server.used[wire.Operation] = true
	return true
}

func (server *Server) handleOTP(connection net.Conn, wire wireRequest) {
	if server.handler == nil {
		_ = writeFailure(connection, "unsupported_capability", "unsupported")
		return
	}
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

func (server *Server) handleChallenge(connection net.Conn, wire wireRequest) {
	if server.challengeHandler == nil || wire.Challenge == nil {
		_ = writeFailure(connection, "unsupported_capability", "unsupported")
		return
	}
	solution, err := server.challengeHandler(server.ctx, ChallengeRequest{
		IdentityRef: wire.IdentityRef,
		Purpose:     wire.Purpose,
		Challenge:   cloneChallenge(*wire.Challenge),
	})
	defer wipeChallengeSolution(&solution)
	if err != nil {
		if server.ctx.Err() != nil {
			return
		}
		category, reasonCode := projectFailure(err)
		_ = writeFailure(connection, category, reasonCode)
		return
	}
	if !validChallengeSolution(*wire.Challenge, solution) {
		_ = writeFailure(connection, "fatal", "provider_failed")
		return
	}
	server.registerChallengeSecrets(solution)
	if err := writeChallengeSuccess(connection, solution); err != nil {
		return
	}
}

func prepareBrokerDirectory(runDirectory string) (string, string, string, error) {
	if !filepath.IsAbs(runDirectory) {
		return "", "", "", fmt.Errorf("attempt broker run directory must be absolute")
	}
	info, err := os.Lstat(runDirectory)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() || info.Mode().Perm() != 0o700 {
		return "", "", "", fmt.Errorf("attempt broker run directory must be an owner-only directory")
	}
	absoluteRun, err := filepath.Abs(runDirectory)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve attempt broker run directory: %w", err)
	}
	brokerDirectory := filepath.Join(absoluteRun, "broker")
	socketPath := filepath.Join(absoluteRun, filepath.FromSlash(SocketRelativePath))
	if len([]byte(socketPath)) >= 100 {
		return "", "", "", fmt.Errorf("attempt broker socket path exceeds the portable limit")
	}
	relative, err := filepath.Rel(absoluteRun, socketPath)
	if err != nil || relative == ".." || filepath.IsAbs(relative) {
		return "", "", "", fmt.Errorf("attempt broker socket escapes the run directory")
	}
	if err := os.Mkdir(brokerDirectory, 0o700); err != nil {
		return "", "", "", fmt.Errorf("create attempt broker directory: %w", err)
	}
	if err := os.Chmod(brokerDirectory, 0o700); err != nil {
		_ = os.RemoveAll(brokerDirectory)
		return "", "", "", fmt.Errorf("restrict attempt broker directory: %w", err)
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
	Challenge       *Challenge
}

type wireRequestBase struct {
	SchemaVersion   string
	Operation       string
	CapabilityToken string
	IdentityRef     string
	Purpose         string
}

type wireOTPRequest struct {
	wireRequestBase
}

type wireChallengeSolveRequest struct {
	wireRequestBase
	Challenge Challenge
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
	fields, ok := decodeUniqueObject(payload)
	if !ok {
		return wireRequest{}, false
	}
	operation, ok := decodeString(fields["operation"])
	if !ok {
		return wireRequest{}, false
	}
	switch operation {
	case OperationMailOTPPoll:
		request, ok := decodeOTPWireRequest(fields)
		if !ok {
			return wireRequest{}, false
		}
		return normalizeWireRequest(request.wireRequestBase, nil), true
	case OperationChallengeSolve:
		request, ok := decodeChallengeSolveWireRequest(fields)
		if !ok {
			return wireRequest{}, false
		}
		return normalizeWireRequest(request.wireRequestBase, &request.Challenge), true
	default:
		base, ok := decodeWireRequestBase(fields, commonWireFieldNames())
		if !ok {
			return wireRequest{}, false
		}
		return normalizeWireRequest(base, nil), true
	}
}

func decodeOTPWireRequest(fields map[string]json.RawMessage) (wireOTPRequest, bool) {
	base, ok := decodeWireRequestBase(fields, commonWireFieldNames())
	if !ok || base.Operation != OperationMailOTPPoll {
		return wireOTPRequest{}, false
	}
	return wireOTPRequest{wireRequestBase: base}, true
}

func decodeChallengeSolveWireRequest(
	fields map[string]json.RawMessage,
) (wireChallengeSolveRequest, bool) {
	expected := append(commonWireFieldNames(), "challenge")
	base, ok := decodeWireRequestBase(fields, expected)
	if !ok || base.Operation != OperationChallengeSolve {
		return wireChallengeSolveRequest{}, false
	}
	challenge, ok := decodeChallenge(fields["challenge"])
	if !ok {
		return wireChallengeSolveRequest{}, false
	}
	return wireChallengeSolveRequest{wireRequestBase: base, Challenge: challenge}, true
}

func decodeWireRequestBase(
	fields map[string]json.RawMessage,
	expected []string,
) (wireRequestBase, bool) {
	if !hasExactFields(fields, expected) {
		return wireRequestBase{}, false
	}
	schemaVersion, schemaOK := decodeString(fields["schemaVersion"])
	operation, operationOK := decodeString(fields["operation"])
	capabilityToken, tokenOK := decodeString(fields["capabilityToken"])
	identityRef, identityOK := decodeString(fields["identityRef"])
	purpose, purposeOK := decodeString(fields["purpose"])
	if !schemaOK || !operationOK || !tokenOK || !identityOK || !purposeOK {
		return wireRequestBase{}, false
	}
	return wireRequestBase{
		SchemaVersion: schemaVersion, Operation: operation,
		CapabilityToken: capabilityToken, IdentityRef: identityRef, Purpose: purpose,
	}, true
}

func normalizeWireRequest(base wireRequestBase, challenge *Challenge) wireRequest {
	return wireRequest{
		SchemaVersion: base.SchemaVersion, Operation: base.Operation,
		CapabilityToken: base.CapabilityToken, IdentityRef: base.IdentityRef,
		Purpose: base.Purpose, Challenge: challenge,
	}
}

func commonWireFieldNames() []string {
	return []string{
		"schemaVersion", "operation", "capabilityToken", "identityRef", "purpose",
	}
}

func decodeUniqueObject(payload []byte) (map[string]json.RawMessage, bool) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.RawMessage)
	for decoder.More() {
		nameToken, err := decoder.Token()
		name, ok := nameToken.(string)
		if err != nil || !ok {
			return nil, false
		}
		if _, exists := fields[name]; exists {
			return nil, false
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, false
		}
		fields[name] = append(json.RawMessage(nil), value...)
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') {
		return nil, false
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	return fields, true
}

func hasExactFields(fields map[string]json.RawMessage, expected []string) bool {
	if len(fields) != len(expected) {
		return false
	}
	for _, name := range expected {
		if _, exists := fields[name]; !exists {
			return false
		}
	}
	return true
}

func decodeString(value json.RawMessage) (string, bool) {
	if len(value) == 0 {
		return "", false
	}
	var decoded string
	if err := json.Unmarshal(value, &decoded); err != nil {
		return "", false
	}
	return decoded, true
}

func decodeInteger(value json.RawMessage) (int, bool) {
	if len(value) == 0 {
		return 0, false
	}
	var decoded int
	if err := json.Unmarshal(value, &decoded); err != nil {
		return 0, false
	}
	return decoded, true
}

func decodeChallenge(payload json.RawMessage) (Challenge, bool) {
	fields, ok := decodeUniqueObject(payload)
	if !ok || !hasAllowedAndRequiredFields(
		fields,
		[]string{"schemaVersion", "type", "websiteURL"},
		[]string{"schemaVersion", "type", "websiteURL", "siteKey", "metadata", "bounds"},
	) {
		return Challenge{}, false
	}
	schemaVersion, schemaOK := decodeString(fields["schemaVersion"])
	challengeType, typeOK := decodeString(fields["type"])
	websiteURL, websiteOK := decodeString(fields["websiteURL"])
	if !schemaOK || schemaVersion != "v1" || !typeOK || !websiteOK ||
		!validChallengeType(challengeType) {
		return Challenge{}, false
	}
	challenge := Challenge{
		SchemaVersion: schemaVersion,
		Type:          challengeType,
		WebsiteURL:    websiteURL,
	}
	if raw, exists := fields["siteKey"]; exists {
		siteKey, ok := decodeString(raw)
		if !ok {
			return Challenge{}, false
		}
		challenge.SiteKey = siteKey
	}
	if raw, exists := fields["metadata"]; exists {
		metadata, ok := decodeChallengeMetadata(challengeType, raw)
		if !ok {
			return Challenge{}, false
		}
		challenge.Metadata = metadata
	}
	if raw, exists := fields["bounds"]; exists {
		bounds, ok := decodeCoordinateBounds(raw)
		if !ok {
			return Challenge{}, false
		}
		challenge.Bounds = &bounds
	}
	if !validChallenge(challenge) {
		return Challenge{}, false
	}
	return challenge, true
}

func decodeChallengeMetadata(
	challengeType string,
	payload json.RawMessage,
) (map[string]string, bool) {
	fields, ok := decodeUniqueObject(payload)
	allowed := challengeMetadataFields[challengeType]
	if !ok || len(fields) == 0 || len(fields) > MaxChallengeMetadataEntries || allowed == nil {
		return nil, false
	}
	metadata := make(map[string]string, len(fields))
	totalBytes := 0
	for name, raw := range fields {
		if _, exists := allowed[name]; !exists || len([]byte(name)) > MaxChallengeMetadataKeyBytes {
			return nil, false
		}
		value, ok := decodeString(raw)
		if !ok || !validBoundedText(value, MaxChallengeMetadataValueBytes) {
			return nil, false
		}
		totalBytes += len([]byte(name)) + len([]byte(value))
		if totalBytes > MaxChallengeMetadataBytes {
			return nil, false
		}
		metadata[name] = value
	}
	return metadata, true
}

func decodeCoordinateBounds(payload json.RawMessage) (CoordinateBounds, bool) {
	fields, ok := decodeUniqueObject(payload)
	if !ok || !hasExactFields(fields, []string{"width", "height"}) {
		return CoordinateBounds{}, false
	}
	width, widthOK := decodeInteger(fields["width"])
	height, heightOK := decodeInteger(fields["height"])
	if !widthOK || !heightOK {
		return CoordinateBounds{}, false
	}
	return CoordinateBounds{Width: width, Height: height}, true
}

func hasAllowedAndRequiredFields(
	fields map[string]json.RawMessage,
	required []string,
	allowed []string,
) bool {
	allowedSet := make(map[string]struct{}, len(allowed))
	for _, name := range allowed {
		allowedSet[name] = struct{}{}
	}
	for name := range fields {
		if _, ok := allowedSet[name]; !ok {
			return false
		}
	}
	for _, name := range required {
		if _, ok := fields[name]; !ok {
			return false
		}
	}
	return true
}

var challengeMetadataFields = map[string]map[string]struct{}{
	ChallengeTurnstile: {
		"action": {}, "cData": {}, "chlPageData": {},
	},
	ChallengeHCaptcha: {
		"rqdata": {},
	},
	ChallengeFunCaptcha: {
		"surl": {}, "blob": {},
	},
	ChallengeTencent: {},
	ChallengeGoCaptchaCoordinates: {
		"imageRef": {}, "prompt": {},
	},
	ChallengeSlide: {
		"imageRef": {}, "thumbRef": {}, "thumbY": {},
	},
}

func validChallengeType(value string) bool {
	_, ok := challengeMetadataFields[value]
	return ok
}

func validChallenge(challenge Challenge) bool {
	if challenge.SchemaVersion != "v1" || !validChallengeType(challenge.Type) ||
		!validChallengeURL(challenge.WebsiteURL) ||
		len([]byte(challenge.SiteKey)) > MaxChallengeSiteKeyBytes ||
		(challenge.SiteKey != "" && !validBoundedText(challenge.SiteKey, MaxChallengeSiteKeyBytes)) {
		return false
	}
	coordinateType := challenge.Type == ChallengeGoCaptchaCoordinates ||
		challenge.Type == ChallengeSlide
	if challenge.Type != ChallengeSlide && challenge.SiteKey == "" {
		return false
	}
	if coordinateType {
		return challenge.Bounds != nil && validCoordinateBounds(*challenge.Bounds)
	}
	return challenge.Bounds == nil
}

func validChallengeURL(value string) bool {
	if !validBoundedText(value, MaxChallengeURLBytes) {
		return false
	}
	parsed, err := url.ParseRequestURI(value)
	if err != nil || parsed.Opaque != "" || parsed.User != nil || parsed.Hostname() == "" ||
		(parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Fragment != "" {
		return false
	}
	return true
}

func validCoordinateBounds(bounds CoordinateBounds) bool {
	return bounds.Width > 0 && bounds.Width <= MaxChallengeDimension &&
		bounds.Height > 0 && bounds.Height <= MaxChallengeDimension
}

func validBoundedText(value string, maximum int) bool {
	if value == "" || !utf8.ValidString(value) || len([]byte(value)) > maximum {
		return false
	}
	return strings.IndexFunc(value, func(value rune) bool {
		return value < 0x20 || value == 0x7f
	}) == -1
}

func cloneChallenge(challenge Challenge) Challenge {
	cloned := challenge
	if challenge.Metadata != nil {
		cloned.Metadata = make(map[string]string, len(challenge.Metadata))
		for name, value := range challenge.Metadata {
			cloned.Metadata[name] = value
		}
	}
	if challenge.Bounds != nil {
		bounds := *challenge.Bounds
		cloned.Bounds = &bounds
	}
	return cloned
}

func expectedSolutionKind(challengeType string) string {
	switch challengeType {
	case ChallengeTurnstile, ChallengeHCaptcha, ChallengeFunCaptcha:
		return SolutionToken
	case ChallengeTencent:
		return SolutionFields
	case ChallengeGoCaptchaCoordinates, ChallengeSlide:
		return SolutionCoordinates
	default:
		return ""
	}
}

func validChallengeSolution(challenge Challenge, solution ChallengeSolution) bool {
	if solution.Kind != expectedSolutionKind(challenge.Type) {
		return false
	}
	switch solution.Kind {
	case SolutionToken:
		return validBoundedText(string(solution.Token), MaxChallengeSecretBytes) &&
			len(solution.Fields) == 0 && len(solution.Coordinates) == 0
	case SolutionFields:
		return len(solution.Token) == 0 && len(solution.Coordinates) == 0 &&
			validChallengeFields(challenge, solution.Fields)
	case SolutionCoordinates:
		return len(solution.Token) == 0 && len(solution.Fields) == 0 &&
			validChallengeCoordinates(challenge, solution.Coordinates)
	default:
		return false
	}
}

func validChallengeFields(challenge Challenge, fields []ChallengeField) bool {
	if challenge.Type != ChallengeTencent || len(fields) != 3 || len(fields) > MaxChallengeFields {
		return false
	}
	expected := map[string]bool{
		"tencent_captcha_ticket":  false,
		"tencent_captcha_randstr": false,
		"tencent_captcha_app_id":  false,
	}
	for _, field := range fields {
		if len([]byte(field.Name)) > MaxChallengeFieldNameBytes ||
			!fieldNamePattern.MatchString(field.Name) || expected[field.Name] {
			return false
		}
		if _, ok := expected[field.Name]; !ok ||
			!validBoundedText(string(field.Value), MaxChallengeFieldValueBytes) {
			return false
		}
		expected[field.Name] = true
		if field.Name == "tencent_captcha_app_id" && string(field.Value) != challenge.SiteKey {
			return false
		}
	}
	for _, present := range expected {
		if !present {
			return false
		}
	}
	return true
}

func validChallengeCoordinates(challenge Challenge, coordinates []Coordinate) bool {
	if challenge.Bounds == nil || len(coordinates) == 0 ||
		len(coordinates) > MaxChallengeCoordinates {
		return false
	}
	seen := make(map[Coordinate]struct{}, len(coordinates))
	for _, coordinate := range coordinates {
		if coordinate.X < 0 || coordinate.X >= challenge.Bounds.Width ||
			coordinate.Y < 0 || coordinate.Y >= challenge.Bounds.Height {
			return false
		}
		if _, exists := seen[coordinate]; exists {
			return false
		}
		seen[coordinate] = struct{}{}
	}
	return true
}

func writeSuccess(connection net.Conn, code []byte) error {
	frame := make([]byte, 0, len(code)+42)
	frame = append(frame, `{"schemaVersion":"v1","ok":true,"code":"`...)
	frame = append(frame, code...)
	frame = append(frame, '"', '}', '\n')
	defer wipe(frame)
	return writeAll(connection, frame)
}

func (server *Server) registerChallengeSecrets(solution ChallengeSolution) {
	if server.redactor == nil {
		return
	}
	if len(solution.Token) > 0 {
		server.redactor.AddSecret(solution.Token)
	}
	for _, field := range solution.Fields {
		server.redactor.AddSecret(field.Value)
	}
}

func writeChallengeSuccess(connection net.Conn, solution ChallengeSolution) error {
	projected := &ChallengeSolutionResponse{Kind: solution.Kind}
	switch solution.Kind {
	case SolutionToken:
		projected.Token = string(solution.Token)
	case SolutionFields:
		projected.Fields = make(map[string]string, len(solution.Fields))
		for _, field := range solution.Fields {
			projected.Fields[field.Name] = string(field.Value)
		}
	case SolutionCoordinates:
		projected.Coordinates = append([]Coordinate(nil), solution.Coordinates...)
	}
	frame, err := json.Marshal(Response{
		SchemaVersion: "v1",
		OK:            true,
		Solution:      projected,
	})
	if err != nil || len(frame) > MaxFrameBytes {
		wipe(frame)
		return errors.New("encode challenge broker response")
	}
	frame = append(frame, '\n')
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
	wipeTokenMap(server.tokens)
	server.tokens = nil
	server.used = nil
	for _, token := range server.issuedTokens {
		wipe(token)
	}
	server.issuedTokens = nil
}

func wipeTokenMap(tokens map[string][]byte) {
	for operation, token := range tokens {
		wipe(token)
		delete(tokens, operation)
	}
}

func tokenMapContains(tokens map[string][]byte, candidate []byte) bool {
	for _, token := range tokens {
		if subtle.ConstantTimeCompare(token, candidate) == 1 {
			return true
		}
	}
	return false
}

func wipe(value []byte) {
	for index := range value {
		value[index] = 0
	}
}

func wipeChallengeSolution(solution *ChallengeSolution) {
	if solution == nil {
		return
	}
	wipe(solution.Token)
	for index := range solution.Fields {
		wipe(solution.Fields[index].Value)
	}
}
