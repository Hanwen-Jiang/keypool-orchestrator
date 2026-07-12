package solver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
)

var (
	errLocalTransport = errors.New("local solver transport failed")
	errLocalProtocol  = errors.New("local solver protocol failed")
	fieldName         = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.:-]{0,63}$`)
)

func newLocalHTTPClient(socketPath string) (*http.Client, *http.Transport) {
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
		MaxIdleConns:        1,
		MaxIdleConnsPerHost: 1,
	}
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, transport
}

func probeHealth(ctx context.Context, client *http.Client, token []byte) bool {
	payload, err := localHTTPRequest(ctx, client, token, http.MethodGet, "/v1/health", nil)
	if err != nil {
		return false
	}
	defer wipeBytes(payload)
	fields, ok := decodeUniqueObject(payload)
	if !ok || !hasExactFields(fields, "schemaVersion", "status", "capabilities") {
		return false
	}
	schemaVersion, schemaOK := decodeString(fields["schemaVersion"])
	status, statusOK := decodeString(fields["status"])
	var capabilities []string
	if err := json.Unmarshal(fields["capabilities"], &capabilities); err != nil {
		return false
	}
	return schemaOK && statusOK && schemaVersion == "v1" && status == "ready" &&
		len(capabilities) == 1 && capabilities[0] == attemptbroker.OperationChallengeSolve
}

func (supervisor *Supervisor) Solve(
	ctx context.Context,
	request SolveRequest,
) (attemptbroker.ChallengeSolution, error) {
	if supervisor == nil || ctx == nil || !validSolveRequest(request) {
		return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
			"invalid_config", "invalid_request",
		)
	}
	if ctx.Err() != nil {
		return attemptbroker.ChallengeSolution{}, ctx.Err()
	}
	if !supervisor.available() {
		return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
			"transient_network", "provider_unavailable",
		)
	}
	createPayload := map[string]any{
		"schemaVersion": "v1",
		"attemptId":     supervisor.attemptID,
		"identityRef":   request.IdentityRef,
		"purpose":       request.Purpose,
		"challenge":     challengeWireValue(request.Challenge),
	}
	if request.Proxy != nil {
		if supervisor.redactor != nil {
			supervisor.redactor.AddSecret(request.Proxy.URL)
		}
		createPayload["proxy"] = map[string]any{
			"leaseId": request.Proxy.LeaseID, "resourceId": request.Proxy.ResourceID,
			"url": string(request.Proxy.URL),
		}
	}
	taskID, err := supervisor.createTask(ctx, createPayload)
	if err != nil {
		return attemptbroker.ChallengeSolution{}, projectLocalError(err)
	}
	for pollIndex := 0; pollIndex < supervisor.maxPolls; pollIndex++ {
		timer := time.NewTimer(supervisor.pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			supervisor.cancelTask(taskID)
			return attemptbroker.ChallengeSolution{}, ctx.Err()
		case <-supervisor.closed:
			timer.Stop()
			return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
				"transient_network", "provider_unavailable",
			)
		case <-supervisor.process.done:
			timer.Stop()
			return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
				"transient_network", "provider_unavailable",
			)
		case <-timer.C:
		}
		solution, ready, pollErr := supervisor.pollTask(ctx, taskID, request.Challenge)
		if pollErr != nil {
			supervisor.cancelTask(taskID)
			if ctx.Err() != nil {
				return attemptbroker.ChallengeSolution{}, ctx.Err()
			}
			return attemptbroker.ChallengeSolution{}, projectLocalError(pollErr)
		}
		if !ready {
			continue
		}
		supervisor.registerSolutionSecrets(solution)
		return solution, nil
	}
	supervisor.cancelTask(taskID)
	return attemptbroker.ChallengeSolution{}, attemptbroker.NewFailure(
		"transient_network", "provider_timeout",
	)
}

func (supervisor *Supervisor) available() bool {
	select {
	case <-supervisor.closed:
		return false
	default:
	}
	select {
	case <-supervisor.process.done:
		return false
	default:
		return len(supervisor.token) > 0
	}
}

func validSolveRequest(request SolveRequest) bool {
	if !identifier.MatchString(request.IdentityRef) ||
		(request.Purpose != attemptbroker.PurposeGitHubSignup &&
			request.Purpose != attemptbroker.PurposeGitHubDeviceVerification) ||
		request.Challenge.SchemaVersion != "v1" || !validChallengeType(request.Challenge.Type) ||
		!validURL(request.Challenge.WebsiteURL, 2048) ||
		(request.Challenge.Type != attemptbroker.ChallengeSlide &&
			!validText(request.Challenge.SiteKey, 1024)) {
		return false
	}
	allowedMetadata := challengeMetadataFields(request.Challenge.Type)
	for name, value := range request.Challenge.Metadata {
		if !fieldName.MatchString(name) || !allowedMetadata[name] || !validText(value, 2048) {
			return false
		}
	}
	coordinateType := request.Challenge.Type == attemptbroker.ChallengeGoCaptchaCoordinates ||
		request.Challenge.Type == attemptbroker.ChallengeSlide
	if coordinateType {
		if request.Challenge.Bounds == nil || request.Challenge.Bounds.Width < 1 ||
			request.Challenge.Bounds.Height < 1 ||
			request.Challenge.Bounds.Width > attemptbroker.MaxChallengeDimension ||
			request.Challenge.Bounds.Height > attemptbroker.MaxChallengeDimension {
			return false
		}
	} else if request.Challenge.Bounds != nil {
		return false
	}
	if request.Proxy == nil {
		return true
	}
	return identifier.MatchString(request.Proxy.LeaseID) &&
		identifier.MatchString(request.Proxy.ResourceID) && request.Proxy.ExpiresAt.After(time.Now()) &&
		validProxyURL(request.Proxy.URL)
}

func challengeMetadataFields(challengeType string) map[string]bool {
	switch challengeType {
	case attemptbroker.ChallengeTurnstile:
		return map[string]bool{"action": true, "cData": true, "chlPageData": true}
	case attemptbroker.ChallengeHCaptcha:
		return map[string]bool{"rqdata": true}
	case attemptbroker.ChallengeFunCaptcha:
		return map[string]bool{"surl": true, "blob": true}
	case attemptbroker.ChallengeGoCaptchaCoordinates:
		return map[string]bool{"imageRef": true, "prompt": true}
	case attemptbroker.ChallengeSlide:
		return map[string]bool{"imageRef": true, "thumbRef": true, "thumbY": true}
	default:
		return map[string]bool{}
	}
}

func validChallengeType(value string) bool {
	switch value {
	case attemptbroker.ChallengeTurnstile, attemptbroker.ChallengeHCaptcha,
		attemptbroker.ChallengeFunCaptcha, attemptbroker.ChallengeTencent,
		attemptbroker.ChallengeGoCaptchaCoordinates, attemptbroker.ChallengeSlide:
		return true
	default:
		return false
	}
}

func validURL(value string, maximum int) bool {
	if !validText(value, maximum) {
		return false
	}
	parsed, err := url.ParseRequestURI(value)
	return err == nil && parsed.User == nil && parsed.Hostname() != "" &&
		(parsed.Scheme == "https" || parsed.Scheme == "http") && parsed.Fragment == ""
}

func validProxyURL(value []byte) bool {
	if len(value) == 0 || len(value) > 4096 || !utf8.Valid(value) ||
		bytes.IndexFunc(value, func(character rune) bool {
			return character < 0x20 || character == 0x7f
		}) >= 0 {
		return false
	}
	parsed, err := url.Parse(string(value))
	return err == nil && parsed.Host != "" &&
		(parsed.Scheme == "http" || parsed.Scheme == "https" || parsed.Scheme == "socks5")
}

func validText(value string, maximum int) bool {
	return value != "" && utf8.ValidString(value) && len([]byte(value)) <= maximum &&
		strings.IndexFunc(value, func(character rune) bool {
			return character < 0x20 || character == 0x7f
		}) == -1
}

func challengeWireValue(challenge attemptbroker.Challenge) map[string]any {
	value := map[string]any{
		"schemaVersion": challenge.SchemaVersion,
		"type":          challenge.Type, "websiteURL": challenge.WebsiteURL,
	}
	if challenge.SiteKey != "" {
		value["siteKey"] = challenge.SiteKey
	}
	if len(challenge.Metadata) > 0 {
		metadata := make(map[string]string, len(challenge.Metadata))
		for name, item := range challenge.Metadata {
			metadata[name] = item
		}
		value["metadata"] = metadata
	}
	if challenge.Bounds != nil {
		value["bounds"] = map[string]int{
			"width": challenge.Bounds.Width, "height": challenge.Bounds.Height,
		}
	}
	return value
}

func (supervisor *Supervisor) createTask(
	ctx context.Context,
	payload map[string]any,
) (string, error) {
	response, err := supervisor.request(ctx, "/v1/tasks/create", payload)
	if err != nil {
		return "", err
	}
	defer wipeBytes(response)
	fields, ok := decodeUniqueObject(response)
	if !ok || !hasExactFields(fields, "schemaVersion", "status", "taskId") {
		return "", errLocalProtocol
	}
	schemaVersion, schemaOK := decodeString(fields["schemaVersion"])
	status, statusOK := decodeString(fields["status"])
	taskID, taskOK := decodeString(fields["taskId"])
	if !schemaOK || !statusOK || !taskOK || schemaVersion != "v1" || status != "accepted" ||
		!identifier.MatchString(taskID) {
		return "", errLocalProtocol
	}
	return taskID, nil
}

func (supervisor *Supervisor) pollTask(
	ctx context.Context,
	taskID string,
	challenge attemptbroker.Challenge,
) (attemptbroker.ChallengeSolution, bool, error) {
	response, err := supervisor.request(ctx, "/v1/tasks/poll", map[string]any{
		"schemaVersion": "v1", "taskId": taskID,
	})
	if err != nil {
		return attemptbroker.ChallengeSolution{}, false, err
	}
	defer wipeBytes(response)
	fields, ok := decodeUniqueObject(response)
	if !ok {
		return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
	}
	schemaVersion, schemaOK := decodeString(fields["schemaVersion"])
	status, statusOK := decodeString(fields["status"])
	if !schemaOK || !statusOK || schemaVersion != "v1" {
		return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
	}
	switch status {
	case "processing":
		if !hasExactFields(fields, "schemaVersion", "status") {
			return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
		}
		return attemptbroker.ChallengeSolution{}, false, nil
	case "failed":
		if !hasExactFields(fields, "schemaVersion", "status", "error") {
			return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
		}
		failure, ok := decodeProviderFailure(fields["error"])
		if !ok {
			return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
		}
		return attemptbroker.ChallengeSolution{}, false, failure
	case "ready":
		if !hasExactFields(fields, "schemaVersion", "status", "solution") {
			return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
		}
		solution, ok := decodeSolution(fields["solution"], challenge)
		if !ok {
			return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
		}
		return solution, true, nil
	default:
		return attemptbroker.ChallengeSolution{}, false, errLocalProtocol
	}
}

func (supervisor *Supervisor) cancelTask(taskID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	response, err := supervisor.request(ctx, "/v1/tasks/cancel", map[string]any{
		"schemaVersion": "v1", "taskId": taskID,
	})
	if err != nil {
		return
	}
	defer wipeBytes(response)
	fields, ok := decodeUniqueObject(response)
	if !ok || !hasExactFields(fields, "schemaVersion", "status") {
		return
	}
	schemaVersion, schemaOK := decodeString(fields["schemaVersion"])
	status, statusOK := decodeString(fields["status"])
	if !schemaOK || !statusOK || schemaVersion != "v1" || status != "cancelled" {
		return
	}
}

func (supervisor *Supervisor) request(
	ctx context.Context,
	path string,
	payload map[string]any,
) ([]byte, error) {
	if !supervisor.available() {
		return nil, errLocalTransport
	}
	return localHTTPRequest(ctx, supervisor.client, supervisor.token, http.MethodPost, path, payload)
}

func localHTTPRequest(
	ctx context.Context,
	client *http.Client,
	token []byte,
	method string,
	path string,
	payload map[string]any,
) ([]byte, error) {
	var body []byte
	var err error
	if payload != nil {
		body, err = json.Marshal(payload)
		if err != nil || len(body) > maxLocalFrameBytes {
			wipeBytes(body)
			return nil, errLocalProtocol
		}
	}
	defer wipeBytes(body)
	request, err := http.NewRequestWithContext(
		ctx, method, "http://local-solver.invalid"+path, bytes.NewReader(body),
	)
	if err != nil {
		return nil, errLocalProtocol
	}
	request.Header.Set("Authorization", "Bearer "+string(token))
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, errLocalTransport
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, errLocalTransport
	}
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return nil, errLocalProtocol
	}
	content, err := io.ReadAll(io.LimitReader(response.Body, maxLocalFrameBytes+1))
	if err != nil {
		wipeBytes(content)
		return nil, errLocalTransport
	}
	if len(content) == 0 || len(content) > maxLocalFrameBytes {
		wipeBytes(content)
		return nil, errLocalProtocol
	}
	return content, nil
}

func decodeProviderFailure(payload json.RawMessage) (*attemptbroker.Failure, bool) {
	fields, ok := decodeUniqueObject(payload)
	if !ok || !hasExactFields(fields, "category", "reasonCode") {
		return nil, false
	}
	category, categoryOK := decodeString(fields["category"])
	reasonCode, reasonOK := decodeString(fields["reasonCode"])
	if !categoryOK || !reasonOK || !validFailure(category, reasonCode) {
		return nil, false
	}
	return attemptbroker.NewFailure(category, reasonCode), true
}

func validFailure(category, reasonCode string) bool {
	return map[string]string{
		"provider_timeout": "transient_network", "provider_unavailable": "transient_network",
		"stale_config": "stale_remote_config", "invalid_request": "invalid_config",
		"unsupported": "unsupported_capability", "manual_action_required": "manual_required",
		"provider_failed": "fatal",
	}[reasonCode] == category
}

func decodeSolution(
	payload json.RawMessage,
	challenge attemptbroker.Challenge,
) (attemptbroker.ChallengeSolution, bool) {
	fields, ok := decodeUniqueObject(payload)
	if !ok {
		return attemptbroker.ChallengeSolution{}, false
	}
	kind, kindOK := decodeString(fields["kind"])
	if !kindOK || kind != expectedSolutionKind(challenge.Type) {
		return attemptbroker.ChallengeSolution{}, false
	}
	switch kind {
	case attemptbroker.SolutionToken:
		if !hasExactFields(fields, "kind", "token") {
			return attemptbroker.ChallengeSolution{}, false
		}
		value, ok := decodeString(fields["token"])
		if !ok || !validText(value, attemptbroker.MaxChallengeSecretBytes) {
			return attemptbroker.ChallengeSolution{}, false
		}
		return attemptbroker.ChallengeSolution{Kind: kind, Token: []byte(value)}, true
	case attemptbroker.SolutionFields:
		if !hasExactFields(fields, "kind", "fields") {
			return attemptbroker.ChallengeSolution{}, false
		}
		values, ok := decodeSolutionFields(fields["fields"], challenge)
		return attemptbroker.ChallengeSolution{Kind: kind, Fields: values}, ok
	case attemptbroker.SolutionCoordinates:
		if !hasExactFields(fields, "kind", "coordinates") {
			return attemptbroker.ChallengeSolution{}, false
		}
		coordinates, ok := decodeCoordinates(fields["coordinates"], challenge.Bounds)
		return attemptbroker.ChallengeSolution{Kind: kind, Coordinates: coordinates}, ok
	default:
		return attemptbroker.ChallengeSolution{}, false
	}
}

func expectedSolutionKind(challengeType string) string {
	switch challengeType {
	case attemptbroker.ChallengeTurnstile, attemptbroker.ChallengeHCaptcha,
		attemptbroker.ChallengeFunCaptcha:
		return attemptbroker.SolutionToken
	case attemptbroker.ChallengeTencent:
		return attemptbroker.SolutionFields
	case attemptbroker.ChallengeGoCaptchaCoordinates, attemptbroker.ChallengeSlide:
		return attemptbroker.SolutionCoordinates
	default:
		return ""
	}
}

func decodeSolutionFields(
	payload json.RawMessage,
	challenge attemptbroker.Challenge,
) ([]attemptbroker.ChallengeField, bool) {
	fields, ok := decodeUniqueObject(payload)
	expected := []string{
		"tencent_captcha_ticket", "tencent_captcha_randstr", "tencent_captcha_app_id",
	}
	if !ok || challenge.Type != attemptbroker.ChallengeTencent ||
		!hasExactFields(fields, expected...) {
		return nil, false
	}
	values := make([]attemptbroker.ChallengeField, 0, len(expected))
	for _, name := range expected {
		value, ok := decodeString(fields[name])
		if !ok || !validText(value, attemptbroker.MaxChallengeFieldValueBytes) ||
			(name == "tencent_captcha_app_id" && value != challenge.SiteKey) {
			return nil, false
		}
		values = append(values, attemptbroker.ChallengeField{Name: name, Value: []byte(value)})
	}
	return values, true
}

func decodeCoordinates(
	payload json.RawMessage,
	bounds *attemptbroker.CoordinateBounds,
) ([]attemptbroker.Coordinate, bool) {
	if bounds == nil {
		return nil, false
	}
	var documents []json.RawMessage
	if err := json.Unmarshal(payload, &documents); err != nil || len(documents) == 0 ||
		len(documents) > attemptbroker.MaxChallengeCoordinates {
		return nil, false
	}
	coordinates := make([]attemptbroker.Coordinate, 0, len(documents))
	seen := make(map[attemptbroker.Coordinate]struct{}, len(documents))
	for _, document := range documents {
		fields, ok := decodeUniqueObject(document)
		if !ok || !hasExactFields(fields, "x", "y") {
			return nil, false
		}
		x, xOK := decodeInteger(fields["x"])
		y, yOK := decodeInteger(fields["y"])
		coordinate := attemptbroker.Coordinate{X: x, Y: y}
		if !xOK || !yOK || x < 0 || y < 0 || x >= bounds.Width || y >= bounds.Height {
			return nil, false
		}
		if _, exists := seen[coordinate]; exists {
			return nil, false
		}
		seen[coordinate] = struct{}{}
		coordinates = append(coordinates, coordinate)
	}
	return coordinates, true
}

func (supervisor *Supervisor) registerSolutionSecrets(solution attemptbroker.ChallengeSolution) {
	if supervisor.redactor == nil {
		return
	}
	if len(solution.Token) > 0 {
		supervisor.redactor.AddSecret(solution.Token)
	}
	for _, field := range solution.Fields {
		supervisor.redactor.AddSecret(field.Value)
	}
}

func projectLocalError(err error) error {
	var failure *attemptbroker.Failure
	if errors.As(err, &failure) && validFailure(failure.Category, failure.ReasonCode) {
		return failure
	}
	if errors.Is(err, errLocalTransport) || errors.Is(err, ErrUnavailable) {
		return attemptbroker.NewFailure("transient_network", "provider_unavailable")
	}
	return attemptbroker.NewFailure("fatal", "provider_failed")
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

func hasExactFields(fields map[string]json.RawMessage, expected ...string) bool {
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
	var decoded string
	if len(value) == 0 || json.Unmarshal(value, &decoded) != nil {
		return "", false
	}
	return decoded, true
}

func decodeInteger(value json.RawMessage) (int, bool) {
	var decoded int
	if len(value) == 0 || json.Unmarshal(value, &decoded) != nil {
		return 0, false
	}
	return decoded, true
}
