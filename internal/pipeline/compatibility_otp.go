package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const (
	compatibilityMailAddressInput = "mail.address"
	compatibilityMailAuthInput    = "mail.auth"
	compatibilityClaimLimit       = 2048
	compatibilityMessageLimit     = 512
)

type compatibilityOTPDispatch func(
	context.Context,
	workers.DispatchInput,
) (contracts.JobResult, error)

type compatibilityMailClaimReader interface {
	MailMessageIDs(context.Context, string, int) ([]string, error)
}

type compatibilityOTPProviderOptions struct {
	Process  workers.ProcessSpec
	Dispatch compatibilityOTPDispatch
	Claims   compatibilityMailClaimReader
	Now      func() time.Time
}

type CompatibilityOTPProvider struct {
	process  workers.ProcessSpec
	dispatch compatibilityOTPDispatch
	claims   compatibilityMailClaimReader
	now      func() time.Time
}

type compatibilityMailConfig struct {
	source         string
	transportField string
	transport      map[string]any
	authReference  *secrets.Reference
}

type compatibilityOTPSnapshot struct {
	jobID             string
	attemptID         string
	profileRevisionID string
	runDirectory      string
	identityRef       string
	purpose           string
	mailboxLease      contracts.ResourceLease
	addressReference  secrets.Reference
	deadline          time.Time
	snapshotID        string
	messageIDs        []string
	capturedAt        time.Time
	mailConfig        compatibilityMailConfig
}

func newCompatibilityOTPProvider(
	options compatibilityOTPProviderOptions,
) (*CompatibilityOTPProvider, error) {
	if strings.TrimSpace(options.Process.Command) == "" || options.Dispatch == nil || options.Claims == nil {
		return nil, fmt.Errorf("compatibility OTP provider dependencies are required")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &CompatibilityOTPProvider{
		process: options.Process, dispatch: options.Dispatch, claims: options.Claims, now: now,
	}, nil
}

func (provider *CompatibilityOTPProvider) SupportsMode(mode string) bool {
	return provider != nil && mode == "live"
}

func (provider *CompatibilityOTPProvider) Prepare(
	ctx context.Context,
	input OTPPrepareInput,
) (OTPPrepareResult, error) {
	if err := provider.validatePrepareInput(ctx, input); err != nil {
		return OTPPrepareResult{}, err
	}
	mailConfig, err := decodeCompatibilityMailConfig(input.ResolvedConfigJSON)
	if err != nil {
		return OTPPrepareResult{}, compatibilityInvalidRequest()
	}
	now := provider.now().UTC()
	snapshotID := compatibilitySnapshotResourceID(
		input.JobID, input.AttemptID, input.MailboxLease.ResourceID, input.Purpose,
	)
	config := compatibilityWorkerBaseConfig(input, mailConfig, snapshotID, now)
	request := contracts.JobRequest{
		SchemaVersion: "v1", ProtocolVersion: workers.ProtocolV1,
		JobID: input.JobID, AttemptID: input.AttemptID,
		ProfileRevisionID: input.ProfileRevisionID,
		TaskType:          "mail.otp.poll", Deadline: input.Deadline,
		RunDirectory: input.RunDirectory, Config: config,
		TransientSecrets: map[string]string{},
		Leases:           []contracts.ResourceLease{input.MailboxLease},
	}
	result, err := provider.dispatch(ctx, workers.DispatchInput{
		Mode: "live", Process: provider.process, Request: request,
		SecretReferences: compatibilitySecretReferences(input.AddressSecretReference, mailConfig),
	})
	if err != nil {
		return OTPPrepareResult{}, compatibilityDispatchFailure(ctx, err)
	}
	if err := validateCompatibilityResultProvenance(result, request); err != nil {
		return OTPPrepareResult{}, compatibilityProviderFailure("fatal", "provider_failed")
	}
	if err := requireSucceeded(result); err != nil {
		return OTPPrepareResult{}, compatibilityDispatchFailure(ctx, err)
	}
	messageIDs, capturedAt, update, err := validateCompatibilitySnapshotResult(
		result, input, snapshotID, now,
	)
	if err != nil {
		return OTPPrepareResult{}, compatibilityProviderFailure("fatal", "provider_failed")
	}
	snapshot := compatibilityOTPSnapshot{
		jobID: input.JobID, attemptID: input.AttemptID,
		profileRevisionID: input.ProfileRevisionID, runDirectory: input.RunDirectory,
		identityRef: input.IdentityRef, purpose: input.Purpose,
		mailboxLease: input.MailboxLease, addressReference: input.AddressSecretReference,
		deadline: input.Deadline, snapshotID: snapshotID,
		messageIDs: cloneCompatibilityStrings(messageIDs), capturedAt: capturedAt,
		mailConfig: mailConfig,
	}
	return OTPPrepareResult{
		Snapshot: snapshot, ResourceUpdates: []contracts.ResourceUpdate{update},
	}, nil
}

func (provider *CompatibilityOTPProvider) PollAndClaim(
	ctx context.Context,
	input OTPPollInput,
) (OTPClaimResult, error) {
	snapshot, ok := input.Snapshot.(compatibilityOTPSnapshot)
	if provider == nil || ctx == nil || ctx.Err() != nil || !ok ||
		input.IdentityRef != snapshot.identityRef || input.Purpose != snapshot.purpose ||
		!input.Deadline.Equal(snapshot.deadline) || !input.Deadline.After(provider.now()) {
		return OTPClaimResult{}, compatibilityInvalidRequest()
	}
	claimedIDs, err := provider.claims.MailMessageIDs(
		ctx, snapshot.mailboxLease.ResourceID, compatibilityClaimLimit,
	)
	if err != nil {
		return OTPClaimResult{}, compatibilityProviderFailure("fatal", "provider_failed")
	}
	if err := validateCompatibilityMessageIDs(claimedIDs, compatibilityClaimLimit); err != nil {
		return OTPClaimResult{}, compatibilityProviderFailure("fatal", "provider_failed")
	}
	prepareInput := OTPPrepareInput{
		Mode: "live", ProviderTask: "mail.otp.poll", Purpose: snapshot.purpose,
		JobID: snapshot.jobID, AttemptID: snapshot.attemptID,
		ProfileRevisionID: snapshot.profileRevisionID, RunDirectory: snapshot.runDirectory,
		IdentityRef: snapshot.identityRef, MailboxLease: snapshot.mailboxLease,
		AddressSecretReference: snapshot.addressReference, Deadline: snapshot.deadline,
	}
	config := compatibilityWorkerBaseConfig(
		prepareInput, snapshot.mailConfig, snapshot.snapshotID, snapshot.capturedAt,
	)
	config["phase"] = "poll"
	config["snapshot"] = map[string]any{
		"resourceId": snapshot.snapshotID, "mailboxResourceId": snapshot.mailboxLease.ResourceID,
		"identityRef": snapshot.identityRef, "purpose": snapshot.purpose,
		"messageIds": cloneCompatibilityStrings(snapshot.messageIDs),
		"capturedAt": snapshot.capturedAt.Format(time.RFC3339Nano),
	}
	config["claimedMessageIds"] = cloneCompatibilityStrings(claimedIDs)
	request := contracts.JobRequest{
		SchemaVersion: "v1", ProtocolVersion: workers.ProtocolV1,
		JobID: snapshot.jobID, AttemptID: snapshot.attemptID,
		ProfileRevisionID: snapshot.profileRevisionID,
		TaskType:          "mail.otp.poll", Deadline: snapshot.deadline,
		RunDirectory: snapshot.runDirectory, Config: config,
		TransientSecrets: map[string]string{},
		Leases:           []contracts.ResourceLease{snapshot.mailboxLease},
	}
	result, err := provider.dispatch(ctx, workers.DispatchInput{
		Mode: "live", Process: provider.process, Request: request,
		SecretReferences: compatibilitySecretReferences(
			snapshot.addressReference, snapshot.mailConfig,
		),
	})
	if err != nil {
		return OTPClaimResult{}, compatibilityDispatchFailure(ctx, err)
	}
	if err := validateCompatibilityResultProvenance(result, request); err != nil {
		return OTPClaimResult{}, compatibilityProviderFailure("fatal", "provider_failed")
	}
	if err := requireSucceeded(result); err != nil {
		return OTPClaimResult{}, compatibilityDispatchFailure(ctx, err)
	}
	reference, update, err := validateCompatibilityClaimResult(result, snapshot)
	if err != nil {
		return OTPClaimResult{}, compatibilityProviderFailure("fatal", "provider_failed")
	}
	return OTPClaimResult{
		SecretReference: reference, ResourceUpdates: []contracts.ResourceUpdate{update},
	}, nil
}

func (provider *CompatibilityOTPProvider) validatePrepareInput(
	ctx context.Context,
	input OTPPrepareInput,
) error {
	if provider == nil || ctx == nil || ctx.Err() != nil ||
		input.Mode != "live" || input.ProviderTask != "mail.otp.poll" ||
		!validOTPPurpose(input.Purpose) ||
		!otpIdentityPattern.MatchString(input.JobID) ||
		!otpIdentityPattern.MatchString(input.AttemptID) ||
		!otpIdentityPattern.MatchString(input.ProfileRevisionID) ||
		!otpIdentityPattern.MatchString(input.IdentityRef) ||
		!filepath.IsAbs(input.RunDirectory) || input.ResolvedConfigJSON == "" ||
		input.MailboxLease.ResourceType != "mailbox" ||
		!otpIdentityPattern.MatchString(input.MailboxLease.ResourceID) ||
		!otpIdentityPattern.MatchString(input.MailboxLease.LeaseID) ||
		!input.MailboxLease.ExpiresAt.After(provider.now()) ||
		!input.Deadline.After(provider.now()) || input.Deadline.After(input.MailboxLease.ExpiresAt) {
		return compatibilityInvalidRequest()
	}
	if _, err := secrets.ParseReference(input.AddressSecretReference.String()); err != nil {
		return compatibilityInvalidRequest()
	}
	info, err := os.Lstat(input.RunDirectory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o700 {
		return compatibilityInvalidRequest()
	}
	return nil
}

func compatibilityWorkerBaseConfig(
	input OTPPrepareInput,
	mailConfig compatibilityMailConfig,
	snapshotID string,
	requestedAfter time.Time,
) map[string]any {
	address := map[string]any{
		"resourceId":    input.MailboxLease.ResourceID,
		"addressSecret": compatibilityMailAddressInput,
	}
	if mailConfig.authReference != nil {
		address["authSecret"] = compatibilityMailAuthInput
	}
	return map[string]any{
		"mode": "live", "phase": "snapshot",
		"identityRef": input.IdentityRef, "purpose": input.Purpose,
		"snapshotResourceId": snapshotID, "messageSource": mailConfig.source,
		"address": address,
		"site": map[string]any{
			"siteId": "github", "name": "GitHub", "baseURL": "https://github.com",
			"senderDomains": []string{"github.com"}, "subjectTerms": []string{"github"},
			"requestedAfter": requestedAfter.UTC().Format(time.RFC3339Nano),
		},
		mailConfig.transportField: cloneCompatibilityObject(mailConfig.transport),
	}
}

func compatibilitySecretReferences(
	address secrets.Reference,
	mailConfig compatibilityMailConfig,
) map[string]secrets.Reference {
	result := map[string]secrets.Reference{compatibilityMailAddressInput: address}
	if mailConfig.authReference != nil {
		result[compatibilityMailAuthInput] = *mailConfig.authReference
	}
	return result
}

func decodeCompatibilityMailConfig(encoded string) (compatibilityMailConfig, error) {
	root, err := compatibilityRawObject([]byte(encoded))
	if err != nil {
		return compatibilityMailConfig{}, err
	}
	config, err := compatibilityNestedObject(root, "config")
	if err != nil {
		return compatibilityMailConfig{}, err
	}
	connectors, err := compatibilityNestedObject(config, "connectors")
	if err != nil {
		return compatibilityMailConfig{}, err
	}
	var connectorID string
	if err := json.Unmarshal(connectors["mail-message"], &connectorID); err != nil || connectorID == "" {
		return compatibilityMailConfig{}, fmt.Errorf("mail message connector selection is invalid")
	}
	mail, err := compatibilityNestedObject(config, "mail")
	if err != nil {
		return compatibilityMailConfig{}, err
	}
	rawMessage, exists := mail["message"]
	if !exists {
		return compatibilityMailConfig{}, fmt.Errorf("mail message configuration is missing")
	}
	var wire compatibilityMailWire
	if err := compatibilityStrictDecode(rawMessage, &wire); err != nil {
		return compatibilityMailConfig{}, err
	}
	return wire.validate(connectorID)
}

type compatibilityMailWire struct {
	Source  string                 `json:"source"`
	AuthRef *string                `json:"auth_ref,omitempty"`
	API     *compatibilityAPIWire  `json:"api,omitempty"`
	IMAP    *compatibilityIMAPWire `json:"imap,omitempty"`
	POP3    *compatibilityPOP3Wire `json:"pop3,omitempty"`
}

type compatibilityAPIWire struct {
	Method             string                 `json:"method"`
	URL                string                 `json:"url"`
	AllowInsecureHTTP  bool                   `json:"allow_insecure_http"`
	Headers            map[string]string      `json:"headers"`
	RequestBody        map[string]any         `json:"request_body"`
	ItemsPath          string                 `json:"items_path"`
	NextCursorPath     string                 `json:"next_cursor_path"`
	CursorRequestField string                 `json:"cursor_request_field"`
	TimeoutMS          int                    `json:"timeout_ms"`
	PollIntervalMS     int                    `json:"poll_interval_ms"`
	MaxPages           int                    `json:"max_pages"`
	MaxResponseBytes   int                    `json:"max_response_bytes"`
	MaxMessages        int                    `json:"max_messages"`
	SuccessStatusCodes []int                  `json:"success_status_codes"`
	Fields             compatibilityAPIFields `json:"fields"`
}

type compatibilityAPIFields struct {
	MessageID  string `json:"message_id"`
	Sender     string `json:"sender"`
	Subject    string `json:"subject"`
	BodyText   string `json:"body_text"`
	BodyHTML   string `json:"body_html"`
	ReceivedAt string `json:"received_at"`
}

type compatibilityIMAPWire struct {
	Host            string `json:"host"`
	Port            int    `json:"port"`
	TLSMode         string `json:"tls_mode"`
	Folder          string `json:"folder"`
	TimeoutMS       int    `json:"timeout_ms"`
	MaxMessages     int    `json:"max_messages"`
	MaxMessageBytes int    `json:"max_message_bytes"`
}

type compatibilityPOP3Wire struct {
	Host            string `json:"host"`
	Port            int    `json:"port"`
	TLSMode         string `json:"tls_mode"`
	TimeoutMS       int    `json:"timeout_ms"`
	MaxMessages     int    `json:"max_messages"`
	MaxMessageBytes int    `json:"max_message_bytes"`
}

func (wire compatibilityMailWire) validate(connectorID string) (compatibilityMailConfig, error) {
	expectedConnector := map[string]string{
		"mail-api": "mail-message-api", "imap": "mail-message-imap", "pop3": "mail-message-pop3",
	}[wire.Source]
	if expectedConnector == "" || connectorID != expectedConnector {
		return compatibilityMailConfig{}, fmt.Errorf("mail message connector does not match source")
	}
	configured := 0
	if wire.API != nil {
		configured++
	}
	if wire.IMAP != nil {
		configured++
	}
	if wire.POP3 != nil {
		configured++
	}
	if configured != 1 {
		return compatibilityMailConfig{}, fmt.Errorf("exactly one mail transport is required")
	}
	var authReference *secrets.Reference
	if wire.AuthRef != nil {
		parsed, err := secrets.ParseReference(*wire.AuthRef)
		if err != nil {
			return compatibilityMailConfig{}, err
		}
		authReference = &parsed
	}
	result := compatibilityMailConfig{source: wire.Source, authReference: authReference}
	switch wire.Source {
	case "mail-api":
		if wire.API == nil || wire.IMAP != nil || wire.POP3 != nil {
			return compatibilityMailConfig{}, fmt.Errorf("mail API configuration is invalid")
		}
		transport, err := wire.API.workerConfig()
		if err != nil {
			return compatibilityMailConfig{}, err
		}
		result.transportField, result.transport = "api", transport
	case "imap":
		if wire.IMAP == nil || wire.API != nil || wire.POP3 != nil || authReference == nil {
			return compatibilityMailConfig{}, fmt.Errorf("IMAP configuration is invalid")
		}
		transport, err := wire.IMAP.workerConfig()
		if err != nil {
			return compatibilityMailConfig{}, err
		}
		result.transportField, result.transport = "imap", transport
	case "pop3":
		if wire.POP3 == nil || wire.API != nil || wire.IMAP != nil || authReference == nil {
			return compatibilityMailConfig{}, fmt.Errorf("POP3 configuration is invalid")
		}
		transport, err := wire.POP3.workerConfig()
		if err != nil {
			return compatibilityMailConfig{}, err
		}
		result.transportField, result.transport = "pop3", transport
	}
	return result, nil
}

func (wire compatibilityAPIWire) workerConfig() (map[string]any, error) {
	parsed, err := url.Parse(wire.URL)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Fragment != "" ||
		(parsed.Scheme != "https" && (parsed.Scheme != "http" || !wire.AllowInsecureHTTP)) ||
		(wire.Method != "GET" && wire.Method != "POST") || wire.Headers == nil ||
		wire.RequestBody == nil || wire.ItemsPath == "" ||
		wire.TimeoutMS < 100 || wire.TimeoutMS > 60000 ||
		wire.PollIntervalMS < 25 || wire.PollIntervalMS > 60000 ||
		wire.MaxPages < 1 || wire.MaxPages > 20 ||
		wire.MaxResponseBytes < 1024 || wire.MaxResponseBytes > 4*1024*1024 ||
		wire.MaxMessages < 1 || wire.MaxMessages > 1000 ||
		!validCompatibilityStatuses(wire.SuccessStatusCodes) || !wire.Fields.valid() ||
		((wire.NextCursorPath == "") != (wire.CursorRequestField == "")) {
		return nil, fmt.Errorf("mail API configuration is invalid")
	}
	return map[string]any{
		"method": wire.Method, "url": wire.URL,
		"allowInsecureHTTP": wire.AllowInsecureHTTP,
		"headers":           cloneStringMap(wire.Headers),
		"requestBody":       cloneCompatibilityObject(wire.RequestBody),
		"itemsPath":         wire.ItemsPath, "nextCursorPath": wire.NextCursorPath,
		"cursorRequestField": wire.CursorRequestField,
		"timeoutMs":          wire.TimeoutMS, "pollIntervalMs": wire.PollIntervalMS,
		"maxPages": wire.MaxPages, "maxResponseBytes": wire.MaxResponseBytes,
		"maxMessages":        wire.MaxMessages,
		"successStatusCodes": append([]int(nil), wire.SuccessStatusCodes...),
		"fields": map[string]any{
			"messageId": wire.Fields.MessageID, "sender": wire.Fields.Sender,
			"subject": wire.Fields.Subject, "textBody": wire.Fields.BodyText,
			"htmlBody": wire.Fields.BodyHTML, "receivedAt": wire.Fields.ReceivedAt,
		},
	}, nil
}

func (fields compatibilityAPIFields) valid() bool {
	return fields.MessageID != "" && fields.Sender != "" && fields.Subject != "" &&
		fields.BodyText != "" && fields.BodyHTML != "" && fields.ReceivedAt != ""
}

func (wire compatibilityIMAPWire) workerConfig() (map[string]any, error) {
	if !validCompatibilityServer(wire.Host, wire.Port, wire.TLSMode, wire.TimeoutMS,
		wire.MaxMessages, wire.MaxMessageBytes) || wire.Folder == "" || len(wire.Folder) > 255 {
		return nil, fmt.Errorf("IMAP configuration is invalid")
	}
	return map[string]any{
		"host": wire.Host, "port": wire.Port, "tlsMode": wire.TLSMode,
		"folder": wire.Folder, "timeoutMs": wire.TimeoutMS,
		"maxMessages": wire.MaxMessages, "maxMessageBytes": wire.MaxMessageBytes,
	}, nil
}

func (wire compatibilityPOP3Wire) workerConfig() (map[string]any, error) {
	if !validCompatibilityServer(wire.Host, wire.Port, wire.TLSMode, wire.TimeoutMS,
		wire.MaxMessages, wire.MaxMessageBytes) {
		return nil, fmt.Errorf("POP3 configuration is invalid")
	}
	return map[string]any{
		"host": wire.Host, "port": wire.Port, "tlsMode": wire.TLSMode,
		"timeoutMs": wire.TimeoutMS, "maxMessages": wire.MaxMessages,
		"maxMessageBytes": wire.MaxMessageBytes,
	}, nil
}

func validateCompatibilitySnapshotResult(
	result contracts.JobResult,
	input OTPPrepareInput,
	snapshotID string,
	requestedAfter time.Time,
) ([]string, time.Time, contracts.ResourceUpdate, error) {
	if len(result.Outputs) != 1 || len(result.ResourceUpdates) != 1 ||
		len(result.Diagnostics.ArtifactRefs) != 0 {
		return nil, time.Time{}, contracts.ResourceUpdate{}, fmt.Errorf("snapshot result shape is invalid")
	}
	output := result.Outputs[0]
	if !compatibilityExactKeys(output,
		"kind", "resourceId", "mailboxResourceId", "identityRef", "purpose", "messageIds", "capturedAt") ||
		output["kind"] != "mail-snapshot" || output["resourceId"] != snapshotID ||
		output["mailboxResourceId"] != input.MailboxLease.ResourceID ||
		output["identityRef"] != input.IdentityRef || output["purpose"] != input.Purpose {
		return nil, time.Time{}, contracts.ResourceUpdate{}, fmt.Errorf("snapshot output binding is invalid")
	}
	messageIDs, err := compatibilityStringList(output["messageIds"], compatibilityMessageLimit)
	if err != nil {
		return nil, time.Time{}, contracts.ResourceUpdate{}, err
	}
	capturedAtValue := output["capturedAt"]
	capturedAt, err := compatibilityTime(capturedAtValue)
	if err != nil || capturedAt.Before(requestedAfter.Add(-time.Second)) || capturedAt.After(input.Deadline) {
		return nil, time.Time{}, contracts.ResourceUpdate{}, fmt.Errorf("snapshot time is invalid")
	}
	update := result.ResourceUpdates[0]
	wantData := map[string]any{
		"mailboxResourceId": input.MailboxLease.ResourceID,
		"identityRef":       input.IdentityRef, "purpose": input.Purpose,
		"messageIds": compatibilityStringsAsAny(messageIDs),
		"capturedAt": capturedAtValue,
	}
	if update.ResourceType != "mail-snapshot" || update.ResourceID != snapshotID ||
		update.Action != "create" || update.State != "captured" ||
		!compatibilityJSONEqual(update.Data, wantData) {
		return nil, time.Time{}, contracts.ResourceUpdate{}, fmt.Errorf("snapshot update binding is invalid")
	}
	return messageIDs, capturedAt, update, nil
}

func validateCompatibilityResultProvenance(
	result contracts.JobResult,
	request contracts.JobRequest,
) error {
	if result.SchemaVersion != "v1" || result.JobID != request.JobID ||
		result.AttemptID != request.AttemptID {
		return fmt.Errorf("compatibility worker result provenance is invalid")
	}
	return nil
}

func validateCompatibilityClaimResult(
	result contracts.JobResult,
	snapshot compatibilityOTPSnapshot,
) (secrets.Reference, contracts.ResourceUpdate, error) {
	if len(result.Outputs) != 1 || len(result.ResourceUpdates) != 1 {
		return secrets.Reference{}, contracts.ResourceUpdate{}, fmt.Errorf("claim result shape is invalid")
	}
	output := result.Outputs[0]
	if !compatibilityExactKeys(output,
		"kind", "mailboxResourceId", "messageId", "valueRef", "secretArtifactRef") ||
		output["kind"] != "mail-otp" ||
		output["mailboxResourceId"] != snapshot.mailboxLease.ResourceID {
		return secrets.Reference{}, contracts.ResourceUpdate{}, fmt.Errorf("claim output binding is invalid")
	}
	messageID, ok := output["messageId"].(string)
	if !ok || validateCompatibilityMessageIDs([]string{messageID}, 1) != nil {
		return secrets.Reference{}, contracts.ResourceUpdate{}, fmt.Errorf("claim message identity is invalid")
	}
	artifactRef, ok := output["secretArtifactRef"].(string)
	wantArtifact := "artifacts/mail-otp-" + snapshot.purpose + ".secret"
	if !ok || artifactRef != wantArtifact ||
		!reflect.DeepEqual(result.Diagnostics.ArtifactRefs, []string{artifactRef}) {
		return secrets.Reference{}, contracts.ResourceUpdate{}, fmt.Errorf("claim artifact binding is invalid")
	}
	valueRef, ok := output["valueRef"].(string)
	if !ok {
		return secrets.Reference{}, contracts.ResourceUpdate{}, fmt.Errorf("claim secret reference is invalid")
	}
	reference, err := validateCompatibilitySecretFile(snapshot.runDirectory, artifactRef, valueRef)
	if err != nil {
		return secrets.Reference{}, contracts.ResourceUpdate{}, err
	}
	update := result.ResourceUpdates[0]
	if update.ResourceType != "mail-message" ||
		update.ResourceID != compatibilityMailMessageResourceID(snapshot.mailboxLease.ResourceID, messageID) ||
		update.Action != "create" || update.State != "claimed" ||
		!compatibilityExactKeys(update.Data,
			"mailboxResourceId", "messageId", "siteId", "identityRef", "purpose", "snapshotResourceId", "claimedAt") ||
		update.Data["mailboxResourceId"] != snapshot.mailboxLease.ResourceID ||
		update.Data["messageId"] != messageID || update.Data["siteId"] != "github" ||
		update.Data["identityRef"] != snapshot.identityRef ||
		update.Data["purpose"] != snapshot.purpose ||
		update.Data["snapshotResourceId"] != snapshot.snapshotID {
		return secrets.Reference{}, contracts.ResourceUpdate{}, fmt.Errorf("claim update binding is invalid")
	}
	claimedAt, err := compatibilityTime(update.Data["claimedAt"])
	if err != nil || claimedAt.Before(snapshot.capturedAt.Add(-time.Second)) || claimedAt.After(snapshot.deadline) {
		return secrets.Reference{}, contracts.ResourceUpdate{}, fmt.Errorf("claim time is invalid")
	}
	update.Data = cloneCompatibilityObject(update.Data)
	update.Data["materialArtifactRef"] = artifactRef
	return reference, update, nil
}

func validateCompatibilitySecretFile(
	runDirectory string,
	artifactRef string,
	valueRef string,
) (secrets.Reference, error) {
	reference, err := secrets.ParseReference(valueRef)
	if err != nil || reference.Scheme != secrets.SchemeFile {
		return secrets.Reference{}, fmt.Errorf("compatibility OTP secret reference is invalid")
	}
	parsed, err := url.Parse(valueRef)
	if err != nil || parsed.Scheme != "file" || parsed.Host != "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.Fragment != "" {
		return secrets.Reference{}, fmt.Errorf("compatibility OTP file reference is invalid")
	}
	runRoot, err := filepath.EvalSymlinks(runDirectory)
	if err != nil {
		return secrets.Reference{}, err
	}
	target := filepath.Join(runRoot, filepath.FromSlash(artifactRef))
	referenceTarget, err := filepath.EvalSymlinks(reference.Locator)
	if err != nil || filepath.Clean(referenceTarget) != filepath.Clean(target) {
		return secrets.Reference{}, fmt.Errorf("compatibility OTP file binding is invalid")
	}
	info, err := os.Lstat(target)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o600 {
		return secrets.Reference{}, fmt.Errorf("compatibility OTP file is not owner-only")
	}
	realTarget, err := filepath.EvalSymlinks(target)
	if err != nil || realTarget != target {
		return secrets.Reference{}, fmt.Errorf("compatibility OTP file escapes its run directory")
	}
	relative, err := filepath.Rel(runRoot, realTarget)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return secrets.Reference{}, fmt.Errorf("compatibility OTP file escapes its run directory")
	}
	return reference, nil
}

func compatibilityDispatchFailure(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, workers.ErrUnsupportedCapability) {
		return compatibilityProviderFailure("unsupported_capability", "unsupported")
	}
	if errors.Is(err, workers.ErrWorkerUnavailable) || errors.Is(err, workers.ErrWorkerInterrupted) {
		return compatibilityProviderFailure("transient_network", "provider_unavailable")
	}
	var typed *workflow.TypedError
	if errors.As(err, &typed) {
		switch typed.Category {
		case workflow.ErrorTransientNetwork:
			return compatibilityProviderFailureWithCheckpoint(
				"transient_network", "provider_unavailable", typed.Checkpoint,
			)
		case workflow.ErrorStaleRemoteConfig:
			return compatibilityProviderFailureWithCheckpoint(
				"stale_remote_config", "stale_config", typed.Checkpoint,
			)
		case workflow.ErrorInvalidConfig:
			return compatibilityProviderFailureWithCheckpoint(
				"invalid_config", "invalid_request", typed.Checkpoint,
			)
		case workflow.ErrorUnsupportedCapability:
			return compatibilityProviderFailureWithCheckpoint(
				"unsupported_capability", "unsupported", typed.Checkpoint,
			)
		case workflow.ErrorManualRequired:
			return compatibilityProviderFailureWithCheckpoint(
				"manual_required", "manual_action_required", typed.Checkpoint,
			)
		}
	}
	return compatibilityProviderFailure("fatal", "provider_failed")
}

func compatibilityInvalidRequest() error {
	return compatibilityProviderFailure("invalid_config", "invalid_request")
}

func compatibilityProviderFailure(category, reasonCode string) error {
	return compatibilityProviderFailureWithCheckpoint(category, reasonCode, "")
}

func compatibilityProviderFailureWithCheckpoint(category, reasonCode, checkpoint string) error {
	return &OTPProviderError{
		Category: category, ReasonCode: reasonCode, Checkpoint: checkpoint,
	}
}

func compatibilitySnapshotResourceID(jobID, attemptID, mailboxID, purpose string) string {
	digest := sha256.Sum256([]byte(jobID + "\x00" + attemptID + "\x00" + mailboxID + "\x00" + purpose))
	return fmt.Sprintf("mail-snapshot-%x", digest[:16])
}

func compatibilityMailMessageResourceID(mailboxID, messageID string) string {
	digest := sha256.Sum256([]byte(mailboxID + "\x00" + messageID))
	return fmt.Sprintf("mail-message-%x", digest[:16])
}

func compatibilityRawObject(value []byte) (map[string]json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(value))
	var result map[string]json.RawMessage
	if err := decoder.Decode(&result); err != nil || result == nil {
		return nil, fmt.Errorf("decode compatibility profile object")
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("compatibility profile contains trailing JSON")
	}
	return result, nil
}

func compatibilityNestedObject(
	parent map[string]json.RawMessage,
	name string,
) (map[string]json.RawMessage, error) {
	raw, exists := parent[name]
	if !exists {
		return nil, fmt.Errorf("compatibility profile is missing %q", name)
	}
	return compatibilityRawObject(raw)
}

func compatibilityStrictDecode(value []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(value))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode compatibility mail configuration: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("compatibility mail configuration contains trailing JSON")
	}
	return nil
}

func validCompatibilityStatuses(values []int) bool {
	if len(values) < 1 || len(values) > 8 {
		return false
	}
	seen := make(map[int]struct{}, len(values))
	for _, value := range values {
		if value < 200 || value > 299 {
			return false
		}
		if _, duplicate := seen[value]; duplicate {
			return false
		}
		seen[value] = struct{}{}
	}
	return true
}

func validCompatibilityServer(
	host string,
	port int,
	tlsMode string,
	timeoutMS int,
	maxMessages int,
	maxMessageBytes int,
) bool {
	return host != "" && len(host) <= 253 && !strings.ContainsAny(host, "/:@ \t\r\n") &&
		port >= 1 && port <= 65535 && (tlsMode == "implicit" || tlsMode == "plain") &&
		timeoutMS >= 100 && timeoutMS <= 60000 && maxMessages >= 1 && maxMessages <= 1000 &&
		maxMessageBytes >= 1024 && maxMessageBytes <= 4*1024*1024
}

func validateCompatibilityMessageIDs(values []string, maximum int) error {
	if len(values) > maximum {
		return fmt.Errorf("compatibility message identity bound exceeded")
	}
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if value == "" || len([]byte(value)) > 512 || strings.TrimSpace(value) != value ||
			strings.ContainsAny(value, "\x00\r\n") {
			return fmt.Errorf("compatibility message identity is invalid")
		}
		if _, duplicate := seen[value]; duplicate {
			return fmt.Errorf("compatibility message identity is duplicated")
		}
		seen[value] = struct{}{}
	}
	return nil
}

func compatibilityStringList(value any, maximum int) ([]string, error) {
	var result []string
	switch typed := value.(type) {
	case []string:
		result = append([]string(nil), typed...)
	case []any:
		result = make([]string, len(typed))
		for index, item := range typed {
			text, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("compatibility message identity is not text")
			}
			result[index] = text
		}
	default:
		return nil, fmt.Errorf("compatibility message identities are invalid")
	}
	if err := validateCompatibilityMessageIDs(result, maximum); err != nil {
		return nil, err
	}
	return result, nil
}

func compatibilityTime(value any) (time.Time, error) {
	text, ok := value.(string)
	if !ok {
		return time.Time{}, fmt.Errorf("compatibility timestamp is invalid")
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, fmt.Errorf("compatibility timestamp is invalid")
	}
	return parsed.UTC(), nil
}

func compatibilityExactKeys(value map[string]any, names ...string) bool {
	if len(value) != len(names) {
		return false
	}
	for _, name := range names {
		if _, exists := value[name]; !exists {
			return false
		}
	}
	return true
}

func compatibilityJSONEqual(left, right any) bool {
	leftJSON, leftErr := json.Marshal(left)
	rightJSON, rightErr := json.Marshal(right)
	return leftErr == nil && rightErr == nil && bytes.Equal(leftJSON, rightJSON)
}

func compatibilityStringsAsAny(values []string) []any {
	result := make([]any, len(values))
	for index, value := range values {
		result[index] = value
	}
	return result
}

func cloneCompatibilityStrings(values []string) []string {
	result := make([]string, len(values))
	copy(result, values)
	return result
}

func cloneCompatibilityObject(value map[string]any) map[string]any {
	result := make(map[string]any, len(value))
	for key, item := range value {
		result[key] = cloneCompatibilityValue(item)
	}
	return result
}

func cloneCompatibilityValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneCompatibilityObject(typed)
	case map[string]string:
		return cloneStringMap(typed)
	case []any:
		result := make([]any, len(typed))
		for index, item := range typed {
			result[index] = cloneCompatibilityValue(item)
		}
		return result
	case []string:
		return cloneCompatibilityStrings(typed)
	case []int:
		return append([]int(nil), typed...)
	default:
		return value
	}
}
