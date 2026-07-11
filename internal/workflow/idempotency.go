package workflow

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

type JobIdentity struct {
	ProfileRevisionID string
	TargetID          string
	Protocol          string
	TriggerKey        string
	Request           map[string]any
}

type DeliveryIdentity struct {
	CredentialID string
	SinkID       string
	Mapping      map[string]any
}

func JobIdempotencyKey(identity JobIdentity) (string, error) {
	if blank(identity.ProfileRevisionID) || blank(identity.TargetID) || blank(identity.TriggerKey) {
		return "", fmt.Errorf("profile revision, target, and trigger keys are required")
	}
	if identity.Protocol != "gh-session" && identity.Protocol != "mail-register" {
		return "", fmt.Errorf("unsupported acquisition protocol %q", identity.Protocol)
	}
	request := identity.Request
	if request == nil {
		request = map[string]any{}
	}
	envelope := struct {
		Version           string         `json:"version"`
		ProfileRevisionID string         `json:"profileRevisionId"`
		TargetID          string         `json:"targetId"`
		Protocol          string         `json:"protocol"`
		TriggerKey        string         `json:"triggerKey"`
		Request           map[string]any `json:"request"`
	}{
		Version:           "keypool.job-idempotency/v1",
		ProfileRevisionID: identity.ProfileRevisionID,
		TargetID:          identity.TargetID,
		Protocol:          identity.Protocol,
		TriggerKey:        identity.TriggerKey,
		Request:           request,
	}
	return hashCanonicalEnvelope(envelope)
}

func DeliveryIdempotencyKey(identity DeliveryIdentity) (string, error) {
	if blank(identity.CredentialID) || blank(identity.SinkID) || identity.Mapping == nil {
		return "", fmt.Errorf("credential, sink, and mapping are required")
	}
	envelope := struct {
		Version      string         `json:"version"`
		CredentialID string         `json:"credentialId"`
		SinkID       string         `json:"sinkId"`
		Mapping      map[string]any `json:"mapping"`
	}{
		Version:      "keypool.delivery-idempotency/v1",
		CredentialID: identity.CredentialID,
		SinkID:       identity.SinkID,
		Mapping:      identity.Mapping,
	}
	return hashCanonicalEnvelope(envelope)
}

func hashCanonicalEnvelope(value any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode idempotency input: %w", err)
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), nil
}

func blank(value string) bool {
	return value == "" || strings.TrimSpace(value) != value
}
