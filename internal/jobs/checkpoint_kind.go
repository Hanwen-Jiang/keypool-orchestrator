package jobs

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
)

const (
	CheckpointVersionV1 = "v1"
	maxCheckpointBytes  = 1024 * 1024
)

type CheckpointKind string

const (
	CheckpointKindWizardStaleOption    CheckpointKind = "wizard.stale-option"
	CheckpointKindWorkerManualRequired CheckpointKind = "worker.manual-required"
)

func (kind CheckpointKind) Valid() bool {
	return kind == CheckpointKindWizardStaleOption || kind == CheckpointKindWorkerManualRequired
}

type CheckpointEnvelope struct {
	Kind    CheckpointKind `json:"kind"`
	Version string         `json:"version"`
	Payload map[string]any `json:"payload"`
}

type WorkerManualCheckpoint struct {
	ResumeCheckpoint string `json:"resumeCheckpoint"`
	Field            string `json:"field,omitempty"`
	ReasonCode       string `json:"reasonCode,omitempty"`
}

var (
	checkpointReferencePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,255}$`)
	checkpointFieldPattern     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$`)
	checkpointReasonPattern    = regexp.MustCompile(`^[a-z][a-z0-9_]{1,63}$`)
)

func NewCheckpointEnvelope(kind CheckpointKind, payload map[string]any) (CheckpointEnvelope, error) {
	envelope := CheckpointEnvelope{Kind: kind, Version: CheckpointVersionV1, Payload: payload}
	if err := envelope.Validate(); err != nil {
		return CheckpointEnvelope{}, err
	}
	cloned, err := cloneCheckpointPayload(payload)
	if err != nil {
		return CheckpointEnvelope{}, err
	}
	envelope.Payload = cloned
	return envelope, nil
}

func NewWorkerManualCheckpoint(
	resumeCheckpoint string,
	field string,
	reasonCode string,
) (CheckpointEnvelope, error) {
	checkpoint := WorkerManualCheckpoint{
		ResumeCheckpoint: resumeCheckpoint,
		Field:            field,
		ReasonCode:       reasonCode,
	}
	if err := checkpoint.Validate(); err != nil {
		return CheckpointEnvelope{}, err
	}
	payload, err := checkpointPayload(checkpoint)
	if err != nil {
		return CheckpointEnvelope{}, err
	}
	return NewCheckpointEnvelope(CheckpointKindWorkerManualRequired, payload)
}

func (envelope CheckpointEnvelope) Validate() error {
	if err := envelope.validateBase(); err != nil {
		return err
	}
	switch envelope.Kind {
	case CheckpointKindWizardStaleOption:
		if envelope.Payload["category"] != "stale_remote_config" {
			return fmt.Errorf("wizard stale-option checkpoint category is invalid")
		}
	case CheckpointKindWorkerManualRequired:
		if _, err := decodeWorkerManualPayload(envelope.Payload); err != nil {
			return err
		}
	}
	return nil
}

func (envelope CheckpointEnvelope) validateBase() error {
	if !envelope.Kind.Valid() || envelope.Version != CheckpointVersionV1 || len(envelope.Payload) == 0 {
		return fmt.Errorf("checkpoint envelope requires a supported kind, version, and payload")
	}
	encoded, err := json.Marshal(envelope.Payload)
	if err != nil {
		return fmt.Errorf("encode checkpoint payload: %w", err)
	}
	if len(encoded) > maxCheckpointBytes {
		return fmt.Errorf("checkpoint payload exceeds the size limit")
	}
	return nil
}

func (envelope CheckpointEnvelope) Document() map[string]any {
	payload, err := cloneCheckpointPayload(envelope.Payload)
	if err != nil {
		return nil
	}
	return map[string]any{
		"kind": string(envelope.Kind), "version": envelope.Version, "payload": payload,
	}
}

func DecodeCheckpointEnvelope(raw string) (CheckpointEnvelope, error) {
	if raw == "" || len(raw) > maxCheckpointBytes {
		return CheckpointEnvelope{}, fmt.Errorf("checkpoint envelope is empty or exceeds the size limit")
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	var wire struct {
		Kind    *CheckpointKind `json:"kind"`
		Version *string         `json:"version"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := decoder.Decode(&wire); err != nil {
		return CheckpointEnvelope{}, fmt.Errorf("decode checkpoint envelope: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return CheckpointEnvelope{}, fmt.Errorf("checkpoint envelope contains trailing JSON data")
	}
	if wire.Kind == nil || wire.Version == nil || len(wire.Payload) == 0 {
		return CheckpointEnvelope{}, fmt.Errorf("checkpoint envelope requires kind, version, and payload")
	}
	var payload map[string]any
	if err := json.Unmarshal(wire.Payload, &payload); err != nil || payload == nil {
		return CheckpointEnvelope{}, fmt.Errorf("checkpoint envelope payload must be an object")
	}
	envelope := CheckpointEnvelope{Kind: *wire.Kind, Version: *wire.Version, Payload: payload}
	if err := envelope.Validate(); err != nil {
		return CheckpointEnvelope{}, err
	}
	return envelope, nil
}

func DecodeCheckpointEnvelopeCompatible(raw string) (CheckpointEnvelope, bool, error) {
	if envelope, err := DecodeCheckpointEnvelope(raw); err == nil {
		return envelope, false, nil
	}
	legacy, err := decodeCheckpointObject(raw)
	if err != nil {
		return CheckpointEnvelope{}, false, err
	}
	for _, reserved := range []string{"kind", "version", "payload"} {
		if _, exists := legacy[reserved]; exists {
			return CheckpointEnvelope{}, false, fmt.Errorf("malformed checkpoint envelope cannot use legacy compatibility")
		}
	}
	if legacy["category"] != string("stale_remote_config") {
		return CheckpointEnvelope{}, false, fmt.Errorf("legacy compatibility accepts only stale-option checkpoints")
	}
	envelope, err := NewCheckpointEnvelope(CheckpointKindWizardStaleOption, legacy)
	if err != nil {
		return CheckpointEnvelope{}, false, err
	}
	return envelope, true, nil
}

func DecodeWorkerManualCheckpoint(envelope CheckpointEnvelope) (WorkerManualCheckpoint, error) {
	if err := envelope.validateBase(); err != nil {
		return WorkerManualCheckpoint{}, err
	}
	if envelope.Kind != CheckpointKindWorkerManualRequired {
		return WorkerManualCheckpoint{}, fmt.Errorf("checkpoint is not a worker manual checkpoint")
	}
	return decodeWorkerManualPayload(envelope.Payload)
}

func decodeWorkerManualPayload(payload map[string]any) (WorkerManualCheckpoint, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return WorkerManualCheckpoint{}, fmt.Errorf("encode worker manual checkpoint: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var checkpoint WorkerManualCheckpoint
	if err := decoder.Decode(&checkpoint); err != nil {
		return WorkerManualCheckpoint{}, fmt.Errorf("decode worker manual checkpoint: %w", err)
	}
	if err := checkpoint.Validate(); err != nil {
		return WorkerManualCheckpoint{}, err
	}
	return checkpoint, nil
}

func (checkpoint WorkerManualCheckpoint) Validate() error {
	if !checkpointReferencePattern.MatchString(checkpoint.ResumeCheckpoint) {
		return fmt.Errorf("worker manual checkpoint requires a valid resume checkpoint")
	}
	if checkpoint.Field != "" && !checkpointFieldPattern.MatchString(checkpoint.Field) {
		return fmt.Errorf("worker manual checkpoint field is invalid")
	}
	if checkpoint.ReasonCode != "" && !checkpointReasonPattern.MatchString(checkpoint.ReasonCode) {
		return fmt.Errorf("worker manual checkpoint reason code is invalid")
	}
	return nil
}

func decodeCheckpointObject(raw string) (map[string]any, error) {
	if raw == "" || len(raw) > maxCheckpointBytes {
		return nil, fmt.Errorf("checkpoint document is empty or exceeds the size limit")
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	var document map[string]any
	if err := decoder.Decode(&document); err != nil || document == nil || len(document) == 0 {
		return nil, fmt.Errorf("decode legacy checkpoint document")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("legacy checkpoint contains trailing JSON data")
	}
	return document, nil
}

func cloneCheckpointPayload(payload map[string]any) (map[string]any, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode checkpoint payload: %w", err)
	}
	var cloned map[string]any
	if err := json.Unmarshal(encoded, &cloned); err != nil || cloned == nil {
		return nil, fmt.Errorf("clone checkpoint payload")
	}
	return cloned, nil
}

func checkpointPayload(value any) (map[string]any, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("encode checkpoint value: %w", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(encoded, &payload); err != nil || payload == nil {
		return nil, fmt.Errorf("decode checkpoint value")
	}
	return payload, nil
}
