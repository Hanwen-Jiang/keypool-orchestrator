package wizard

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type Checkpoint struct {
	Category          workflow.ErrorCategory   `json:"category"`
	NodeID            string                   `json:"nodeId"`
	Question          keyconfig.Question       `json:"question"`
	ProfileName       string                   `json:"profileName"`
	ProfileRevisionID string                   `json:"profileRevisionId"`
	SchemaVersion     string                   `json:"schemaVersion"`
	ProfileValues     map[string]any           `json:"profileValues"`
	RunValues         map[string]any           `json:"runValues"`
	OptionSnapshot    keyconfig.OptionSnapshot `json:"optionSnapshot"`
}

func (checkpoint Checkpoint) Envelope() (jobs.CheckpointEnvelope, error) {
	if err := checkpoint.Validate(); err != nil {
		return jobs.CheckpointEnvelope{}, err
	}
	encoded, err := json.Marshal(checkpoint)
	if err != nil {
		return jobs.CheckpointEnvelope{}, fmt.Errorf("encode repair checkpoint: %w", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(encoded, &payload); err != nil {
		return jobs.CheckpointEnvelope{}, fmt.Errorf("decode repair checkpoint payload: %w", err)
	}
	envelope, err := jobs.NewCheckpointEnvelope(jobs.CheckpointKindWizardStaleOption, payload)
	if err != nil {
		return jobs.CheckpointEnvelope{}, fmt.Errorf("wrap repair checkpoint: %w", err)
	}
	return envelope, nil
}

func DecodeCheckpoint(raw string) (Checkpoint, error) {
	envelope, _, err := jobs.DecodeCheckpointEnvelopeCompatible(raw)
	if err != nil {
		return Checkpoint{}, fmt.Errorf("decode repair checkpoint envelope: %w", err)
	}
	if envelope.Kind != jobs.CheckpointKindWizardStaleOption {
		return Checkpoint{}, fmt.Errorf("checkpoint is not a wizard stale-option checkpoint")
	}
	return DecodeCheckpointPayload(envelope.Payload)
}

func DecodeCheckpointPayload(payload map[string]any) (Checkpoint, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return Checkpoint{}, fmt.Errorf("encode repair checkpoint payload: %w", err)
	}
	decoder := json.NewDecoder(strings.NewReader(string(encoded)))
	decoder.DisallowUnknownFields()
	var checkpoint Checkpoint
	if err := decoder.Decode(&checkpoint); err != nil {
		return Checkpoint{}, fmt.Errorf("decode repair checkpoint: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return Checkpoint{}, fmt.Errorf("repair checkpoint contains trailing JSON data")
	}
	if err := checkpoint.Validate(); err != nil {
		return Checkpoint{}, err
	}
	return checkpoint, nil
}

func (checkpoint Checkpoint) Validate() error {
	if checkpoint.Category != workflow.ErrorStaleRemoteConfig {
		return fmt.Errorf("repair checkpoint must use stale_remote_config")
	}
	if checkpoint.NodeID == "" || checkpoint.NodeID != checkpoint.Question.ID {
		return fmt.Errorf("repair checkpoint node must match its question")
	}
	if checkpoint.Question.OptionSource == "" {
		return fmt.Errorf("repair checkpoint question requires a remote option source")
	}
	if checkpoint.ProfileName == "" || checkpoint.ProfileRevisionID == "" || checkpoint.SchemaVersion == "" {
		return fmt.Errorf("repair checkpoint requires profile identity and schema version")
	}
	if checkpoint.ProfileValues == nil || checkpoint.RunValues == nil {
		return fmt.Errorf("repair checkpoint requires profile and run values")
	}
	if err := profiles.ValidatePersistentConfig(checkpoint.ProfileValues); err != nil {
		return fmt.Errorf("validate checkpoint profile values: %w", err)
	}
	if err := profiles.ValidatePersistentConfig(checkpoint.RunValues); err != nil {
		return fmt.Errorf("validate checkpoint run values: %w", err)
	}
	if err := keyconfig.ValidateOptionSnapshot(
		checkpoint.OptionSnapshot,
		checkpoint.Question.OptionSource,
	); err != nil {
		return err
	}
	selectionErr := keyconfig.ValidateOptionSelection(
		checkpoint.RunValues,
		checkpoint.Question,
		checkpoint.OptionSnapshot,
	)
	if !errors.Is(selectionErr, keyconfig.ErrOptionUnavailable) {
		if selectionErr != nil {
			return selectionErr
		}
		return fmt.Errorf("repair checkpoint selection is not stale")
	}
	return nil
}

func (checkpoint Checkpoint) validate() error {
	return checkpoint.Validate()
}
