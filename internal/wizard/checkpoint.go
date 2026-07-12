package wizard

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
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

func DecodeCheckpoint(raw string) (Checkpoint, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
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
