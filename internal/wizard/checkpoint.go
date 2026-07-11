package wizard

import (
	"fmt"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type Checkpoint struct {
	Category          workflow.ErrorCategory `json:"category"`
	NodeID            string                 `json:"nodeId"`
	Question          keyconfig.Question     `json:"question"`
	ProfileName       string                 `json:"profileName"`
	ProfileRevisionID string                 `json:"profileRevisionId"`
	SchemaVersion     string                 `json:"schemaVersion"`
	ProfileValues     map[string]any         `json:"profileValues"`
	RunValues         map[string]any         `json:"runValues"`
}

func (checkpoint Checkpoint) validate() error {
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
	return nil
}
