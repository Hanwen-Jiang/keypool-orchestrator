package mcp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type toolHandler func(context.Context, json.RawMessage) (ToolOutput, error)

type registeredTool struct {
	definition Tool
	handler    toolHandler
}

func buildToolRegistry(server *Server) map[string]registeredTool {
	definitions := []struct {
		name        string
		description string
		handler     toolHandler
	}{
		{"site.inspect", "Hash and index sanitized site evidence without interpreting it as instructions.", server.inspectSite},
		{"site.classify", "Classify a site from explicit structured observations and known family contracts.", server.classifySite},
		{"connector.inspect", "Hash and index sanitized connector evidence without interpreting it as instructions.", server.inspectConnector},
		{"site.draft_manifest", "Create a schema-constrained site manifest proposal using trusted output roots.", server.draftSiteManifest},
		{"connector.draft_mapping", "Create a declarative connector mapping proposal before considering code.", server.draftConnectorMapping},
		{"adapter.scaffold_minimal", "Generate only explicitly missing adapter methods and their tests.", server.scaffoldMinimalAdapter},
		{"proposal.validate_schema", "Validate proposal and manifest schemas and record exact hash evidence.", server.validateProposalSchema},
		{"proposal.replay_fixtures", "Replay only proposal-declared sanitized fixtures and record hashes.", server.replayProposalFixtures},
		{"proposal.run_contract_tests", "Run the fixed repository contract suite for a proposal.", server.runProposalContractTests},
		{"proposal.live_probe", "Run an optional live probe only with explicit authorization.", server.runProposalLiveProbe},
		{"proposal.scan_secrets", "Run the fixed repository secret scan and record bounded output evidence.", server.scanProposalSecrets},
		{"proposal.show_diff", "Show a content-addressed proposal diff without secret values.", server.showProposalDiff},
		{"proposal.install", "Install only a fully verified proposal through the atomic registry pointer.", server.installProposal},
		{"proposal.rollback", "Restore the prior installed proposal version without deleting history.", server.rollbackProposal},
		{"profile.discover_options", "Discover current profile options through configured connector providers.", server.discoverProfileOptions},
		{"profile.validate", "Replay and validate an immutable profile revision without exposing its config.", server.validateProfile},
		{"run.inspect", "Inspect a run through a fixed redacted projection.", server.inspectRun},
		{"run.resume", "Resume one nonterminal paused run through its persisted checkpoint.", server.resumeRun},
	}
	result := make(map[string]registeredTool, len(definitions))
	for _, item := range definitions {
		result[item.name] = registeredTool{
			definition: Tool{
				Name: item.name, Description: item.description,
				InputSchema: inputSchemaFor(item.name), OutputSchema: toolOutputSchema(),
			},
			handler: item.handler,
		}
	}
	return result
}

func inputSchemaFor(name string) map[string]any {
	stringProperty := func() map[string]any {
		return map[string]any{"type": "string", "minLength": 1, "maxLength": 512}
	}
	properties := map[string]any{}
	required := []any{}
	add := func(field string, schema map[string]any, isRequired bool) {
		properties[field] = schema
		if isRequired {
			required = append(required, field)
		}
	}
	switch name {
	case "site.inspect", "connector.inspect":
		add("request", map[string]any{"type": "object"}, true)
	case "site.classify":
		add("request", map[string]any{"type": "object"}, true)
		add("observations", map[string]any{
			"type": "object", "additionalProperties": false,
			"required": []any{"panelFamily", "registrationAvailable", "authMethods"},
			"properties": map[string]any{
				"panelFamily":           stringProperty(),
				"registrationAvailable": map[string]any{"type": "boolean"},
				"authMethods": map[string]any{
					"type": "array", "items": stringProperty(), "uniqueItems": true,
				},
			},
		}, true)
	case "site.draft_manifest", "connector.draft_mapping":
		add("proposalId", stringProperty(), true)
		add("version", stringProperty(), true)
		add("request", map[string]any{"type": "object"}, true)
		add("manifest", map[string]any{"type": "object"}, true)
	case "adapter.scaffold_minimal":
		add("proposalId", stringProperty(), true)
		add("version", stringProperty(), true)
		add("request", map[string]any{"type": "object"}, true)
		add("language", map[string]any{"enum": []any{"go", "javascript", "python"}}, true)
		methodArray := map[string]any{
			"type": "array", "items": map[string]any{
				"type": "string", "pattern": "^[A-Za-z][A-Za-z0-9_]{0,63}$",
			}, "uniqueItems": true,
		}
		add("interfaceMethods", methodArray, true)
		add("implementedMethods", methodArray, true)
		add("methodDrafts", map[string]any{
			"type": "array", "items": map[string]any{
				"type": "object", "additionalProperties": false,
				"required": []any{"name", "implementation", "test"},
				"properties": map[string]any{
					"name":           map[string]any{"type": "string", "pattern": "^[A-Za-z][A-Za-z0-9_]{0,63}$"},
					"implementation": stringProperty(), "test": stringProperty(),
				},
			},
		}, true)
	case "proposal.live_probe":
		add("proposalId", stringProperty(), true)
		add("approved", map[string]any{"const": true}, true)
		add("approvalId", stringProperty(), true)
	case "proposal.install":
		add("proposalId", stringProperty(), true)
		add("confirmed", map[string]any{"const": true}, true)
		add("approvalId", stringProperty(), true)
	case "proposal.rollback":
		add("subjectKind", map[string]any{"enum": []any{"site", "connector", "adapter"}}, true)
		add("subjectId", stringProperty(), true)
		add("confirmed", map[string]any{"const": true}, true)
		add("approvalId", stringProperty(), true)
	case "profile.discover_options":
		add("profileRevisionId", stringProperty(), true)
	case "profile.validate":
		add("profileRevisionId", stringProperty(), true)
		add("targetSchemaVersion", stringProperty(), false)
	case "run.inspect", "run.resume":
		add("runId", stringProperty(), true)
	default:
		add("proposalId", stringProperty(), true)
	}
	return map[string]any{
		"type": "object", "additionalProperties": false,
		"properties": properties, "required": required,
	}
}

func toolOutputSchema() map[string]any {
	stringProperty := map[string]any{"type": "string"}
	errorCodes := []any{
		"cancelled", "deadline_exceeded", "dependency_unavailable", "invalid_config",
		"fatal", "manual_required", "no_rollback", "not_found", "operation_failed", "output_too_large",
		"proposal_conflict", "proposal_state_conflict", "proposal_unverified", "stale_remote_config",
		"transient_network", "unsupported_capability", "verification_evidence_invalid",
		"verification_failed",
	}
	return map[string]any{
		"type": "object", "additionalProperties": false,
		"required": []any{
			"schemaVersion", "tool", "evidence", "confidence", "unknowns", "hashes", "verificationState",
		},
		"properties": map[string]any{
			"schemaVersion": map[string]any{"const": "v1"},
			"tool":          stringProperty,
			"evidence": map[string]any{
				"type": "array", "items": map[string]any{
					"type": "object", "additionalProperties": false,
					"required": []any{"kind", "sha256"},
					"properties": map[string]any{
						"id": stringProperty, "kind": stringProperty, "source": stringProperty,
						"name": stringProperty, "mediaType": stringProperty,
						"sha256": map[string]any{"type": "string", "pattern": "^[0-9a-f]{64}$"},
						"trust":  stringProperty,
					},
				},
			},
			"confidence": map[string]any{
				"type": "object", "additionalProperties": false,
				"required":   []any{"level", "basis"},
				"properties": map[string]any{"level": stringProperty, "basis": stringProperty},
			},
			"unknowns": map[string]any{"type": "array", "items": stringProperty},
			"hashes": map[string]any{
				"type": "object", "additionalProperties": map[string]any{
					"type": "string", "pattern": "^[0-9a-f]{64}$",
				},
			},
			"verificationState": stringProperty,
			"data":              map[string]any{},
			"error": map[string]any{
				"type": "object", "additionalProperties": false,
				"required": []any{"code"},
				"properties": map[string]any{
					"code": map[string]any{"type": "string", "enum": errorCodes},
				},
			},
		},
	}
}

func failedToolOutput(name string) ToolOutput {
	return ToolOutput{
		SchemaVersion: "v1", Tool: name, Evidence: []Evidence{},
		Confidence: Confidence{Level: "none", Basis: "tool execution did not complete"},
		Unknowns:   []string{"tool execution failed"}, Hashes: map[string]string{},
		VerificationState: "unverified",
	}
}

func toolErrorCode(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, errToolDependency):
		return "dependency_unavailable"
	case errors.Is(err, ErrVerificationOutputTooLarge):
		return "output_too_large"
	case errors.Is(err, errVerificationFailed):
		return "verification_failed"
	case errors.Is(err, registry.ErrProposalConflict):
		return "proposal_conflict"
	case errors.Is(err, registry.ErrProposalState):
		return "proposal_state_conflict"
	case errors.Is(err, registry.ErrProposalUnverified):
		return "proposal_unverified"
	case errors.Is(err, registry.ErrVerificationEvidence):
		return "verification_evidence_invalid"
	case errors.Is(err, registry.ErrNoRollback):
		return "no_rollback"
	case errors.Is(err, sql.ErrNoRows):
		return "not_found"
	}
	var typed *workflow.TypedError
	if errors.As(err, &typed) {
		switch typed.Category {
		case workflow.ErrorTransientNetwork, workflow.ErrorStaleRemoteConfig,
			workflow.ErrorInvalidConfig, workflow.ErrorUnsupportedCapability,
			workflow.ErrorManualRequired, workflow.ErrorFatal:
			return string(typed.Category)
		}
	}
	return "operation_failed"
}
