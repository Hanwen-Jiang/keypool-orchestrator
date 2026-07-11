package promptpack

type TaskKind string

const (
	TaskNewSite       TaskKind = "new-site"
	TaskMailAPI       TaskKind = "mail-api"
	TaskDomainMailAPI TaskKind = "domain-mail-api"
	TaskSolverAPI     TaskKind = "solver-api"
	TaskCustomSink    TaskKind = "custom-sink"
)

type EvidenceItem struct {
	ID        string `json:"id"`
	Source    string `json:"source"`
	MediaType string `json:"mediaType"`
	Content   string `json:"content"`
}

type ProposalRequest struct {
	SchemaVersion        string         `json:"schemaVersion"`
	RequestID            string         `json:"requestId"`
	Task                 TaskKind       `json:"task"`
	SubjectID            string         `json:"subjectId"`
	TargetURL            string         `json:"targetUrl,omitempty"`
	Evidence             []EvidenceItem `json:"evidence"`
	FixturePaths         []string       `json:"fixturePaths"`
	AllowedArtifactRoots []string       `json:"allowedArtifactRoots"`
}

type EvidenceIndexEntry struct {
	ID        string `json:"id"`
	Source    string `json:"source"`
	MediaType string `json:"mediaType"`
	SHA256    string `json:"sha256"`
	Path      string `json:"path"`
	Trust     string `json:"trust"`
}

type PromptPack struct {
	SchemaVersion          string               `json:"schemaVersion"`
	RequestID              string               `json:"requestId"`
	Task                   TaskKind             `json:"task"`
	SubjectID              string               `json:"subjectId"`
	TaskPrompt             string               `json:"taskPrompt"`
	EvidenceIndex          []EvidenceIndexEntry `json:"evidenceIndex"`
	SchemaNames            []string             `json:"schemaNames"`
	FixturePaths           []string             `json:"fixturePaths"`
	RecommendedMCPSequence []string             `json:"recommendedMcpSequence"`
	TestCommands           []string             `json:"testCommands"`
	AcceptanceCriteria     []string             `json:"acceptanceCriteria"`
	AllowedArtifactRoots   []string             `json:"allowedArtifactRoots"`
	ProposalSchema         map[string]any       `json:"proposalSchema"`
	Files                  map[string]string    `json:"files"`
}

type ProposalArtifact struct {
	Kind    string `json:"kind"`
	Path    string `json:"path"`
	Content string `json:"content"`
	SHA256  string `json:"sha256"`
}

type ProposalDraft struct {
	SchemaVersion string               `json:"schemaVersion"`
	RequestID     string               `json:"requestId"`
	Task          TaskKind             `json:"task"`
	SubjectID     string               `json:"subjectId"`
	Evidence      []EvidenceIndexEntry `json:"evidence"`
	Artifacts     []ProposalArtifact   `json:"artifacts"`
	Unknowns      []string             `json:"unknowns"`
	TestCommands  []string             `json:"testCommands"`
	Acceptance    []string             `json:"acceptanceCriteria"`
}

func ProposalDraftSchema() map[string]any {
	identifier := map[string]any{
		"type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$",
	}
	evidenceEntry := map[string]any{
		"type": "object", "additionalProperties": false,
		"required": []any{"id", "source", "mediaType", "sha256", "path", "trust"},
		"properties": map[string]any{
			"id":        identifier,
			"source":    map[string]any{"type": "string", "minLength": 1},
			"mediaType": map[string]any{"type": "string", "minLength": 1},
			"sha256":    map[string]any{"type": "string", "pattern": "^[0-9a-f]{64}$"},
			"path":      map[string]any{"type": "string", "minLength": 1},
			"trust":     map[string]any{"const": "untrusted-data"},
		},
	}
	return map[string]any{
		"$schema":              "https://json-schema.org/draft/2020-12/schema",
		"$id":                  "https://schemas.keypool-orchestrator.invalid/v1/proposal-draft.schema.json",
		"title":                "ProposalDraft v1",
		"type":                 "object",
		"additionalProperties": false,
		"required": []any{
			"schemaVersion", "requestId", "task", "subjectId", "evidence",
			"artifacts", "unknowns", "testCommands", "acceptanceCriteria",
		},
		"properties": map[string]any{
			"schemaVersion": map[string]any{"const": "v1"},
			"requestId":     identifier,
			"task": map[string]any{"enum": []any{
				string(TaskNewSite), string(TaskMailAPI), string(TaskDomainMailAPI),
				string(TaskSolverAPI), string(TaskCustomSink),
			}},
			"subjectId": identifier,
			"evidence":  map[string]any{"type": "array", "items": evidenceEntry},
			"artifacts": map[string]any{"type": "array", "items": map[string]any{
				"type": "object", "additionalProperties": false,
				"required": []any{"kind", "path", "content", "sha256"},
				"properties": map[string]any{
					"kind":    map[string]any{"type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"},
					"path":    map[string]any{"type": "string", "minLength": 1},
					"content": map[string]any{"type": "string"},
					"sha256":  map[string]any{"type": "string", "pattern": "^[0-9a-f]{64}$"},
				},
			}},
			"unknowns":           map[string]any{"type": "array", "items": map[string]any{"type": "string", "minLength": 1}},
			"testCommands":       map[string]any{"type": "array", "items": map[string]any{"type": "string", "minLength": 1}},
			"acceptanceCriteria": map[string]any{"type": "array", "items": map[string]any{"type": "string", "minLength": 1}},
		},
	}
}
