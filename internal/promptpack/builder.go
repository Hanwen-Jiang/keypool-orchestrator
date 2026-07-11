package promptpack

import (
	"encoding/json"
	"fmt"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strings"

	contractsfs "github.com/keypool-orchestrator/keypool-orchestrator/contracts/schemas"
)

const maxEvidenceBytes = 4 * 1024 * 1024

var proposalIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type Builder struct{}

func NewBuilder() *Builder { return &Builder{} }

func (builder *Builder) Build(request ProposalRequest) (PromptPack, error) {
	prepared, err := prepareProposal(request)
	if err != nil {
		return PromptPack{}, err
	}
	template := prepared.template
	request = prepared.request
	pack := PromptPack{
		SchemaVersion:          "v1",
		RequestID:              request.RequestID,
		Task:                   request.Task,
		SubjectID:              request.SubjectID,
		TaskPrompt:             prepared.prompt,
		SchemaNames:            append([]string(nil), template.schemas...),
		FixturePaths:           append([]string(nil), request.FixturePaths...),
		RecommendedMCPSequence: append([]string(nil), template.mcp...),
		TestCommands:           append([]string(nil), template.tests...),
		AcceptanceCriteria:     append([]string(nil), template.acceptance...),
		AllowedArtifactRoots:   append([]string(nil), request.AllowedArtifactRoots...),
		ProposalSchema:         ProposalDraftSchema(),
		Files:                  map[string]string{},
	}
	pack.Files["TASK.md"] = pack.TaskPrompt
	proposalSchemaJSON, err := json.MarshalIndent(pack.ProposalSchema, "", "  ")
	if err != nil {
		return PromptPack{}, fmt.Errorf("encode proposal schema: %w", err)
	}
	pack.Files["proposal-draft.schema.json"] = string(proposalSchemaJSON) + "\n"

	for _, evidence := range prepared.evidence {
		entry := evidence.index
		pack.EvidenceIndex = append(pack.EvidenceIndex, entry)
		encoded, err := json.Marshal(evidence.envelope)
		if err != nil {
			return PromptPack{}, fmt.Errorf("encode evidence %q: %w", entry.ID, err)
		}
		pack.Files[entry.Path] = string(encoded) + "\n"
	}
	indexJSON, err := json.MarshalIndent(pack.EvidenceIndex, "", "  ")
	if err != nil {
		return PromptPack{}, fmt.Errorf("encode evidence index: %w", err)
	}
	pack.Files["evidence/index.json"] = string(indexJSON) + "\n"

	for _, schemaName := range pack.SchemaNames {
		encoded, err := contractsfs.Files.ReadFile("v1/" + schemaName + ".schema.json")
		if err != nil {
			return PromptPack{}, fmt.Errorf("read prompt-pack schema %q: %w", schemaName, err)
		}
		pack.Files["schemas/v1/"+schemaName+".schema.json"] = string(encoded)
	}
	metadata := map[string]any{
		"schemaVersion":          "v1",
		"requestId":              request.RequestID,
		"task":                   request.Task,
		"subjectId":              request.SubjectID,
		"fixturePaths":           pack.FixturePaths,
		"allowedArtifactRoots":   pack.AllowedArtifactRoots,
		"recommendedMcpSequence": pack.RecommendedMCPSequence,
		"testCommands":           pack.TestCommands,
		"acceptanceCriteria":     pack.AcceptanceCriteria,
	}
	metadataJSON, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return PromptPack{}, fmt.Errorf("encode prompt-pack manifest: %w", err)
	}
	pack.Files["prompt-pack.json"] = string(metadataJSON) + "\n"
	return pack, nil
}

func validateProposalRequest(request ProposalRequest) (taskTemplate, error) {
	if request.SchemaVersion != "v1" || !proposalIDPattern.MatchString(request.RequestID) ||
		!proposalIDPattern.MatchString(request.SubjectID) {
		return taskTemplate{}, fmt.Errorf("proposal request requires v1 and valid request/subject IDs")
	}
	template, exists := taskTemplates[request.Task]
	if !exists {
		return taskTemplate{}, fmt.Errorf("unsupported proposal task %q", request.Task)
	}
	if request.Task == TaskNewSite && request.TargetURL == "" {
		return taskTemplate{}, fmt.Errorf("new-site proposal requires a target URL")
	}
	if request.TargetURL != "" {
		parsed, err := url.Parse(request.TargetURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
			parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery ||
			parsed.Fragment != "" {
			return taskTemplate{}, fmt.Errorf("proposal target URL must be an absolute public HTTP URL")
		}
	}
	if len(request.Evidence) == 0 {
		return taskTemplate{}, fmt.Errorf("proposal request requires evidence")
	}
	for _, evidence := range request.Evidence {
		if !proposalIDPattern.MatchString(evidence.ID) || evidence.MediaType == "" ||
			evidence.Content == "" || len(evidence.Content) > maxEvidenceBytes {
			return taskTemplate{}, fmt.Errorf("proposal evidence identity, media type, and bounded content are required")
		}
	}
	if len(request.FixturePaths) == 0 {
		return taskTemplate{}, fmt.Errorf("proposal request requires at least one fixture path")
	}
	seenFixtures := make(map[string]struct{}, len(request.FixturePaths))
	for _, fixturePath := range request.FixturePaths {
		if err := validateCanonicalBundlePath(fixturePath); err != nil {
			return taskTemplate{}, fmt.Errorf("fixture path: %w", err)
		}
		if _, exists := seenFixtures[fixturePath]; exists {
			return taskTemplate{}, fmt.Errorf("duplicate fixture path %q", fixturePath)
		}
		seenFixtures[fixturePath] = struct{}{}
	}
	if len(request.AllowedArtifactRoots) == 0 {
		return taskTemplate{}, fmt.Errorf("proposal request requires allowed artifact roots")
	}
	seenRoots := make(map[string]struct{}, len(request.AllowedArtifactRoots))
	for _, root := range request.AllowedArtifactRoots {
		if err := validateCanonicalBundlePath(root); err != nil {
			return taskTemplate{}, fmt.Errorf("allowed artifact root: %w", err)
		}
		if _, exists := seenRoots[root]; exists {
			return taskTemplate{}, fmt.Errorf("duplicate allowed artifact root %q", root)
		}
		seenRoots[root] = struct{}{}
	}
	return template, nil
}

func sanitizeSource(source string) (string, error) {
	if source == "" || strings.ContainsAny(source, "\x00\r\n") {
		return "", fmt.Errorf("source is empty or contains control characters")
	}
	parsed, err := url.Parse(source)
	if err == nil && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Host != "" {
		if parsed.User != nil {
			return "", fmt.Errorf("source URL cannot contain user info")
		}
		parsed.RawQuery = ""
		parsed.ForceQuery = false
		parsed.Fragment = ""
		return parsed.String(), nil
	}
	if err := validateBundlePath(source); err != nil {
		return "", err
	}
	return path.Clean(source), nil
}

func validateBundlePath(value string) error {
	if value == "" || strings.ContainsAny(value, "\\\x00\r\n") || strings.HasPrefix(value, "/") {
		return fmt.Errorf("path must be a non-empty relative slash path")
	}
	cleaned := path.Clean(value)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") ||
		strings.Contains(cleaned, "/../") {
		return fmt.Errorf("path cannot traverse its bundle root")
	}
	return nil
}

func cleanSlashPath(value string) string { return path.Clean(value) }

func sortedFilePaths(files map[string]string) []string {
	paths := make([]string, 0, len(files))
	for filePath := range files {
		paths = append(paths, filePath)
	}
	sort.Strings(paths)
	return paths
}
