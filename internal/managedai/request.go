package managedai

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

const maxRequestDocumentBytes = 4 * 1024 * 1024

var (
	managedIDPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	managedVersionPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$`)
)

type ProposalSpecification struct {
	ProposalID  string
	SubjectKind registry.SubjectKind
	Version     string
	Request     promptpack.ProposalRequest
}

type requestDocument struct {
	SchemaVersion string                  `json:"schemaVersion"`
	ProposalID    string                  `json:"proposalId"`
	SubjectKind   registry.SubjectKind    `json:"subjectKind"`
	Version       string                  `json:"version"`
	Request       proposalRequestDocument `json:"request"`
}

type proposalRequestDocument struct {
	SchemaVersion string                    `json:"schemaVersion"`
	RequestID     string                    `json:"requestId"`
	Task          promptpack.TaskKind       `json:"task"`
	SubjectID     string                    `json:"subjectId"`
	TargetURL     string                    `json:"targetUrl,omitempty"`
	Evidence      []promptpack.EvidenceItem `json:"evidence"`
	FixturePaths  []string                  `json:"fixturePaths"`
}

func ParseRequestDocument(encoded []byte) (ProposalSpecification, error) {
	if len(encoded) == 0 || len(encoded) > maxRequestDocumentBytes {
		return ProposalSpecification{}, fmt.Errorf("managed proposal request must be one bounded JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var document requestDocument
	if err := decoder.Decode(&document); err != nil {
		return ProposalSpecification{}, fmt.Errorf("decode managed proposal request: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return ProposalSpecification{}, fmt.Errorf("managed proposal request contains trailing data")
	}
	if document.SchemaVersion != "v1" || !managedIDPattern.MatchString(document.ProposalID) ||
		!document.SubjectKind.Valid() || !managedVersionPattern.MatchString(document.Version) ||
		strings.TrimSpace(document.Version) != document.Version {
		return ProposalSpecification{}, fmt.Errorf("managed proposal identity, subject kind, and version are invalid")
	}
	artifactClass := ""
	switch document.SubjectKind {
	case registry.SubjectKindSite:
		artifactClass = "sites"
	case registry.SubjectKindConnector:
		artifactClass = "connectors"
	case registry.SubjectKindAdapter:
		artifactClass = "adapters"
	default:
		return ProposalSpecification{}, fmt.Errorf("managed proposal subject kind is unsupported")
	}
	request := promptpack.ProposalRequest{
		SchemaVersion: document.Request.SchemaVersion,
		RequestID:     document.Request.RequestID,
		Task:          document.Request.Task,
		SubjectID:     document.Request.SubjectID,
		TargetURL:     document.Request.TargetURL,
		Evidence:      append([]promptpack.EvidenceItem(nil), document.Request.Evidence...),
		FixturePaths:  append([]string(nil), document.Request.FixturePaths...),
		AllowedArtifactRoots: []string{
			"registry/" + artifactClass + "/" + document.Request.SubjectID + "/" + document.Version,
		},
	}
	if _, err := promptpack.BuildManagedRequest(request, 0); err != nil {
		return ProposalSpecification{}, fmt.Errorf("validate managed proposal request: %w", err)
	}
	return ProposalSpecification{
		ProposalID: document.ProposalID, SubjectKind: document.SubjectKind,
		Version: document.Version, Request: request,
	}, nil
}
