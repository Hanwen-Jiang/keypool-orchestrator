package importer

import "github.com/keypool-orchestrator/keypool-orchestrator/internal/credentials"

type Report struct {
	InputCount               int      `json:"inputCount"`
	ImportedCount            int      `json:"importedCount"`
	DuplicateSourceCount     int      `json:"duplicateSourceCount"`
	DuplicateCredentialCount int      `json:"duplicateCredentialCount"`
	RejectedRecordCount      int      `json:"rejectedRecordCount"`
	RecordHashes             []string `json:"recordHashes"`
	RejectedFields           []string `json:"rejectedFields"`
}

type Result struct {
	Credentials []credentials.NormalizedCredential
	Report      Report
}
