package profiles

type Revision struct {
	ID            string
	ProfileName   string
	SchemaVersion string
	CreatedAt     string
	ConfigJSON    string
	ContentSHA256 string
}

type DefaultPointer struct {
	ProfileName string
	RevisionID  string
	UpdatedAt   string
}

type Snapshot struct {
	RevisionID             string
	ProfileName            string
	StoredSchemaVersion    string
	StoredContentSHA256    string
	EffectiveSchemaVersion string
	EffectiveContentSHA256 string
	ConfigJSON             string
	MigrationSteps         []MigrationStep
}
