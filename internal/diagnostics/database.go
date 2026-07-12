package diagnostics

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	keydatabase "github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

const (
	defaultMaxDiagnosticConfigBytes int64 = 4 * 1024 * 1024
	defaultMaxDiagnosticEvents            = 10_000
	defaultMaxDiagnosticArtifacts         = 10_000
	diagnosticWorkerProtocolVersion       = "keypool.worker/v1"
)

type DatabaseServiceOptions struct {
	Now            func() time.Time
	Redactor       secrets.Redactor
	MaxConfigBytes int64
	MaxEvents      int
	MaxArtifacts   int
}

type DatabaseService struct {
	database       *sql.DB
	builder        *Builder
	maxConfigBytes int64
	maxEvents      int
	maxArtifacts   int
}

type DatabaseBuildInput struct {
	RunID       string
	AttemptID   string
	Destination string
}

type databaseProjection struct {
	profileRevisionID   string
	jobState            string
	storedSchemaVersion string
	effectiveSchema     string
	workerID            string
	workerVersion       string
	config              map[string]any
	events              []contracts.JobEvent
	artifacts           []ArtifactMetadata
}

func NewDatabaseService(
	databaseHandle *sql.DB,
	options DatabaseServiceOptions,
) (*DatabaseService, error) {
	if databaseHandle == nil {
		return nil, fmt.Errorf("diagnostic database is required")
	}
	maxConfigBytes := options.MaxConfigBytes
	if maxConfigBytes <= 0 || maxConfigBytes > defaultMaxDiagnosticConfigBytes {
		maxConfigBytes = defaultMaxDiagnosticConfigBytes
	}
	maxEvents := options.MaxEvents
	if maxEvents <= 0 || maxEvents > defaultMaxDiagnosticEvents {
		maxEvents = defaultMaxDiagnosticEvents
	}
	maxArtifacts := options.MaxArtifacts
	if maxArtifacts <= 0 || maxArtifacts > defaultMaxDiagnosticArtifacts {
		maxArtifacts = defaultMaxDiagnosticArtifacts
	}
	return &DatabaseService{
		database: databaseHandle,
		builder: NewBuilder(BuilderOptions{
			Now: options.Now, Redactor: options.Redactor,
		}),
		maxConfigBytes: maxConfigBytes,
		maxEvents:      maxEvents,
		maxArtifacts:   maxArtifacts,
	}, nil
}

func (service *DatabaseService) Build(
	ctx context.Context,
	input DatabaseBuildInput,
) (Bundle, error) {
	if service == nil || service.database == nil || service.builder == nil {
		return Bundle{}, fmt.Errorf("diagnostic database service is required")
	}
	if strings.TrimSpace(input.RunID) == "" || input.RunID != strings.TrimSpace(input.RunID) ||
		strings.TrimSpace(input.AttemptID) == "" || input.AttemptID != strings.TrimSpace(input.AttemptID) ||
		strings.TrimSpace(input.Destination) == "" {
		return Bundle{}, fmt.Errorf("diagnostic run ID, attempt ID, and destination are required")
	}
	var projection databaseProjection
	err := keydatabase.WithTx(ctx, service.database, func(transaction keydatabase.Tx) error {
		loaded, err := service.loadMetadata(ctx, transaction, input.RunID, input.AttemptID)
		if err != nil {
			return err
		}
		loaded.events, err = service.loadEvents(ctx, transaction, input.RunID, input.AttemptID)
		if err != nil {
			return err
		}
		loaded.artifacts, err = service.loadArtifacts(ctx, transaction, input.RunID, input.AttemptID)
		if err != nil {
			return err
		}
		projection = loaded
		return nil
	})
	if err != nil {
		return Bundle{}, err
	}
	if err := ctx.Err(); err != nil {
		return Bundle{}, err
	}
	schemaVersions := map[string]string{
		"profileStored":    projection.storedSchemaVersion,
		"profileEffective": projection.effectiveSchema,
	}
	manifest := contracts.WorkerManifest{
		WorkerID:         projection.workerID,
		WorkerVersion:    projection.workerVersion,
		ProtocolVersions: []string{},
		Capabilities:     []contracts.WorkerCapability{},
		TaskSchemas:      map[string]contracts.TaskSchema{},
	}
	if projection.workerID != "" {
		schemaVersions["workerProtocol"] = diagnosticWorkerProtocolVersion
		manifest.ProtocolVersions = []string{diagnosticWorkerProtocolVersion}
	}
	return service.builder.Build(input.Destination, Input{
		SchemaVersions:    schemaVersions,
		JobID:             input.RunID,
		AttemptID:         input.AttemptID,
		ProfileRevisionID: projection.profileRevisionID,
		JobState:          projection.jobState,
		Manifest:          manifest,
		Config:            projection.config,
		Events:            projection.events,
		Artifacts:         projection.artifacts,
	})
}

func (service *DatabaseService) loadMetadata(
	ctx context.Context,
	queryer diagnosticQueryer,
	runID string,
	attemptID string,
) (databaseProjection, error) {
	var projection databaseProjection
	var configPrefix []byte
	var configBytes int64
	var effectiveSchema, workerID, workerVersion sql.NullString
	err := queryer.QueryRowContext(ctx, `
		SELECT job.profile_revision_id,
		       job.state,
		       profile.schema_version,
		       job.effective_schema_version,
		       substr(CAST(job.resolved_config_json AS BLOB), 1, ?),
		       length(CAST(job.resolved_config_json AS BLOB)),
		       attempt.worker_id,
		       attempt.worker_version
		FROM jobs AS job
		JOIN attempts AS attempt
		  ON attempt.job_id = job.id
		 AND attempt.id = ?
		JOIN profile_revisions AS profile
		  ON profile.id = job.profile_revision_id
		WHERE job.id = ?`,
		service.maxConfigBytes+1,
		attemptID,
		runID,
	).Scan(
		&projection.profileRevisionID,
		&projection.jobState,
		&projection.storedSchemaVersion,
		&effectiveSchema,
		&configPrefix,
		&configBytes,
		&workerID,
		&workerVersion,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return databaseProjection{}, fmt.Errorf("diagnostic attempt does not belong to the requested run")
	}
	if err != nil {
		return databaseProjection{}, fmt.Errorf("load diagnostic run attempt: %w", err)
	}
	if configBytes > service.maxConfigBytes {
		return databaseProjection{}, fmt.Errorf("diagnostic resolved config exceeds the size limit")
	}
	config, err := decodeDiagnosticConfig(configPrefix)
	if err != nil {
		return databaseProjection{}, err
	}
	projection.config = config
	projection.effectiveSchema = effectiveSchema.String
	if projection.effectiveSchema == "" {
		projection.effectiveSchema = projection.storedSchemaVersion
	}
	projection.workerID = workerID.String
	projection.workerVersion = workerVersion.String
	return projection, nil
}

func (service *DatabaseService) loadEvents(
	ctx context.Context,
	queryer diagnosticQueryer,
	runID string,
	attemptID string,
) ([]contracts.JobEvent, error) {
	rows, err := queryer.QueryContext(ctx, `
		SELECT sequence, stage, timestamp, severity, category
		FROM events
		WHERE job_id = ? AND attempt_id = ?
		ORDER BY sequence
		LIMIT ?`, runID, attemptID, service.maxEvents+1)
	if err != nil {
		return nil, fmt.Errorf("load diagnostic events: %w", err)
	}
	defer rows.Close()
	events := make([]contracts.JobEvent, 0, service.maxEvents)
	for rows.Next() {
		var event contracts.JobEvent
		var timestamp string
		var category sql.NullString
		if err := rows.Scan(
			&event.Sequence, &event.Stage, &timestamp, &event.Severity, &category,
		); err != nil {
			return nil, fmt.Errorf("scan diagnostic event metadata: %w", err)
		}
		if len(events) == service.maxEvents {
			return nil, fmt.Errorf("diagnostic event count exceeds the limit")
		}
		parsed, err := time.Parse(time.RFC3339Nano, timestamp)
		if err != nil {
			return nil, fmt.Errorf("parse diagnostic event timestamp: %w", err)
		}
		event.SchemaVersion = "v1"
		event.JobID = runID
		event.AttemptID = attemptID
		event.Timestamp = parsed
		event.Category = category.String
		event.Artifacts = []contracts.ArtifactRef{}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate diagnostic events: %w", err)
	}
	return events, nil
}

func (service *DatabaseService) loadArtifacts(
	ctx context.Context,
	queryer diagnosticQueryer,
	runID string,
	attemptID string,
) ([]ArtifactMetadata, error) {
	rows, err := queryer.QueryContext(ctx, `
		SELECT kind, content_sha256, relative_path, size_bytes, sensitive
		FROM artifacts
		WHERE job_id = ? AND attempt_id = ?
		ORDER BY created_at, id
		LIMIT ?`, runID, attemptID, service.maxArtifacts+1)
	if err != nil {
		return nil, fmt.Errorf("load diagnostic artifacts: %w", err)
	}
	defer rows.Close()
	artifacts := make([]ArtifactMetadata, 0, service.maxArtifacts)
	for rows.Next() {
		var artifact ArtifactMetadata
		var sensitive int
		if err := rows.Scan(
			&artifact.Kind,
			&artifact.SHA256,
			&artifact.Path,
			&artifact.SizeBytes,
			&sensitive,
		); err != nil {
			return nil, fmt.Errorf("scan diagnostic artifact metadata: %w", err)
		}
		if len(artifacts) == service.maxArtifacts {
			return nil, fmt.Errorf("diagnostic artifact count exceeds the limit")
		}
		artifact.Sensitive = sensitive != 0
		artifacts = append(artifacts, artifact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate diagnostic artifacts: %w", err)
	}
	return artifacts, nil
}

func decodeDiagnosticConfig(encoded []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var config map[string]any
	if err := decoder.Decode(&config); err != nil {
		return nil, fmt.Errorf("decode diagnostic resolved config: %w", err)
	}
	if config == nil {
		return nil, fmt.Errorf("diagnostic resolved config must be a JSON object")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("diagnostic resolved config contains trailing data")
	}
	return config, nil
}

type diagnosticQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}
