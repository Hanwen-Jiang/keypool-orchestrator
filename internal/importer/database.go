package importer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/credentials"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/sinks"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const maxDatabaseImportSources = 256

type DatabaseServiceOptions struct {
	Now func() time.Time
}

type DatabaseService struct {
	database *sql.DB
	outbox   *sinks.Outbox
	now      func() time.Time
}

type DatabaseImportInput struct {
	SourcePaths       []string
	ProfileRevisionID string
	SiteVersion       string
	SecretDirectory   string
	SinkID            string
	Mapping           map[string]any
}

type DatabaseImportResult struct {
	Report                Report `json:"report"`
	QueuedCredentialCount int    `json:"queuedCredentialCount"`
	QueuedDeliveryCount   int    `json:"queuedDeliveryCount"`
}

func NewDatabaseService(
	databaseHandle *sql.DB,
	options DatabaseServiceOptions,
) (*DatabaseService, error) {
	if databaseHandle == nil {
		return nil, fmt.Errorf("legacy import database is required")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &DatabaseService{
		database: databaseHandle,
		outbox:   sinks.NewOutbox(databaseHandle, sinks.OutboxOptions{Now: now}),
		now:      now,
	}, nil
}

func (service *DatabaseService) Execute(
	ctx context.Context,
	input DatabaseImportInput,
) (DatabaseImportResult, error) {
	if service == nil || service.database == nil || service.outbox == nil {
		return DatabaseImportResult{}, fmt.Errorf("legacy import database service is required")
	}
	if err := validateDatabaseImportInput(input); err != nil {
		return DatabaseImportResult{}, err
	}
	mapping, err := cloneImportMapping(input.Mapping)
	if err != nil {
		return DatabaseImportResult{}, err
	}
	revision, profile, err := service.loadProfile(ctx, input.ProfileRevisionID)
	if err != nil {
		return DatabaseImportResult{}, err
	}
	protocol, err := profileProtocol(profile)
	if err != nil {
		return DatabaseImportResult{}, err
	}
	selectedSites, err := selectedProfileIDs(profile, "sites")
	if err != nil {
		return DatabaseImportResult{}, err
	}
	selectedSinks, err := selectedProfileIDs(profile, "sinks")
	if err != nil {
		return DatabaseImportResult{}, err
	}
	if _, selected := selectedSinks[input.SinkID]; !selected {
		return DatabaseImportResult{}, fmt.Errorf("legacy import sink is not selected by the profile revision")
	}
	if err := service.validateInstalledSink(ctx, input.SinkID); err != nil {
		return DatabaseImportResult{}, err
	}
	knownSources, err := service.loadKnownValues(ctx, `
		SELECT source_sha256 FROM legacy_import_records ORDER BY source_sha256`)
	if err != nil {
		return DatabaseImportResult{}, err
	}
	knownCredentials, err := service.loadKnownValues(ctx, `
		SELECT dedupe_key FROM credentials ORDER BY dedupe_key`)
	if err != nil {
		return DatabaseImportResult{}, err
	}
	legacy, err := New(Options{
		SecretDirectory:           input.SecretDirectory,
		ProfileRevisionID:         revision.ID,
		SiteVersion:               input.SiteVersion,
		KnownSourceFingerprints:   knownSources,
		KnownCredentialDedupeKeys: knownCredentials,
		Now:                       service.now,
	})
	if err != nil {
		return DatabaseImportResult{}, err
	}
	imported, err := legacy.Import(ctx, input.SourcePaths)
	if err != nil {
		return DatabaseImportResult{}, err
	}
	batch := make([]sinks.EnqueueBatchInput, 0, len(imported.Credentials))
	for index, normalized := range imported.Credentials {
		if err := service.validateNormalizedCredential(
			ctx, normalized, revision.ID, protocol, input.SiteVersion, selectedSites,
		); err != nil {
			return DatabaseImportResult{}, fmt.Errorf("validate imported credential %d: %w", index, err)
		}
		record, err := sinks.CredentialRecordFromNormalized(normalized)
		if err != nil {
			return DatabaseImportResult{}, fmt.Errorf("convert imported credential %d: %w", index, err)
		}
		record.SourceJobID = ""
		record.SourceAttemptID = ""
		deliveryKey, err := workflow.DeliveryIdempotencyKey(workflow.DeliveryIdentity{
			CredentialID: record.ID,
			SinkID:       input.SinkID,
			Mapping:      mapping,
		})
		if err != nil {
			return DatabaseImportResult{}, fmt.Errorf("derive imported delivery identity: %w", err)
		}
		batch = append(batch, sinks.EnqueueBatchInput{
			Credential: record,
			Deliveries: []sinks.DeliveryInput{{
				ID:             "delivery-" + deliveryKey[:32],
				SinkID:         input.SinkID,
				Mapping:        mapping,
				IdempotencyKey: deliveryKey,
			}},
		})
	}
	processedAt := service.now().UTC().Format(time.RFC3339Nano)
	_, deliveryBatches, err := service.outbox.EnqueueBatchWith(
		ctx,
		batch,
		func(transaction database.Tx) error {
			for _, fingerprint := range imported.Report.RecordHashes {
				if _, err := transaction.ExecContext(ctx, `
					INSERT INTO legacy_import_records(source_sha256, profile_revision_id, processed_at)
					VALUES (?, ?, ?)
					ON CONFLICT(source_sha256) DO NOTHING`,
					fingerprint, revision.ID, processedAt,
				); err != nil {
					return fmt.Errorf("record legacy import fingerprint: %w", err)
				}
			}
			return nil
		},
	)
	if err != nil {
		return DatabaseImportResult{}, err
	}
	queuedDeliveries := 0
	for _, deliveries := range deliveryBatches {
		queuedDeliveries += len(deliveries)
	}
	return DatabaseImportResult{
		Report:                imported.Report,
		QueuedCredentialCount: len(batch),
		QueuedDeliveryCount:   queuedDeliveries,
	}, nil
}

func validateDatabaseImportInput(input DatabaseImportInput) error {
	if len(input.SourcePaths) == 0 || len(input.SourcePaths) > maxDatabaseImportSources {
		return fmt.Errorf("legacy import requires between 1 and %d sources", maxDatabaseImportSources)
	}
	for _, path := range input.SourcePaths {
		if strings.TrimSpace(path) == "" || path != strings.TrimSpace(path) {
			return fmt.Errorf("legacy import source paths must be non-empty and trimmed")
		}
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "profile revision", value: input.ProfileRevisionID},
		{name: "site version", value: input.SiteVersion},
		{name: "secret directory", value: input.SecretDirectory},
		{name: "sink", value: input.SinkID},
	} {
		name, value := field.name, field.value
		if strings.TrimSpace(value) == "" || value != strings.TrimSpace(value) {
			return fmt.Errorf("legacy import %s is required", name)
		}
	}
	if input.Mapping == nil {
		return fmt.Errorf("legacy import sink mapping is required")
	}
	return nil
}

func cloneImportMapping(mapping map[string]any) (map[string]any, error) {
	encoded, err := json.Marshal(mapping)
	if err != nil {
		return nil, fmt.Errorf("encode legacy import sink mapping: %w", err)
	}
	var clone map[string]any
	if err := json.Unmarshal(encoded, &clone); err != nil || clone == nil {
		return nil, fmt.Errorf("decode legacy import sink mapping: %w", err)
	}
	return clone, nil
}

func (service *DatabaseService) loadProfile(
	ctx context.Context,
	revisionID string,
) (profiles.Revision, map[string]any, error) {
	revision, err := profiles.NewRepository(service.database).GetRevision(ctx, revisionID)
	if err != nil {
		return profiles.Revision{}, nil, fmt.Errorf("load legacy import profile revision: %w", err)
	}
	var profile map[string]any
	if err := json.Unmarshal([]byte(revision.ConfigJSON), &profile); err != nil || profile == nil {
		return profiles.Revision{}, nil, fmt.Errorf("decode legacy import profile revision: %w", err)
	}
	if err := profiles.ValidatePersistentConfig(profile); err != nil {
		return profiles.Revision{}, nil, fmt.Errorf("validate legacy import profile revision: %w", err)
	}
	return revision, profile, nil
}

func profileProtocol(profile map[string]any) (credentials.Protocol, error) {
	value, ok := profile["protocol"].(string)
	protocol := credentials.Protocol(value)
	if !ok || (protocol != credentials.ProtocolGHSession && protocol != credentials.ProtocolMailRegister) {
		return "", fmt.Errorf("legacy import profile protocol is unsupported")
	}
	return protocol, nil
}

func selectedProfileIDs(profile map[string]any, section string) (map[string]struct{}, error) {
	rawSection, ok := profile[section].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("legacy import profile %s configuration is required", section)
	}
	rawSelected, ok := rawSection["selected"].([]any)
	if !ok || len(rawSelected) == 0 {
		return nil, fmt.Errorf("legacy import profile %s.selected must be a non-empty array", section)
	}
	selected := make(map[string]struct{}, len(rawSelected))
	for _, rawID := range rawSelected {
		identifier, ok := rawID.(string)
		if !ok || strings.TrimSpace(identifier) == "" || identifier != strings.TrimSpace(identifier) {
			return nil, fmt.Errorf("legacy import profile %s.selected contains an invalid ID", section)
		}
		if _, duplicate := selected[identifier]; duplicate {
			return nil, fmt.Errorf("legacy import profile %s.selected contains a duplicate", section)
		}
		selected[identifier] = struct{}{}
	}
	return selected, nil
}

func (service *DatabaseService) validateInstalledSink(ctx context.Context, sinkID string) error {
	var kind string
	if err := service.database.QueryRowContext(
		ctx, "SELECT kind FROM connectors WHERE id = ?", sinkID,
	).Scan(&kind); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("legacy import sink is not installed")
		}
		return fmt.Errorf("load installed legacy import sink: %w", err)
	}
	if kind != "sink" {
		return fmt.Errorf("legacy import connector is not an installed sink")
	}
	return nil
}

func (service *DatabaseService) loadKnownValues(
	ctx context.Context,
	query string,
) ([]string, error) {
	rows, err := service.database.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("load legacy import deduplication state: %w", err)
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, fmt.Errorf("scan legacy import deduplication state: %w", err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate legacy import deduplication state: %w", err)
	}
	return values, nil
}

func (service *DatabaseService) validateNormalizedCredential(
	ctx context.Context,
	normalized credentials.NormalizedCredential,
	profileRevisionID string,
	protocol credentials.Protocol,
	siteVersion string,
	selectedSites map[string]struct{},
) error {
	credential := normalized.Credential
	if credential.Provenance.ProfileRevisionID != profileRevisionID {
		return fmt.Errorf("credential profile revision does not match")
	}
	if credential.Provenance.Protocol != protocol {
		return fmt.Errorf("credential protocol does not match the profile revision")
	}
	if credential.Provenance.SiteVersion != siteVersion {
		return fmt.Errorf("credential site version does not match the requested version")
	}
	if _, selected := selectedSites[credential.SiteID]; !selected {
		return fmt.Errorf("credential site is not selected by the profile revision")
	}
	var installedVersion string
	if err := service.database.QueryRowContext(
		ctx, "SELECT current_version FROM sites WHERE id = ?", credential.SiteID,
	).Scan(&installedVersion); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("credential site is not installed")
		}
		return fmt.Errorf("load installed credential site: %w", err)
	}
	if installedVersion != siteVersion {
		return fmt.Errorf("installed credential site version does not match")
	}
	return nil
}
