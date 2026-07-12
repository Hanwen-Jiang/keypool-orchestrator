package profiles

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

type ServiceOptions struct {
	Now       func() time.Time
	Validator Validator
	Migrator  *Migrator
}

type Service struct {
	repository *Repository
	now        func() time.Time
	validator  Validator
	migrator   *Migrator
}

func NewService(repository *Repository, options ServiceOptions) *Service {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	migrator := options.Migrator
	if migrator == nil {
		migrator, _ = NewMigrator(nil)
	}
	return &Service{
		repository: repository,
		now:        now,
		validator:  options.Validator,
		migrator:   migrator,
	}
}

func (service *Service) CreateRevision(
	ctx context.Context,
	profileName string,
	schemaVersion string,
	config map[string]any,
) (Revision, error) {
	revision, err := service.prepareRevision(ctx, profileName, schemaVersion, config)
	if err != nil {
		return Revision{}, err
	}
	return service.repository.createRevision(ctx, revision)
}

func (service *Service) CreateRevisionWith(
	ctx context.Context,
	profileName string,
	schemaVersion string,
	config map[string]any,
	operation func(database.Tx, Revision) error,
) (Revision, error) {
	revision, err := service.prepareRevision(ctx, profileName, schemaVersion, config)
	if err != nil {
		return Revision{}, err
	}
	return service.repository.createRevisionWith(ctx, revision, operation)
}

func (service *Service) prepareRevision(
	ctx context.Context,
	profileName string,
	schemaVersion string,
	config map[string]any,
) (Revision, error) {
	if profileName == "" || schemaVersion == "" {
		return Revision{}, fmt.Errorf("profile name and schema version are required")
	}
	canonicalJSON, err := canonicalConfig(config)
	if err != nil {
		return Revision{}, err
	}
	validationCopy, _, err := decodeCanonicalConfig(canonicalJSON)
	if err != nil {
		return Revision{}, err
	}
	if err := service.validate(ctx, validationCopy); err != nil {
		return Revision{}, err
	}
	contentHash := contentSHA256(schemaVersion, canonicalJSON)
	revision := Revision{
		ID:            revisionID(profileName, contentHash),
		ProfileName:   profileName,
		SchemaVersion: schemaVersion,
		CreatedAt:     service.now().UTC().Format(time.RFC3339Nano),
		ConfigJSON:    canonicalJSON,
		ContentSHA256: contentHash,
	}
	return revision, nil
}

func (service *Service) SetDefault(ctx context.Context, profileName, revisionID string) (DefaultPointer, error) {
	if profileName == "" || revisionID == "" {
		return DefaultPointer{}, fmt.Errorf("profile name and revision ID are required")
	}
	pointer := DefaultPointer{
		ProfileName: profileName,
		RevisionID:  revisionID,
		UpdatedAt:   service.now().UTC().Format(time.RFC3339Nano),
	}
	return service.repository.setDefault(ctx, pointer)
}

func (service *Service) Default(ctx context.Context) (DefaultPointer, error) {
	return service.repository.defaultPointer(ctx)
}

func (service *Service) Replay(ctx context.Context, revisionID, targetSchemaVersion string) (Snapshot, error) {
	revision, err := service.repository.GetRevision(ctx, revisionID)
	if err != nil {
		return Snapshot{}, err
	}
	if targetSchemaVersion == "" {
		targetSchemaVersion = revision.SchemaVersion
	}
	result, err := service.migrator.Migrate(revision.SchemaVersion, targetSchemaVersion, revision.ConfigJSON)
	if err != nil {
		return Snapshot{}, err
	}
	effectiveConfig, _, err := decodeCanonicalConfig(result.ConfigJSON)
	if err != nil {
		return Snapshot{}, err
	}
	if err := service.validate(ctx, effectiveConfig); err != nil {
		return Snapshot{}, fmt.Errorf("validate replayed profile revision: %w", err)
	}
	return Snapshot{
		RevisionID:             revision.ID,
		ProfileName:            revision.ProfileName,
		StoredSchemaVersion:    revision.SchemaVersion,
		StoredContentSHA256:    revision.ContentSHA256,
		EffectiveSchemaVersion: result.SchemaVersion,
		EffectiveContentSHA256: result.ContentSHA256,
		ConfigJSON:             result.ConfigJSON,
		MigrationSteps:         append([]MigrationStep(nil), result.Steps...),
	}, nil
}

func (service *Service) validate(ctx context.Context, config map[string]any) error {
	if err := ValidatePersistentConfig(config); err != nil {
		return err
	}
	if service.validator == nil {
		return nil
	}
	validatorCopy, err := cloneConfig(config)
	if err != nil {
		return err
	}
	if err := service.validator.Validate(ctx, validatorCopy); err != nil {
		return fmt.Errorf("validate profile config: %w", err)
	}
	return nil
}

func revisionID(profileName, contentHash string) string {
	hash := sha256.Sum256([]byte("keypool.profile-revision/v1\x00" + profileName + "\x00" + contentHash))
	return "profile-revision-" + hex.EncodeToString(hash[:])
}
