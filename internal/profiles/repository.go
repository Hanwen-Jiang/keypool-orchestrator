package profiles

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

type Repository struct {
	database *sql.DB
}

func NewRepository(databaseHandle *sql.DB) *Repository {
	return &Repository{database: databaseHandle}
}

func (repository *Repository) createRevision(ctx context.Context, desired Revision) (Revision, error) {
	return repository.createRevisionWith(ctx, desired, nil)
}

func (repository *Repository) createRevisionWith(
	ctx context.Context,
	desired Revision,
	operation func(database.Tx, Revision) error,
) (Revision, error) {
	var created Revision
	err := database.WithTx(ctx, repository.database, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO profile_revisions
				(id, profile_name, schema_version, config_json, content_sha256, created_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(profile_name, content_sha256) DO NOTHING`,
			desired.ID,
			desired.ProfileName,
			desired.SchemaVersion,
			desired.ConfigJSON,
			desired.ContentSHA256,
			desired.CreatedAt,
		); err != nil {
			return fmt.Errorf("insert profile revision: %w", err)
		}
		row := transaction.QueryRowContext(ctx, `
			SELECT id, profile_name, schema_version, created_at, config_json, content_sha256
			FROM profile_revisions
			WHERE profile_name = ? AND content_sha256 = ?`,
			desired.ProfileName,
			desired.ContentSHA256,
		)
		if err := scanRevision(row, &created); err != nil {
			return fmt.Errorf("load created profile revision: %w", err)
		}
		if created.SchemaVersion != desired.SchemaVersion || created.ConfigJSON != desired.ConfigJSON {
			return fmt.Errorf("profile revision content hash collision")
		}
		if operation != nil {
			return operation(transaction, created)
		}
		return nil
	})
	if err != nil {
		return Revision{}, err
	}
	return created, nil
}

func (repository *Repository) GetRevision(ctx context.Context, revisionID string) (Revision, error) {
	var revision Revision
	err := scanRevision(repository.database.QueryRowContext(ctx, `
		SELECT id, profile_name, schema_version, created_at, config_json, content_sha256
		FROM profile_revisions
		WHERE id = ?`, revisionID), &revision)
	if err != nil {
		return Revision{}, fmt.Errorf("get profile revision %q: %w", revisionID, err)
	}
	return revision, nil
}

func (repository *Repository) ListRevisions(ctx context.Context, profileName string) ([]Revision, error) {
	rows, err := repository.database.QueryContext(ctx, `
		SELECT id, profile_name, schema_version, created_at, config_json, content_sha256
		FROM profile_revisions
		WHERE profile_name = ?
		ORDER BY created_at, id`, profileName)
	if err != nil {
		return nil, fmt.Errorf("list profile revisions: %w", err)
	}
	defer rows.Close()

	var revisions []Revision
	for rows.Next() {
		var revision Revision
		if err := scanRevision(rows, &revision); err != nil {
			return nil, fmt.Errorf("scan profile revision: %w", err)
		}
		revisions = append(revisions, revision)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate profile revisions: %w", err)
	}
	return revisions, nil
}

func (repository *Repository) ListAllRevisions(ctx context.Context) ([]Revision, error) {
	rows, err := repository.database.QueryContext(ctx, `
		SELECT id, profile_name, schema_version, created_at, config_json, content_sha256
		FROM profile_revisions
		ORDER BY profile_name, created_at, id`)
	if err != nil {
		return nil, fmt.Errorf("list all profile revisions: %w", err)
	}
	defer rows.Close()
	var revisions []Revision
	for rows.Next() {
		var revision Revision
		if err := scanRevision(rows, &revision); err != nil {
			return nil, fmt.Errorf("scan profile revision: %w", err)
		}
		revisions = append(revisions, revision)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate profile revisions: %w", err)
	}
	return revisions, nil
}

func (repository *Repository) setDefault(ctx context.Context, pointer DefaultPointer) (DefaultPointer, error) {
	err := database.WithTx(ctx, repository.database, func(transaction database.Tx) error {
		var count int
		if err := transaction.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM profile_revisions
			WHERE id = ? AND profile_name = ?`, pointer.RevisionID, pointer.ProfileName).Scan(&count); err != nil {
			return fmt.Errorf("verify default profile revision: %w", err)
		}
		if count != 1 {
			return fmt.Errorf("revision %q does not belong to profile %q", pointer.RevisionID, pointer.ProfileName)
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO default_profile_pointer(singleton, profile_name, revision_id, updated_at)
			VALUES (1, ?, ?, ?)
			ON CONFLICT(singleton) DO UPDATE SET
				profile_name = excluded.profile_name,
				revision_id = excluded.revision_id,
				updated_at = excluded.updated_at`,
			pointer.ProfileName,
			pointer.RevisionID,
			pointer.UpdatedAt,
		); err != nil {
			return fmt.Errorf("set default profile pointer: %w", err)
		}
		return nil
	})
	if err != nil {
		return DefaultPointer{}, err
	}
	return pointer, nil
}

func (repository *Repository) defaultPointer(ctx context.Context) (DefaultPointer, error) {
	var pointer DefaultPointer
	if err := repository.database.QueryRowContext(ctx, `
		SELECT profile_name, revision_id, updated_at
		FROM default_profile_pointer
		WHERE singleton = 1`).Scan(&pointer.ProfileName, &pointer.RevisionID, &pointer.UpdatedAt); err != nil {
		return DefaultPointer{}, fmt.Errorf("get default profile pointer: %w", err)
	}
	return pointer, nil
}

type rowScanner interface {
	Scan(...any) error
}

func scanRevision(row rowScanner, revision *Revision) error {
	return row.Scan(
		&revision.ID,
		&revision.ProfileName,
		&revision.SchemaVersion,
		&revision.CreatedAt,
		&revision.ConfigJSON,
		&revision.ContentSHA256,
	)
}
