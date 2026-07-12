package resources

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

var ErrCreateConflict = errors.New("resource create conflict")

type StoreOptions struct {
	Now func() time.Time
}

type Store struct {
	database *sql.DB
	now      func() time.Time
}

func NewStore(databaseHandle *sql.DB, options StoreOptions) *Store {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &Store{database: databaseHandle, now: now}
}

func (store *Store) Apply(ctx context.Context, input ApplyInput) ([]Resource, error) {
	if blank(input.JobID) || blank(input.AttemptID) || blank(input.ProfileRevisionID) {
		return nil, fmt.Errorf("resource update provenance is required")
	}
	if len(input.Updates) == 0 {
		return nil, fmt.Errorf("at least one resource update is required")
	}
	now := store.now().UTC().Format(time.RFC3339Nano)
	resources := make([]Resource, 0, len(input.Updates))
	err := database.WithTx(ctx, store.database, func(transaction database.Tx) error {
		var provenanceCount int
		if err := transaction.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM attempts AS attempt
			JOIN jobs AS job ON job.id = attempt.job_id
			WHERE attempt.id = ?
			  AND attempt.job_id = ?
			  AND job.profile_revision_id = ?`,
			input.AttemptID,
			input.JobID,
			input.ProfileRevisionID,
		).Scan(&provenanceCount); err != nil {
			return fmt.Errorf("verify resource update provenance: %w", err)
		}
		if provenanceCount != 1 {
			return fmt.Errorf("resource update provenance does not match attempt, job, and profile")
		}
		for index, update := range input.Updates {
			var stored Resource
			switch update.Action {
			case "create":
				desired, dataJSON, err := createResource(input, update, now)
				if err != nil {
					return fmt.Errorf("validate resource update %d: %w", index, err)
				}
				if _, err := transaction.ExecContext(ctx, `
					INSERT INTO resources
						(id, resource_type, state, data_json, material_ref, source_job_id,
						 source_attempt_id, profile_revision_id, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(id) DO NOTHING`,
					desired.ID,
					desired.Type,
					desired.State,
					dataJSON,
					nullableString(desired.MaterialRef),
					desired.SourceJobID,
					desired.SourceAttemptID,
					desired.ProfileRevisionID,
					desired.CreatedAt,
					desired.UpdatedAt,
				); err != nil {
					return fmt.Errorf("insert resource update %d: %w", index, err)
				}
				stored, err = loadResource(ctx, transaction, desired.ID)
				if err != nil {
					return err
				}
				storedDataJSON, err := canonicalObject(stored.Data)
				if err != nil {
					return err
				}
				if stored.Type != desired.Type ||
					stored.State != desired.State ||
					storedDataJSON != dataJSON ||
					stored.MaterialRef != desired.MaterialRef ||
					stored.SourceJobID != desired.SourceJobID ||
					stored.SourceAttemptID != desired.SourceAttemptID ||
					stored.ProfileRevisionID != desired.ProfileRevisionID ||
					stored.QuarantinedAt != "" || stored.ReleasedAt != "" {
					return fmt.Errorf(
						"%w: resource %q conflicts with persisted content",
						ErrCreateConflict,
						desired.ID,
					)
				}
			case "update":
				var err error
				stored, err = mutateResource(ctx, transaction, input.RunDirectory, update, now, "update")
				if err != nil {
					return fmt.Errorf("apply resource update %d: %w", index, err)
				}
			case "quarantine":
				var err error
				stored, err = mutateResource(ctx, transaction, input.RunDirectory, update, now, "quarantine")
				if err != nil {
					return fmt.Errorf("apply resource update %d: %w", index, err)
				}
			case "release":
				var err error
				stored, err = mutateResource(ctx, transaction, input.RunDirectory, update, now, "release")
				if err != nil {
					return fmt.Errorf("apply resource update %d: %w", index, err)
				}
			default:
				return fmt.Errorf("resource update %d action %q is not implemented", index, update.Action)
			}
			resources = append(resources, stored)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resources, nil
}

func (store *Store) MailMessageIDs(
	ctx context.Context,
	mailboxResourceID string,
	limit int,
) ([]string, error) {
	if store == nil || store.database == nil || blank(mailboxResourceID) || limit < 1 || limit > 4096 {
		return nil, fmt.Errorf("mail message claim query is invalid")
	}
	rows, err := store.database.QueryContext(ctx, `
		SELECT data_json
		FROM resources
		WHERE resource_type = 'mail-message'
		  AND json_type(data_json, '$.mailboxResourceId') = 'text'
		  AND json_extract(data_json, '$.mailboxResourceId') = ?
		ORDER BY created_at, id
		LIMIT ?`, mailboxResourceID, limit+1)
	if err != nil {
		return nil, fmt.Errorf("query mail message claims: %w", err)
	}
	defer rows.Close()
	messageIDs := make([]string, 0, limit)
	seen := make(map[string]struct{}, limit)
	for rows.Next() {
		if len(messageIDs) == limit {
			return nil, fmt.Errorf("mail message claim set exceeds the configured bound")
		}
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			return nil, fmt.Errorf("scan mail message claim: %w", err)
		}
		var data map[string]any
		if err := json.Unmarshal([]byte(encoded), &data); err != nil {
			return nil, fmt.Errorf("decode mail message claim: %w", err)
		}
		messageID, ok := data["messageId"].(string)
		if !ok || blank(messageID) {
			return nil, fmt.Errorf("mail message claim has an invalid message identity")
		}
		if _, duplicate := seen[messageID]; duplicate {
			return nil, fmt.Errorf("mail message claim identity is duplicated")
		}
		seen[messageID] = struct{}{}
		messageIDs = append(messageIDs, messageID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate mail message claims: %w", err)
	}
	return messageIDs, nil
}

func mutateResource(
	ctx context.Context,
	transaction database.Tx,
	runDirectory string,
	update contracts.ResourceUpdate,
	now string,
	action string,
) (Resource, error) {
	if blank(update.ResourceID) || blank(update.ResourceType) || blank(update.State) {
		return Resource{}, fmt.Errorf("resource identity, type, and state are required")
	}
	stored, err := loadResource(ctx, transaction, update.ResourceID)
	if err != nil {
		return Resource{}, err
	}
	if stored.Type != update.ResourceType {
		return Resource{}, fmt.Errorf(
			"resource %q type %q does not match update type %q",
			update.ResourceID,
			stored.Type,
			update.ResourceType,
		)
	}
	materialRef, err := materialReference(runDirectory, update.Data)
	if err != nil {
		return Resource{}, err
	}
	if materialRef == "" {
		materialRef = stored.MaterialRef
	}
	merged := cloneObject(stored.Data)
	for key, value := range update.Data {
		merged[key] = value
	}
	dataJSON, err := canonicalObject(merged)
	if err != nil {
		return Resource{}, err
	}
	switch action {
	case "update":
		if _, err := transaction.ExecContext(ctx, `
			UPDATE resources
			SET state = ?, data_json = ?, material_ref = ?, updated_at = ?
			WHERE id = ?`,
			update.State,
			dataJSON,
			nullableString(materialRef),
			now,
			update.ResourceID,
		); err != nil {
			return Resource{}, fmt.Errorf("update resource %q: %w", update.ResourceID, err)
		}
	case "quarantine":
		if _, err := transaction.ExecContext(ctx, `
			UPDATE resources
			SET state = ?, data_json = ?, material_ref = ?, updated_at = ?,
			    quarantined_at = COALESCE(quarantined_at, ?)
			WHERE id = ?`,
			update.State,
			dataJSON,
			nullableString(materialRef),
			now,
			now,
			update.ResourceID,
		); err != nil {
			return Resource{}, fmt.Errorf("quarantine resource %q: %w", update.ResourceID, err)
		}
	case "release":
		if _, err := transaction.ExecContext(ctx, `
			UPDATE resources
			SET state = ?, data_json = ?, material_ref = ?, updated_at = ?,
			    released_at = COALESCE(released_at, ?)
			WHERE id = ?`,
			update.State,
			dataJSON,
			nullableString(materialRef),
			now,
			now,
			update.ResourceID,
		); err != nil {
			return Resource{}, fmt.Errorf("release resource %q: %w", update.ResourceID, err)
		}
	default:
		return Resource{}, fmt.Errorf("unsupported resource mutation %q", action)
	}
	return loadResource(ctx, transaction, update.ResourceID)
}

func createResource(
	input ApplyInput,
	update contracts.ResourceUpdate,
	now string,
) (Resource, string, error) {
	if blank(update.ResourceID) || blank(update.ResourceType) || blank(update.State) {
		return Resource{}, "", fmt.Errorf("resource identity, type, and state are required")
	}
	data := update.Data
	if data == nil {
		data = map[string]any{}
	}
	dataJSON, err := canonicalObject(data)
	if err != nil {
		return Resource{}, "", err
	}
	materialRef, err := materialReference(input.RunDirectory, data)
	if err != nil {
		return Resource{}, "", err
	}
	return Resource{
		ID:                update.ResourceID,
		Type:              update.ResourceType,
		State:             update.State,
		Data:              cloneObject(data),
		MaterialRef:       materialRef,
		SourceJobID:       input.JobID,
		SourceAttemptID:   input.AttemptID,
		ProfileRevisionID: input.ProfileRevisionID,
		CreatedAt:         now,
		UpdatedAt:         now,
	}, dataJSON, nil
}

func materialReference(runDirectory string, data map[string]any) (string, error) {
	relative, _ := data["storageStateArtifactRef"].(string)
	if relative == "" {
		relative, _ = data["materialArtifactRef"].(string)
	}
	if relative == "" {
		return "", nil
	}
	if !filepath.IsAbs(runDirectory) || filepath.IsAbs(relative) || filepath.Clean(relative) == "." {
		return "", fmt.Errorf("resource material requires an absolute run directory and relative artifact")
	}
	runRoot, err := filepath.EvalSymlinks(runDirectory)
	if err != nil {
		return "", fmt.Errorf("evaluate resource run directory: %w", err)
	}
	candidate := filepath.Join(runRoot, filepath.Clean(filepath.FromSlash(relative)))
	relativeToRoot, err := filepath.Rel(runRoot, candidate)
	if err != nil || relativeToRoot == ".." || strings.HasPrefix(relativeToRoot, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("resource material artifact escapes run directory")
	}
	info, err := os.Lstat(candidate)
	if err != nil {
		return "", fmt.Errorf("inspect resource material artifact: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", fmt.Errorf("resource material artifact must be a regular file")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("resource material artifact must be owner-only")
	}
	realCandidate, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return "", fmt.Errorf("evaluate resource material artifact: %w", err)
	}
	relativeToRoot, err = filepath.Rel(runRoot, realCandidate)
	if err != nil || relativeToRoot == ".." || strings.HasPrefix(relativeToRoot, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("resource material artifact escapes run directory")
	}
	return (&url.URL{Scheme: "file", Path: realCandidate}).String(), nil
}

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func loadResource(ctx context.Context, queryer queryRower, resourceID string) (Resource, error) {
	var resource Resource
	var dataJSON string
	var materialRef, quarantinedAt, releasedAt sql.NullString
	if err := queryer.QueryRowContext(ctx, `
		SELECT id, resource_type, state, data_json, material_ref, source_job_id,
		       source_attempt_id, profile_revision_id, created_at, updated_at,
		       quarantined_at, released_at
		FROM resources
		WHERE id = ?`, resourceID).Scan(
		&resource.ID,
		&resource.Type,
		&resource.State,
		&dataJSON,
		&materialRef,
		&resource.SourceJobID,
		&resource.SourceAttemptID,
		&resource.ProfileRevisionID,
		&resource.CreatedAt,
		&resource.UpdatedAt,
		&quarantinedAt,
		&releasedAt,
	); err != nil {
		return Resource{}, fmt.Errorf("load resource %q: %w", resourceID, err)
	}
	if err := json.Unmarshal([]byte(dataJSON), &resource.Data); err != nil {
		return Resource{}, fmt.Errorf("decode resource data: %w", err)
	}
	resource.MaterialRef = materialRef.String
	resource.QuarantinedAt = quarantinedAt.String
	resource.ReleasedAt = releasedAt.String
	return resource, nil
}

func canonicalObject(value map[string]any) (string, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("encode resource data: %w", err)
	}
	return string(encoded), nil
}

func cloneObject(value map[string]any) map[string]any {
	encoded, _ := json.Marshal(value)
	var cloned map[string]any
	_ = json.Unmarshal(encoded, &cloned)
	return cloned
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func blank(value string) bool {
	return value == "" || strings.TrimSpace(value) != value
}
