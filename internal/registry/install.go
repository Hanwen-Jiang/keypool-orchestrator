package registry

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

func (service *Service) Install(ctx context.Context, input InstallInput) (Installation, error) {
	if !registryIDPattern.MatchString(input.ProposalID) || !registryIDPattern.MatchString(input.ApprovalID) {
		return Installation{}, fmt.Errorf("registry install requires proposal and approval IDs")
	}
	installationID, err := service.newID()
	if err != nil {
		return Installation{}, err
	}
	if !registryIDPattern.MatchString(installationID) {
		return Installation{}, fmt.Errorf("generated registry installation ID is invalid")
	}
	var installed Installation
	err = database.WithTx(ctx, service.database, func(transaction database.Tx) error {
		var proposal Proposal
		if err := scanProposal(transaction.QueryRowContext(ctx, `
			SELECT id, subject_kind, subject_id, version, state, proposal_json,
			       verification_json, content_sha256, created_at, verified_at
			FROM registry_proposals WHERE id = ?`, input.ProposalID), &proposal); err != nil {
			return fmt.Errorf("load proposal for installation: %w", err)
		}
		if proposal.State != StateVerified && proposal.State != StateInstalled {
			return fmt.Errorf("%w: proposal %q is %s", ErrProposalUnverified, input.ProposalID, proposal.State)
		}
		payload, err := validateInstallableDocument(
			proposal.SubjectKind, proposal.SubjectID, proposal.Version, proposal.Document,
		)
		if err != nil {
			return err
		}
		current, found, err := currentInstallationTx(ctx, transaction, proposal.SubjectKind, proposal.SubjectID)
		if err != nil {
			return err
		}
		if found && current.ProposalID == proposal.ID {
			installed = current
			return nil
		}
		now := service.now().UTC().Format(time.RFC3339Nano)
		if found {
			result, err := transaction.ExecContext(ctx, `
				UPDATE registry_installations
				SET is_current = 0, replaced_at = ?
				WHERE id = ? AND is_current = 1`, now, current.ID)
			if err != nil {
				return fmt.Errorf("replace current registry installation: %w", err)
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("count replaced registry installation: %w", err)
			}
			if affected != 1 {
				return fmt.Errorf("%w: current installation changed", ErrProposalState)
			}
		}
		installed = Installation{
			ID: installationID, SubjectKind: proposal.SubjectKind, SubjectID: proposal.SubjectID,
			Version: proposal.Version, ProposalID: proposal.ID, ApprovalID: input.ApprovalID,
			IsCurrent: true, InstalledAt: now,
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO registry_installations
				(id, subject_kind, subject_id, version, proposal_id, approval_id, is_current, installed_at)
			VALUES (?, ?, ?, ?, ?, ?, 1, ?)`,
			installed.ID, installed.SubjectKind, installed.SubjectID,
			installed.Version, installed.ProposalID, installed.ApprovalID, installed.InstalledAt,
		); err != nil {
			return fmt.Errorf("insert registry installation: %w", err)
		}
		if err := applyInstallPayload(ctx, transaction, proposal, payload, now); err != nil {
			return err
		}
		if _, err := transaction.ExecContext(ctx, `
			UPDATE registry_proposals SET state = 'installed'
			WHERE id = ? AND state IN ('verified', 'installed')`, proposal.ID); err != nil {
			return fmt.Errorf("mark registry proposal installed: %w", err)
		}
		return nil
	})
	if err != nil {
		return Installation{}, err
	}
	return installed, nil
}

func (service *Service) CurrentInstallation(
	ctx context.Context,
	subjectKind SubjectKind,
	subjectID string,
) (Installation, error) {
	var installation Installation
	if err := scanInstallation(service.database.QueryRowContext(ctx, `
		SELECT id, subject_kind, subject_id, version, proposal_id, approval_id,
		       is_current, installed_at, replaced_at
		FROM registry_installations
		WHERE subject_kind = ? AND subject_id = ? AND is_current = 1`,
		subjectKind, subjectID,
	), &installation); err != nil {
		return Installation{}, fmt.Errorf("get current registry installation: %w", err)
	}
	return installation, nil
}

func (service *Service) CurrentProposal(
	ctx context.Context,
	subjectKind SubjectKind,
	subjectID string,
) (Proposal, error) {
	if !subjectKind.Valid() || !registryIDPattern.MatchString(subjectID) {
		return Proposal{}, fmt.Errorf("current registry proposal subject is invalid")
	}
	var proposal Proposal
	if err := scanProposal(service.database.QueryRowContext(ctx, `
		SELECT proposal.id, proposal.subject_kind, proposal.subject_id, proposal.version,
		       proposal.state, proposal.proposal_json, proposal.verification_json,
		       proposal.content_sha256, proposal.created_at, proposal.verified_at
		FROM registry_installations AS installation
		JOIN registry_proposals AS proposal
		  ON proposal.id = installation.proposal_id
		 AND proposal.subject_kind = installation.subject_kind
		 AND proposal.subject_id = installation.subject_id
		 AND proposal.version = installation.version
		WHERE installation.subject_kind = ?
		  AND installation.subject_id = ?
		  AND installation.is_current = 1`,
		subjectKind, subjectID,
	), &proposal); err != nil {
		return Proposal{}, fmt.Errorf("get current registry proposal: %w", err)
	}
	return proposal, nil
}

func (service *Service) ListInstallations(
	ctx context.Context,
	subjectKind SubjectKind,
	subjectID string,
) ([]Installation, error) {
	rows, err := service.database.QueryContext(ctx, `
		SELECT id, subject_kind, subject_id, version, proposal_id, approval_id,
		       is_current, installed_at, replaced_at
		FROM registry_installations
		WHERE subject_kind = ? AND subject_id = ?
		ORDER BY installed_at, id`, subjectKind, subjectID)
	if err != nil {
		return nil, fmt.Errorf("list registry installations: %w", err)
	}
	defer rows.Close()
	var installations []Installation
	for rows.Next() {
		var installation Installation
		if err := scanInstallation(rows, &installation); err != nil {
			return nil, fmt.Errorf("scan registry installation: %w", err)
		}
		installations = append(installations, installation)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate registry installations: %w", err)
	}
	return installations, nil
}

func currentInstallationTx(
	ctx context.Context,
	transaction database.Tx,
	subjectKind SubjectKind,
	subjectID string,
) (Installation, bool, error) {
	var installation Installation
	err := scanInstallation(transaction.QueryRowContext(ctx, `
		SELECT id, subject_kind, subject_id, version, proposal_id, approval_id,
		       is_current, installed_at, replaced_at
		FROM registry_installations
		WHERE subject_kind = ? AND subject_id = ? AND is_current = 1`,
		subjectKind, subjectID,
	), &installation)
	if err == sql.ErrNoRows {
		return Installation{}, false, nil
	}
	if err != nil {
		return Installation{}, false, fmt.Errorf("load current registry installation: %w", err)
	}
	return installation, true, nil
}

func scanInstallation(row rowScanner, installation *Installation) error {
	var subjectKind string
	var current int
	var replacedAt sql.NullString
	if err := row.Scan(
		&installation.ID, &subjectKind, &installation.SubjectID, &installation.Version,
		&installation.ProposalID, &installation.ApprovalID,
		&current, &installation.InstalledAt, &replacedAt,
	); err != nil {
		return err
	}
	installation.SubjectKind = SubjectKind(subjectKind)
	installation.IsCurrent = current == 1
	installation.ReplacedAt = replacedAt.String
	return nil
}

func applyInstallPayload(
	ctx context.Context,
	transaction database.Tx,
	proposal Proposal,
	payload installPayload,
	now string,
) error {
	switch proposal.SubjectKind {
	case SubjectKindSite:
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				current_version = excluded.current_version,
				manifest_json = excluded.manifest_json,
				updated_at = excluded.updated_at`,
			proposal.SubjectID, proposal.Version, payload.manifestJSON, now, now,
		); err != nil {
			return fmt.Errorf("install site manifest: %w", err)
		}
	case SubjectKindConnector:
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				kind = excluded.kind,
				current_version = excluded.current_version,
				manifest_json = excluded.manifest_json,
				updated_at = excluded.updated_at`,
			proposal.SubjectID, payload.connectorKind, proposal.Version, payload.manifestJSON, now, now,
		); err != nil {
			return fmt.Errorf("install connector manifest: %w", err)
		}
	case SubjectKindAdapter:
		return nil
	default:
		return fmt.Errorf("unsupported registry subject kind %q", proposal.SubjectKind)
	}
	return nil
}
