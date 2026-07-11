package registry

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

func (service *Service) Rollback(
	ctx context.Context,
	input RollbackInput,
) (Installation, error) {
	if !input.SubjectKind.Valid() || !registryIDPattern.MatchString(input.SubjectID) ||
		!registryIDPattern.MatchString(input.ApprovalID) {
		return Installation{}, fmt.Errorf("registry rollback subject is invalid")
	}
	installationID, err := service.newID()
	if err != nil {
		return Installation{}, err
	}
	if !registryIDPattern.MatchString(installationID) {
		return Installation{}, fmt.Errorf("generated registry installation ID is invalid")
	}
	var rolledBack Installation
	err = database.WithTx(ctx, service.database, func(transaction database.Tx) error {
		current, found, err := currentInstallationTx(ctx, transaction, input.SubjectKind, input.SubjectID)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("%w for %s/%s", ErrNoRollback, input.SubjectKind, input.SubjectID)
		}
		var target Installation
		if err := scanInstallation(transaction.QueryRowContext(ctx, `
			SELECT id, subject_kind, subject_id, version, proposal_id, approval_id,
			       is_current, installed_at, replaced_at
			FROM registry_installations
			WHERE subject_kind = ? AND subject_id = ? AND is_current = 0
			ORDER BY installed_at DESC, rowid DESC
			LIMIT 1`, input.SubjectKind, input.SubjectID), &target); err != nil {
			if err == sql.ErrNoRows {
				return fmt.Errorf("%w for %s/%s", ErrNoRollback, input.SubjectKind, input.SubjectID)
			}
			return fmt.Errorf("load rollback target: %w", err)
		}
		var proposal Proposal
		if err := scanProposal(transaction.QueryRowContext(ctx, `
			SELECT id, subject_kind, subject_id, version, state, proposal_json,
			       verification_json, content_sha256, created_at, verified_at
			FROM registry_proposals WHERE id = ?`, target.ProposalID), &proposal); err != nil {
			return fmt.Errorf("load rollback proposal: %w", err)
		}
		if proposal.State != StateInstalled && proposal.State != StateVerified {
			return fmt.Errorf("%w: rollback proposal is %s", ErrProposalUnverified, proposal.State)
		}
		payload, err := validateInstallableDocument(input.SubjectKind, input.SubjectID, target.Version, proposal.Document)
		if err != nil {
			return err
		}
		now := service.now().UTC().Format(time.RFC3339Nano)
		result, err := transaction.ExecContext(ctx, `
			UPDATE registry_installations
			SET is_current = 0, replaced_at = ?
			WHERE id = ? AND is_current = 1`, now, current.ID)
		if err != nil {
			return fmt.Errorf("replace rollback source: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count replaced rollback source: %w", err)
		}
		if affected != 1 {
			return fmt.Errorf("%w: rollback source changed", ErrProposalState)
		}
		rolledBack = Installation{
			ID: installationID, SubjectKind: input.SubjectKind, SubjectID: input.SubjectID,
			Version: target.Version, ProposalID: target.ProposalID,
			ApprovalID: input.ApprovalID, IsCurrent: true, InstalledAt: now,
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO registry_installations
				(id, subject_kind, subject_id, version, proposal_id, approval_id, is_current, installed_at)
			VALUES (?, ?, ?, ?, ?, ?, 1, ?)`,
			rolledBack.ID, rolledBack.SubjectKind, rolledBack.SubjectID,
			rolledBack.Version, rolledBack.ProposalID, rolledBack.ApprovalID, rolledBack.InstalledAt,
		); err != nil {
			return fmt.Errorf("insert rollback installation: %w", err)
		}
		if err := applyInstallPayload(ctx, transaction, proposal, payload, now); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return Installation{}, err
	}
	return rolledBack, nil
}
