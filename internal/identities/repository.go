package identities

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

type Repository struct {
	database *sql.DB
}

func NewRepository(databaseHandle *sql.DB) *Repository {
	return &Repository{database: databaseHandle}
}

func (repository *Repository) verifyOwner(ctx context.Context, key ReservationKey) error {
	var count int
	if err := repository.database.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM jobs
		WHERE id = ? AND protocol = ? AND profile_revision_id = ?`,
		key.OwnerJobID,
		key.Protocol,
		key.ProfileRevisionID,
	).Scan(&count); err != nil {
		return fmt.Errorf("verify identity reservation owner: %w", err)
	}
	if count != 1 {
		return ErrOwnerMismatch
	}
	return nil
}

func (repository *Repository) reserve(
	ctx context.Context,
	desired Reservation,
) (Reservation, error) {
	var stored Reservation
	err := database.WithTx(ctx, repository.database, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO identity_reservations
				(identity_ref, protocol, owner_job_id, profile_revision_id, state,
				 reason_code, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT DO NOTHING`,
			desired.IdentityRef,
			desired.Protocol,
			desired.OwnerJobID,
			desired.ProfileRevisionID,
			desired.State,
			desired.ReasonCode,
			desired.CreatedAt,
			desired.UpdatedAt,
		); err != nil {
			return fmt.Errorf("insert identity reservation: %w", err)
		}

		loaded, err := loadReservation(ctx, transaction, desired.IdentityRef)
		if errors.Is(err, ErrReservationNotFound) {
			if _, ownerErr := loadReservationByOwner(ctx, transaction, desired.OwnerJobID); ownerErr == nil {
				return ErrReservationConflict
			} else if !errors.Is(ownerErr, ErrReservationNotFound) {
				return ownerErr
			}
			return ErrReservationConflict
		}
		if err != nil {
			return err
		}
		if !sameReservationKey(loaded, reservationKey(desired)) {
			return ErrReservationConflict
		}
		stored = loaded
		return nil
	})
	if err != nil {
		return Reservation{}, fmt.Errorf("reserve identity: %w", err)
	}
	return stored, nil
}

func (repository *Repository) transition(
	ctx context.Context,
	input TransitionInput,
	updatedAt string,
) (Reservation, error) {
	var stored Reservation
	err := database.WithTx(ctx, repository.database, func(transaction database.Tx) error {
		result, err := transaction.ExecContext(ctx, `
			UPDATE identity_reservations
			SET state = ?, reason_code = ?, updated_at = ?
			WHERE identity_ref = ?
			  AND protocol = ?
			  AND owner_job_id = ?
			  AND profile_revision_id = ?
			  AND state = ?`,
			input.Target,
			input.ReasonCode,
			updatedAt,
			input.IdentityRef,
			input.Protocol,
			input.OwnerJobID,
			input.ProfileRevisionID,
			input.Expected,
		)
		if err != nil {
			return fmt.Errorf("transition identity reservation: %w", err)
		}
		rowsAffected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("inspect identity reservation transition: %w", err)
		}
		loaded, loadErr := loadReservation(ctx, transaction, input.IdentityRef)
		if loadErr != nil {
			return loadErr
		}
		if !sameReservationKey(loaded, input.ReservationKey) {
			return ErrReservationConflict
		}
		if rowsAffected == 1 {
			stored = loaded
			return nil
		}
		if loaded.State == input.Target && loaded.ReasonCode == input.ReasonCode {
			stored = loaded
			return nil
		}
		return ErrStateConflict
	})
	if err != nil {
		return Reservation{}, fmt.Errorf("change identity reservation state: %w", err)
	}
	return stored, nil
}

func (repository *Repository) get(ctx context.Context, identityRef string) (Reservation, error) {
	reservation, err := loadReservation(ctx, repository.database, identityRef)
	if err != nil {
		return Reservation{}, fmt.Errorf("get identity reservation: %w", err)
	}
	return reservation, nil
}

type queryRower interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func loadReservation(
	ctx context.Context,
	query queryRower,
	identityRef string,
) (Reservation, error) {
	return scanReservation(query.QueryRowContext(ctx, `
		SELECT identity_ref, protocol, owner_job_id, profile_revision_id, state,
		       reason_code, created_at, updated_at
		FROM identity_reservations
		WHERE identity_ref = ?`, identityRef))
}

func loadReservationByOwner(
	ctx context.Context,
	query queryRower,
	ownerJobID string,
) (Reservation, error) {
	return scanReservation(query.QueryRowContext(ctx, `
		SELECT identity_ref, protocol, owner_job_id, profile_revision_id, state,
		       reason_code, created_at, updated_at
		FROM identity_reservations
		WHERE owner_job_id = ?`, ownerJobID))
}

func scanReservation(row *sql.Row) (Reservation, error) {
	var reservation Reservation
	if err := row.Scan(
		&reservation.IdentityRef,
		&reservation.Protocol,
		&reservation.OwnerJobID,
		&reservation.ProfileRevisionID,
		&reservation.State,
		&reservation.ReasonCode,
		&reservation.CreatedAt,
		&reservation.UpdatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Reservation{}, ErrReservationNotFound
		}
		return Reservation{}, fmt.Errorf("scan identity reservation: %w", err)
	}
	return reservation, nil
}

func reservationKey(reservation Reservation) ReservationKey {
	return ReservationKey{
		IdentityRef:       reservation.IdentityRef,
		Protocol:          reservation.Protocol,
		OwnerJobID:        reservation.OwnerJobID,
		ProfileRevisionID: reservation.ProfileRevisionID,
	}
}

func sameReservationKey(reservation Reservation, key ReservationKey) bool {
	return reservation.IdentityRef == key.IdentityRef &&
		reservation.Protocol == key.Protocol &&
		reservation.OwnerJobID == key.OwnerJobID &&
		reservation.ProfileRevisionID == key.ProfileRevisionID
}
