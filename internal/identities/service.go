package identities

import (
	"context"
	"database/sql"
	"regexp"
	"time"
)

var identityReferencePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type ServiceOptions struct {
	Now func() time.Time
}

type Service struct {
	repository *Repository
	now        func() time.Time
}

func NewService(databaseHandle *sql.DB, options ServiceOptions) *Service {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &Service{repository: NewRepository(databaseHandle), now: now}
}

func (service *Service) Reserve(ctx context.Context, input ReserveInput) (Reservation, error) {
	key := ReservationKey(input)
	if !validReservationKey(key) || service == nil || service.repository == nil || service.now == nil {
		return Reservation{}, ErrInvalidReservation
	}
	if err := service.repository.verifyOwner(ctx, key); err != nil {
		return Reservation{}, err
	}
	now := service.now().UTC().Format(time.RFC3339Nano)
	return service.repository.reserve(ctx, Reservation{
		IdentityRef:       key.IdentityRef,
		Protocol:          key.Protocol,
		OwnerJobID:        key.OwnerJobID,
		ProfileRevisionID: key.ProfileRevisionID,
		State:             StateReserved,
		ReasonCode:        ReasonIdentityReserved,
		CreatedAt:         now,
		UpdatedAt:         now,
	})
}

func (service *Service) Transition(
	ctx context.Context,
	input TransitionInput,
) (Reservation, error) {
	if service == nil || service.repository == nil || service.now == nil ||
		!validReservationKey(input.ReservationKey) || !validTransition(input) {
		return Reservation{}, ErrInvalidReservation
	}
	if err := service.repository.verifyOwner(ctx, input.ReservationKey); err != nil {
		return Reservation{}, err
	}
	updatedAt := service.now().UTC().Format(time.RFC3339Nano)
	return service.repository.transition(ctx, input, updatedAt)
}

func (service *Service) Get(ctx context.Context, identityRef string) (Reservation, error) {
	if service == nil || service.repository == nil || !identityReferencePattern.MatchString(identityRef) {
		return Reservation{}, ErrInvalidReservation
	}
	return service.repository.get(ctx, identityRef)
}

func validReservationKey(key ReservationKey) bool {
	return identityReferencePattern.MatchString(key.IdentityRef) &&
		identityReferencePattern.MatchString(key.OwnerJobID) &&
		identityReferencePattern.MatchString(key.ProfileRevisionID) &&
		(key.Protocol == "gh-session" || key.Protocol == "mail-register")
}

func validTransition(input TransitionInput) bool {
	if input.Expected != StateReserved {
		return false
	}
	switch input.Target {
	case StateConsumed:
		return input.ReasonCode == ReasonSessionCreated
	case StateRejected:
		return input.ReasonCode == ReasonDuplicateEmail
	default:
		return false
	}
}
