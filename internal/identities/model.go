package identities

import "errors"

type State string

const (
	StateReserved State = "reserved"
	StateConsumed State = "consumed"
	StateRejected State = "rejected"
)

type ReasonCode string

const (
	ReasonIdentityReserved ReasonCode = "identity_reserved"
	ReasonSessionCreated   ReasonCode = "github_session_created"
	ReasonDuplicateEmail   ReasonCode = "github_duplicate_email"
)

var (
	ErrInvalidReservation  = errors.New("identity reservation input is invalid")
	ErrOwnerMismatch       = errors.New("identity reservation owner provenance does not match")
	ErrReservationConflict = errors.New("identity reservation conflicts with permanent ownership")
	ErrReservationNotFound = errors.New("identity reservation was not found")
	ErrStateConflict       = errors.New("identity reservation state conflict")
)

type ReservationKey struct {
	IdentityRef       string
	Protocol          string
	OwnerJobID        string
	ProfileRevisionID string
}

type ReserveInput ReservationKey

type TransitionInput struct {
	ReservationKey
	Expected   State
	Target     State
	ReasonCode ReasonCode
}

type Reservation struct {
	IdentityRef       string
	Protocol          string
	OwnerJobID        string
	ProfileRevisionID string
	State             State
	ReasonCode        ReasonCode
	CreatedAt         string
	UpdatedAt         string
}
