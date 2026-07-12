package identities

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

var identityTestTime = time.Date(2026, 7, 12, 8, 0, 0, 0, time.UTC)

func TestReserveIsIdempotentForSameIdentityJobProfileAndProtocol(t *testing.T) {
	fixture := newIdentityFixture(t)
	input := ReserveInput{
		IdentityRef:       "identity-idempotent",
		Protocol:          "gh-session",
		OwnerJobID:        "job-identity-a",
		ProfileRevisionID: "profile-identity",
	}

	first, err := fixture.service.Reserve(context.Background(), input)
	if err != nil {
		t.Fatalf("reserve identity: %v", err)
	}
	repeated, err := fixture.service.Reserve(context.Background(), input)
	if err != nil {
		t.Fatalf("repeat identity reservation: %v", err)
	}
	if !reflect.DeepEqual(first, repeated) {
		t.Fatalf("repeated reservation=%#v want %#v", repeated, first)
	}
	if first.State != StateReserved || first.ReasonCode != ReasonIdentityReserved ||
		first.IdentityRef != input.IdentityRef || first.OwnerJobID != input.OwnerJobID ||
		first.Protocol != input.Protocol || first.ProfileRevisionID != input.ProfileRevisionID {
		t.Fatalf("reservation=%#v", first)
	}
	assertReservationCount(t, fixture.database, 1)
}

func TestReservationIsPermanentAcrossJobsAndRestartAfterRejection(t *testing.T) {
	fixture := newIdentityFixture(t)
	ctx := context.Background()
	key := ReservationKey{
		IdentityRef:       "identity-rejected",
		Protocol:          "gh-session",
		OwnerJobID:        "job-identity-a",
		ProfileRevisionID: "profile-identity",
	}
	if _, err := fixture.service.Reserve(ctx, ReserveInput(key)); err != nil {
		t.Fatalf("reserve rejected identity fixture: %v", err)
	}
	fixture.now = fixture.now.Add(time.Minute)
	rejected, err := fixture.service.Transition(ctx, TransitionInput{
		ReservationKey: key,
		Expected:       StateReserved,
		Target:         StateRejected,
		ReasonCode:     ReasonDuplicateEmail,
	})
	if err != nil {
		t.Fatalf("reject reservation: %v", err)
	}
	if rejected.State != StateRejected || rejected.ReasonCode != ReasonDuplicateEmail {
		t.Fatalf("rejected reservation=%#v", rejected)
	}

	if err := fixture.database.Close(); err != nil {
		t.Fatalf("close reservation database: %v", err)
	}
	reopened, err := database.Open(ctx, fixture.path, database.Options{MaxOpenConnections: 8})
	if err != nil {
		t.Fatalf("reopen reservation database: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	service := NewService(reopened, ServiceOptions{Now: func() time.Time { return fixture.now }})
	_, err = service.Reserve(ctx, ReserveInput{
		IdentityRef:       key.IdentityRef,
		Protocol:          "gh-session",
		OwnerJobID:        "job-identity-b",
		ProfileRevisionID: "profile-identity",
	})
	if !errors.Is(err, ErrReservationConflict) {
		t.Fatalf("cross-job rejected identity error=%v", err)
	}
	persisted, err := service.Get(ctx, key.IdentityRef)
	if err != nil {
		t.Fatalf("reload rejected reservation: %v", err)
	}
	if !reflect.DeepEqual(persisted, rejected) {
		t.Fatalf("persisted reservation=%#v want %#v", persisted, rejected)
	}
}

func TestTransitionUsesClosedCompareAndSwapStateMachine(t *testing.T) {
	fixture := newIdentityFixture(t)
	ctx := context.Background()
	key := ReservationKey{
		IdentityRef:       "identity-transition",
		Protocol:          "gh-session",
		OwnerJobID:        "job-identity-a",
		ProfileRevisionID: "profile-identity",
	}
	reserved, err := fixture.service.Reserve(ctx, ReserveInput(key))
	if err != nil {
		t.Fatalf("reserve transition identity: %v", err)
	}

	for _, input := range []TransitionInput{
		{ReservationKey: key, Expected: StateReserved, Target: StateReserved, ReasonCode: ReasonIdentityReserved},
		{ReservationKey: key, Expected: StateReserved, Target: StateConsumed, ReasonCode: ReasonDuplicateEmail},
		{ReservationKey: key, Expected: State("unknown"), Target: StateConsumed, ReasonCode: ReasonSessionCreated},
	} {
		if _, err := fixture.service.Transition(ctx, input); err == nil {
			t.Fatalf("invalid transition was accepted: %#v", input)
		}
	}
	unchanged, err := fixture.service.Get(ctx, key.IdentityRef)
	if err != nil || !reflect.DeepEqual(unchanged, reserved) {
		t.Fatalf("invalid transition changed reservation=%#v error=%v", unchanged, err)
	}

	fixture.now = fixture.now.Add(time.Minute)
	input := TransitionInput{
		ReservationKey: key,
		Expected:       StateReserved,
		Target:         StateConsumed,
		ReasonCode:     ReasonSessionCreated,
	}
	consumed, err := fixture.service.Transition(ctx, input)
	if err != nil {
		t.Fatalf("consume reservation: %v", err)
	}
	repeated, err := fixture.service.Transition(ctx, input)
	if err != nil {
		t.Fatalf("repeat consumed transition: %v", err)
	}
	if !reflect.DeepEqual(repeated, consumed) || consumed.State != StateConsumed ||
		consumed.ReasonCode != ReasonSessionCreated || consumed.UpdatedAt == consumed.CreatedAt {
		t.Fatalf("consumed reservation=%#v repeated=%#v", consumed, repeated)
	}
	_, err = fixture.service.Transition(ctx, TransitionInput{
		ReservationKey: key,
		Expected:       StateReserved,
		Target:         StateRejected,
		ReasonCode:     ReasonDuplicateEmail,
	})
	if !errors.Is(err, ErrStateConflict) {
		t.Fatalf("terminal transition error=%v", err)
	}
}

func TestReserveValidatesProvenanceAndNeverPersistsResolvedIdentityValues(t *testing.T) {
	fixture := newIdentityFixture(t)
	ctx := context.Background()
	invalid := []ReserveInput{
		{
			IdentityRef: "private.address@example.invalid", Protocol: "gh-session",
			OwnerJobID: "job-identity-a", ProfileRevisionID: "profile-identity",
		},
		{
			IdentityRef: "identity-wrong-protocol", Protocol: "mail-register",
			OwnerJobID: "job-identity-a", ProfileRevisionID: "profile-identity",
		},
		{
			IdentityRef: "identity-wrong-profile", Protocol: "gh-session",
			OwnerJobID: "job-identity-a", ProfileRevisionID: "profile-identity-other",
		},
	}
	for _, input := range invalid {
		if _, err := fixture.service.Reserve(ctx, input); err == nil {
			t.Fatalf("invalid reservation was accepted: %#v", input)
		} else if strings.Contains(err.Error(), input.IdentityRef) {
			t.Fatalf("reservation error leaked rejected identity input: %v", err)
		}
	}

	valid := ReserveInput{
		IdentityRef: "identity-one-per-job", Protocol: "gh-session",
		OwnerJobID: "job-identity-a", ProfileRevisionID: "profile-identity",
	}
	if _, err := fixture.service.Reserve(ctx, valid); err != nil {
		t.Fatalf("reserve valid identity: %v", err)
	}
	valid.IdentityRef = "identity-second-for-job"
	if _, err := fixture.service.Reserve(ctx, valid); !errors.Is(err, ErrReservationConflict) {
		t.Fatalf("second identity for job error=%v", err)
	}

	rows, err := fixture.database.QueryContext(ctx, "PRAGMA table_info(identity_reservations)")
	if err != nil {
		t.Fatalf("inspect identity reservation schema: %v", err)
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var index, notNull, primaryKey int
		var name, columnType string
		var defaultValue sql.NullString
		if err := rows.Scan(&index, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
			t.Fatalf("scan identity reservation column: %v", err)
		}
		columns = append(columns, name)
	}
	wantColumns := []string{
		"identity_ref", "protocol", "owner_job_id", "profile_revision_id",
		"state", "reason_code", "created_at", "updated_at",
	}
	if !reflect.DeepEqual(columns, wantColumns) {
		t.Fatalf("identity reservation columns=%#v want %#v", columns, wantColumns)
	}
	for _, forbidden := range []string{"email", "username", "password", "otp", "cookie", "proxy"} {
		if strings.Contains(strings.Join(columns, ","), forbidden) {
			t.Fatalf("identity reservation schema contains forbidden field %q", forbidden)
		}
	}
	assertReservationCount(t, fixture.database, 1)
}

func TestConcurrentReserveHasOneDurableOwner(t *testing.T) {
	fixture := newIdentityFixture(t)
	ctx := context.Background()
	const contenders = 24
	start := make(chan struct{})
	type outcome struct {
		jobID string
		err   error
	}
	outcomes := make(chan outcome, contenders)
	var waitGroup sync.WaitGroup
	for index := 0; index < contenders; index++ {
		jobID := "job-identity-a"
		if index%2 == 1 {
			jobID = "job-identity-b"
		}
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			<-start
			_, err := fixture.service.Reserve(ctx, ReserveInput{
				IdentityRef: "identity-concurrent", Protocol: "gh-session",
				OwnerJobID: jobID, ProfileRevisionID: "profile-identity",
			})
			outcomes <- outcome{jobID: jobID, err: err}
		}()
	}
	close(start)
	waitGroup.Wait()
	close(outcomes)

	winners := map[string]int{}
	conflicts := map[string]int{}
	for item := range outcomes {
		switch {
		case item.err == nil:
			winners[item.jobID]++
		case errors.Is(item.err, ErrReservationConflict):
			conflicts[item.jobID]++
		default:
			t.Fatalf("unexpected concurrent reservation error: %v", item.err)
		}
	}
	persisted, err := fixture.service.Get(ctx, "identity-concurrent")
	if err != nil {
		t.Fatalf("load concurrent reservation: %v", err)
	}
	loser := "job-identity-a"
	if persisted.OwnerJobID == loser {
		loser = "job-identity-b"
	}
	if winners[persisted.OwnerJobID] != contenders/2 || conflicts[loser] != contenders/2 ||
		winners[loser] != 0 || conflicts[persisted.OwnerJobID] != 0 {
		t.Fatalf("concurrent winners=%v conflicts=%v persisted=%#v", winners, conflicts, persisted)
	}
	assertReservationCount(t, fixture.database, 1)
}

type identityFixture struct {
	path     string
	database *sql.DB
	service  *Service
	now      time.Time
}

func newIdentityFixture(t *testing.T) *identityFixture {
	t.Helper()
	fixture := &identityFixture{
		path: filepath.Join(t.TempDir(), "identities.db"),
		now:  identityTestTime,
	}
	databaseHandle, err := database.Open(
		context.Background(), fixture.path, database.Options{MaxOpenConnections: 8},
	)
	if err != nil {
		t.Fatalf("open identity test database: %v", err)
	}
	fixture.database = databaseHandle
	t.Cleanup(func() { _ = databaseHandle.Close() })
	now := fixture.now.Format(time.RFC3339Nano)
	mustIdentityExec(t, databaseHandle, `
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES
			('profile-identity', 'identity', 'v1', '{}', ?, ?),
			('profile-identity-other', 'identity-other', 'v1', '{}', ?, ?)`,
		strings.Repeat("a", 64), now, strings.Repeat("b", 64), now,
	)
	for index, jobID := range []string{"job-identity-a", "job-identity-b", "job-identity-c"} {
		mustIdentityExec(t, databaseHandle, `
			INSERT INTO jobs
				(id, idempotency_key, protocol, job_type, profile_revision_id, state,
				 resolved_config_json, created_at, updated_at)
			VALUES (?, ?, 'gh-session', 'produce-session', 'profile-identity',
			        'queued', '{}', ?, ?)`,
			jobID, fmt.Sprintf("%064x", index+1), now, now,
		)
	}
	fixture.service = NewService(databaseHandle, ServiceOptions{
		Now: func() time.Time { return fixture.now },
	})
	return fixture
}

func assertReservationCount(t *testing.T, databaseHandle *sql.DB, want int) {
	t.Helper()
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM identity_reservations").Scan(&count); err != nil {
		t.Fatalf("count identity reservations: %v", err)
	}
	if count != want {
		t.Fatalf("identity reservation count=%d want %d", count, want)
	}
}

func mustIdentityExec(t *testing.T, databaseHandle *sql.DB, query string, arguments ...any) {
	t.Helper()
	if _, err := databaseHandle.ExecContext(context.Background(), query, arguments...); err != nil {
		t.Fatalf("seed identity fixture: %v", err)
	}
}
