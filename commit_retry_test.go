package wings

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ligustah/durable_streams/dswire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// scriptedTx answers Commit from a script, then succeeds.
type scriptedTx struct {
	dswire.Tx
	answers []error
	calls   int
}

func (t *scriptedTx) Commit(context.Context) error {
	t.calls++
	if len(t.answers) == 0 {
		return nil
	}
	err := t.answers[0]
	t.answers = t.answers[1:]
	return err
}

// THE POINT: a commit a broker turns away for now — it has just taken over the
// transaction's coordinator, or has not caught up after a restart — is sent
// again until it is taken; any other failure is returned at once. Seen for
// real: a restarted p2p coordinator's first commit refused, failing its run.
func TestACommitTurnedAwayForNowIsSentAgain(t *testing.T) {
	takenOver := fmt.Errorf("this broker has just taken over the coordinator: %w", dswire.ErrTransactionNotFinalized)
	behind := status.Error(codes.Unavailable, "this broker has not caught up with the cluster yet; retry")
	tx := &scriptedTx{answers: []error{takenOver, behind, takenOver}}
	if err := commitTx(t.Context(), tx); err != nil || tx.calls != 4 {
		t.Fatalf("got %v after %d commits; want success on the fourth", err, tx.calls)
	}

	refused := status.Error(codes.FailedPrecondition, "no open transaction for this transactional_id")
	tx = &scriptedTx{answers: []error{refused}}
	if err := commitTx(t.Context(), tx); !errors.Is(err, refused) || tx.calls != 1 {
		t.Fatalf("got %v after %d commits; want the refusal after one", err, tx.calls)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	tx = &scriptedTx{answers: []error{behind, behind}}
	if err := commitTx(ctx, tx); err == nil || tx.calls != 1 {
		t.Fatalf("got %v after %d commits; want one once the caller has given up", err, tx.calls)
	}

	// Decided, even when what cut its completion short looks like a refusal for
	// now: sending it again could only be refused, and read as not committed.
	decidedBehind := fmt.Errorf("%w: %w", dswire.ErrCommitDecided, behind)
	tx = &scriptedTx{answers: []error{decidedBehind, refused}}
	if err := commitTx(t.Context(), tx); !decided(err) || tx.calls != 1 {
		t.Fatalf("got %v after %d commits; want the decided commit reported after one", err, tx.calls)
	}
}

// THE POINT: a write is sent again only while a broker turns it away
// unexecuted for not having caught up; a bare Unavailable may have landed, so it
// is returned, as is any other failure.
func TestAWriteIsResentOnlyWhileRefusedUnexecuted(t *testing.T) {
	behind := fmt.Errorf("append x/0: %w", dswire.ErrNotCaughtUp)
	lost := status.Error(codes.Unavailable, "connection reset")
	script := func(errs ...error) func() (int, error) {
		return func() (int, error) {
			if len(errs) == 0 {
				return 1, nil
			}
			err := errs[0]
			errs = errs[1:]
			return 0, err
		}
	}

	calls := 0
	op := script(behind, behind)
	if v, err := patiently(t.Context(), notCaughtUp, func() (int, error) { calls++; return op() }); err != nil || v != 1 || calls != 3 {
		t.Fatalf("got %d %v after %d tries; want success on the third", v, err, calls)
	}
	calls = 0
	op = script(lost)
	if _, err := patiently(t.Context(), notCaughtUp, func() (int, error) { calls++; return op() }); !errors.Is(err, lost) || calls != 1 {
		t.Fatalf("got %v after %d tries; a write that may have landed is not resent", err, calls)
	}
	calls = 0
	op = script(lost, lost)
	if _, err := patiently(t.Context(), unavailable, func() (int, error) { calls++; return op() }); err != nil || calls != 3 {
		t.Fatalf("got %v after %d tries; a read is retried past any Unavailable", err, calls)
	}
}

// THE POINT: a write refused for too few in-sync copies waits for as long as a
// replica takes to catch up, which outlasts the usual retry bound, until its
// caller gives up; with a caller that never can, the bound still holds.
func TestAWriteBelowTheInSyncFloorWaitsUntilItsCallerGivesUp(t *testing.T) {
	defer func(n int) { refusalRetries = n }(refusalRetries)
	refusalRetries = 2
	floor := fmt.Errorf("append x/0: %w", dswire.ErrBelowInSyncFloor)
	refusals := func(n int, calls *int) func() (int, error) {
		return func() (int, error) {
			if *calls++; *calls <= n {
				return 0, floor
			}
			return 1, nil
		}
	}

	calls := 0
	if v, err := patiently(t.Context(), turnedAway, refusals(5, &calls)); err != nil || v != 1 || calls != 6 {
		t.Fatalf("got %d %v after %d tries; want success once the set recovers, past the bound", v, err, calls)
	}
	calls = 0
	if _, err := patiently(context.Background(), turnedAway, refusals(5, &calls)); !errors.Is(err, dswire.ErrBelowInSyncFloor) || calls != 2 {
		t.Fatalf("got %v after %d tries; want the bound kept under a context that cannot end", err, calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	calls = 0
	op := refusals(1000, &calls)
	_, err := patiently(ctx, turnedAway, func() (int, error) {
		if calls == 4 {
			cancel()
		}
		return op()
	})
	if !errors.Is(err, dswire.ErrBelowInSyncFloor) || calls != 5 {
		t.Fatalf("got %v after %d tries; want it to stop once its caller gives up", err, calls)
	}
}

// THE POINT: from three copies up, a write needs two of them in sync; at two,
// requiring both would stop every write on any single loss.
func TestTheInSyncFloorNeedsTwoCopiesFromThreeUp(t *testing.T) {
	for rf, want := range map[int]int32{1: 0, 2: 0, 3: 2, 5: 2} {
		if got := inSyncFloor(rf); got != want {
			t.Errorf("inSyncFloor(%d) = %d, want %d", rf, got, want)
		}
	}
}
