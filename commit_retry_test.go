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
}

// THE POINT: a write is sent again only while a broker turns it away
// unexecuted for not having caught up; a bare Unavailable may have landed, so it
// is returned, as is any other failure.
func TestAWriteIsResentOnlyWhileRefusedUnexecuted(t *testing.T) {
	behind := status.Error(codes.Unavailable, "this broker has not caught up with the cluster yet, so it cannot say how many copies of x/0 are in sync; retry")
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
