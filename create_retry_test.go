package wings

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// THE POINT: a change the controller did not answer in time, or turned away
// before submitting it, is sent again until it is answered; any other failure
// is returned at once.
func TestRetryUnansweredResendsOnlyUnansweredChanges(t *testing.T) {
	unanswered := fmt.Errorf("create stream x: the controller did not answer within 10s: %w",
		status.Error(codes.DeadlineExceeded, "deadline exceeded"))

	calls := 0
	err := retryUnanswered(t.Context(), func() error {
		calls++
		if calls < 3 {
			return unanswered
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("got %v after %d calls, want success on the third", err, calls)
	}

	notQueued := fmt.Errorf("place stream x in the cluster catalog: %w",
		status.Error(codes.Unavailable, "propose: timed out enqueuing operation"))
	calls = 0
	err = retryUnanswered(t.Context(), func() error {
		calls++
		if calls < 2 {
			return notQueued
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatalf("got %v after %d calls, want success once the catalog took it", err, calls)
	}

	refused := status.Error(codes.InvalidArgument, "bad declaration")
	calls = 0
	err = retryUnanswered(t.Context(), func() error { calls++; return refused })
	if !errors.Is(err, refused) || calls != 1 {
		t.Fatalf("got %v after %d calls, want the refusal after one", err, calls)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	calls = 0
	err = retryUnanswered(ctx, func() error { calls++; return unanswered })
	if err == nil || calls != 1 {
		t.Fatalf("got %v after %d calls, want one try once the caller has given up", err, calls)
	}
}
