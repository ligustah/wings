package wings

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

// A substrate warning that wings' own deletes explain is kept for debugging but
// not shown as a warning; any other substrate warning still is.
func TestAnExpectedSubstrateWarningIsDemoted(t *testing.T) {
	var buf bytes.Buffer
	log := streamLogger(slog.New(slog.NewTextHandler(&buf, nil)))
	log.Warn("a participant's stream was deleted, so its marker has nowhere to go; the transaction settles without it", "tx", "t")
	log.Warn("something else went wrong")
	out := buf.String()
	if strings.Contains(out, "nowhere to go") {
		t.Fatalf("an expected warning was shown:\n%s", out)
	}
	if !strings.Contains(out, "something else went wrong") {
		t.Fatalf("an unexpected warning was hidden:\n%s", out)
	}

	buf.Reset()
	log = streamLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	log.Warn("a participant's stream was deleted, so its marker has nowhere to go; the transaction settles without it")
	if !strings.Contains(buf.String(), "level=DEBUG") {
		t.Fatalf("an expected warning is not kept at debug:\n%s", buf.String())
	}
}
