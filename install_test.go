package wings

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
)

const testBin = "wings/worker"

// shellMachine keeps uploaded files in memory and answers the two commands
// installWorker sends.
type shellMachine struct {
	stubMachine
	files    map[string][]byte
	uploads  []string
	noGunzip bool
}

func (m *shellMachine) Upload(_ context.Context, src io.Reader, size int64, remotePath string) error {
	b, err := io.ReadAll(io.LimitReader(src, size))
	if err != nil {
		return err
	}
	m.files[remotePath] = b
	m.uploads = append(m.uploads, remotePath)
	return nil
}

func (m *shellMachine) sum(p string) (string, error) {
	b, ok := m.files[p]
	if !ok {
		return "", errors.New("exit status 1")
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:]) + "  " + p + "\n", nil
}

func (m *shellMachine) Run(_ context.Context, cmd string) (string, error) {
	gzPath := testBin + ".gz"
	switch cmd {
	case "sha256sum " + shellQuote(testBin) + " 2>/dev/null":
		return m.sum(testBin)
	case fmt.Sprintf("gunzip -f %s && chmod 755 %s && sha256sum %s", shellQuote(gzPath), shellQuote(testBin), shellQuote(testBin)):
		if m.noGunzip {
			return "sh: gunzip: not found", errors.New("exit status 127")
		}
		zr, err := gzip.NewReader(bytes.NewReader(m.files[gzPath]))
		if err != nil {
			return "", err
		}
		raw, err := io.ReadAll(zr)
		if err != nil {
			return "", err
		}
		delete(m.files, gzPath)
		m.files[testBin] = raw
		return m.sum(testBin)
	}
	return "", fmt.Errorf("unexpected command %q", cmd)
}

func testImage(t *testing.T, raw []byte) *workerImage {
	t.Helper()
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(raw)
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	s := sha256.Sum256(raw)
	return &workerImage{blob: raw, size: int64(len(raw)), gz: gz.Bytes(), sha256: hex.EncodeToString(s[:])}
}

func TestInstallWorkerSendsItCompressed(t *testing.T) {
	raw := bytes.Repeat([]byte("worker binary "), 4096)
	m := &shellMachine{files: map[string][]byte{}}
	if err := installWorker(t.Context(), m, testImage(t, raw), testBin, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if len(m.uploads) != 1 || m.uploads[0] != testBin+".gz" {
		t.Fatalf("uploads = %v, want only the .gz", m.uploads)
	}
	if !bytes.Equal(m.files[testBin], raw) {
		t.Fatal("the unpacked worker differs from the image")
	}
}

func TestInstallWorkerSkipsAMachineThatHasIt(t *testing.T) {
	raw := []byte("same worker")
	m := &shellMachine{files: map[string][]byte{testBin: raw}}
	if err := installWorker(t.Context(), m, testImage(t, raw), testBin, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if len(m.uploads) != 0 {
		t.Fatalf("uploads = %v, want none", m.uploads)
	}
}

func TestInstallWorkerReplacesAStaleOne(t *testing.T) {
	raw := []byte("new worker")
	m := &shellMachine{files: map[string][]byte{testBin: []byte("old worker")}}
	if err := installWorker(t.Context(), m, testImage(t, raw), testBin, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m.files[testBin], raw) {
		t.Fatalf("worker = %q, want %q", m.files[testBin], raw)
	}
}

func TestInstallWorkerFallsBackToRawWithoutGunzip(t *testing.T) {
	raw := []byte("worker")
	m := &shellMachine{files: map[string][]byte{}, noGunzip: true}
	if err := installWorker(t.Context(), m, testImage(t, raw), testBin, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if got := m.uploads[len(m.uploads)-1]; got != testBin {
		t.Fatalf("last upload = %s, want the raw %s", got, testBin)
	}
	if !bytes.Equal(m.files[testBin], raw) {
		t.Fatal("the raw upload differs from the image")
	}
}

// loggingMachine is a machine whose worker left some output behind.
type loggingMachine struct {
	stubMachine
	log string
}

func (m loggingMachine) WorkerLog(context.Context, int) (string, error) { return m.log, nil }

// THE POINT: a worker that fails to come up is reported with what it said
// before it went, when its machine can show that, not only with a timeout.
func TestAFailedWorkerIsReportedWithItsOwnOutput(t *testing.T) {
	cause := errors.New("wings: worker on vm-1 never joined the cluster: context deadline exceeded")
	m := loggingMachine{stubMachine: stubMachine{id: "vm-1"}, log: "wings: create stream wings.jobs.w: the controller did not answer\n"}
	err := withWorkerLog(t.Context(), m, cause)
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), "the controller did not answer") {
		t.Fatalf("got %v", err)
	}
	if got := withWorkerLog(t.Context(), stubMachine{}, cause); got != cause {
		t.Fatalf("a machine that cannot show its worker's output changed the error: %v", got)
	}
}
