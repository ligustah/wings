package wings

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/ligustah/wings/internal/payload"
)

type platformMachine struct {
	Machine
	platform string
}

func (m platformMachine) Platform() string { return m.platform }

func embedFakeWorker(t *testing.T, platform string) string {
	t.Helper()
	raw := []byte("worker for " + platform)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(raw)
	zw.Close()
	goos, goarch, _ := strings.Cut(platform, "/")
	payload.Set(gz.Bytes(), goos, goarch)
	t.Cleanup(func() { payload.Set(nil, goos, goarch) })
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// THE POINT: a coordinator carrying workers for several platforms deploys each
// machine the one for its own, and refuses a platform it carries none for
// rather than sending the wrong binary.
func TestEachMachineGetsTheWorkerForItsPlatform(t *testing.T) {
	amd := embedFakeWorker(t, "linux/amd64")
	arm := embedFakeWorker(t, "linux/arm64")
	c := &Cluster{log: slog.New(slog.DiscardHandler)}

	for _, tc := range []struct {
		m    Machine
		want string
	}{
		{platformMachine{platform: "linux/arm64"}, arm},
		{platformMachine{platform: "linux/amd64"}, amd},
		{stubMachine{}, amd},
	} {
		img, err := c.workerImage(t.Context(), c.platformOf(tc.m))
		if err != nil {
			t.Fatalf("%s: %v", c.platformOf(tc.m), err)
		}
		if img.sha256 != tc.want {
			t.Errorf("%s got the wrong worker", c.platformOf(tc.m))
		}
		r, err := img.open()
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(r)
		r.Close()
		if !strings.HasSuffix(string(raw), c.platformOf(tc.m)) || int64(len(raw)) != img.size {
			t.Errorf("%s: uncompressed image %q, size %d", c.platformOf(tc.m), raw, img.size)
		}
	}

	_, err := c.workerImage(t.Context(), c.platformOf(platformMachine{platform: "linux/riscv64"}))
	if err == nil || !strings.Contains(err.Error(), "wings build -worker linux/amd64,linux/arm64,linux/riscv64") {
		t.Errorf("a platform with no worker: %v, want a refusal saying how to embed one", err)
	}
}

// THE POINT: a machine that does not say its platform gets the one worker
// embedded, whatever platform that is.
func TestAMachineThatDoesNotSayGetsTheOnlyWorker(t *testing.T) {
	arm := embedFakeWorker(t, "linux/arm64")
	c := &Cluster{log: slog.New(slog.DiscardHandler)}
	img, err := c.workerImage(t.Context(), c.platformOf(stubMachine{}))
	if err != nil {
		t.Fatal(err)
	}
	if img.sha256 != arm {
		t.Error("a machine that did not say its platform did not get the only worker embedded")
	}
}
