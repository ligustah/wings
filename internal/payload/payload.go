// Package payload holds the gzipped worker binaries compiled into a
// coordinator, one per platform. The generated coordinator main embeds them
// with //go:embed and registers each here through [Set].
package payload

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
)

// ErrNoPayload means this binary carries no worker; a coordinator built with
// plain `go build` has none, and the caller falls back to compiling one.
var ErrNoPayload = errors.New("wings: no embedded worker")

// ErrNoPlatform means workers are embedded, but none for the platform asked.
var ErrNoPlatform = errors.New("wings: no embedded worker for this platform")

// Meta describes an embedded worker.
type Meta struct {
	GOOS   string
	GOARCH string
	// Size is the uncompressed size in bytes.
	Size int64
}

func (m Meta) Platform() string { return m.GOOS + "/" + m.GOARCH }

var (
	mu      sync.RWMutex
	workers = map[string][]byte{}
)

// Set records the embedded worker for goos/goarch, replacing any before it.
func Set(gz []byte, goos, goarch string) {
	mu.Lock()
	defer mu.Unlock()
	if len(gz) == 0 {
		delete(workers, goos+"/"+goarch)
		return
	}
	workers[goos+"/"+goarch] = gz
}

// Platforms lists the platforms a worker is embedded for, sorted.
func Platforms() []string {
	mu.RLock()
	defer mu.RUnlock()
	return slices.Sorted(maps.Keys(workers))
}

// Get decompresses the worker embedded for platform ("linux/arm64") and returns
// its bytes and the gzip stream they came from.
func Get(platform string) (worker, gz []byte, m Meta, err error) {
	mu.RLock()
	gz, n := workers[platform], len(workers)
	mu.RUnlock()

	switch {
	case n == 0:
		return nil, nil, Meta{}, ErrNoPayload
	case len(gz) == 0:
		return nil, nil, Meta{}, fmt.Errorf("%w %s (embedded: %v)", ErrNoPlatform, platform, Platforms())
	}
	m.GOOS, m.GOARCH, _ = strings.Cut(platform, "/")
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		return nil, nil, m, fmt.Errorf("wings: decompress embedded worker: %w", err)
	}
	defer zr.Close()

	worker, err = io.ReadAll(zr)
	if err != nil {
		return nil, nil, m, fmt.Errorf("wings: decompress embedded worker: %w", err)
	}
	m.Size = int64(len(worker))
	return worker, gz, m, nil
}
