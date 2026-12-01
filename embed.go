package wings

import "github.com/ligustah/wings/internal/payload"

// SetEmbeddedWorker registers a gzip-compressed worker binary compiled for
// goos/goarch, one per platform. `wings build` generates a coordinator that
// calls this; supply the bytes yourself only if you build your own main.
func SetEmbeddedWorker(gz []byte, goos, goarch string) {
	payload.Set(gz, goos, goarch)
}

// EmbeddedWorkers lists the platforms ("linux/arm64") of the workers built into
// this binary. It is empty for a coordinator built with plain `go build`, which
// cross-compiles a worker at dispatch time instead.
func EmbeddedWorkers() []string { return payload.Platforms() }
