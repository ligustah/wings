//go:build !unix

package wings

import "log/slog"

// dumpGoroutinesOnSignal does nothing where there is no SIGUSR1.
func dumpGoroutinesOnSignal(*slog.Logger) {}
