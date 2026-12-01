//go:build !windows

package wings

import (
	"context"
	"os/exec"
)

// shellCommand runs command through sh.
func shellCommand(ctx context.Context, command string) *exec.Cmd {
	return exec.CommandContext(ctx, "sh", "-c", command)
}
