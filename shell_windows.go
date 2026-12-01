package wings

import (
	"context"
	"os/exec"
	"syscall"
)

// shellCommand runs command through cmd. The command line is passed as is:
// cmd does not parse the quoting Go would add to an argument.
func shellCommand(ctx context.Context, command string) *exec.Cmd {
	c := exec.CommandContext(ctx, "cmd")
	c.SysProcAttr = &syscall.SysProcAttr{CmdLine: "cmd /C " + command}
	return c
}
