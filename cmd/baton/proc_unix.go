//go:build unix

package main

import (
	"os/exec"
	"syscall"
)

func checkProcessControl() error { return nil }

// setProcessGroup puts a child in its own process group, so Ctrl-C in the
// terminal reaches only the supervisor, which then stops children in order.
func setProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func killProcess(cmd *exec.Cmd) error      { return cmd.Process.Signal(syscall.SIGKILL) }
func terminateProcess(cmd *exec.Cmd) error { return cmd.Process.Signal(syscall.SIGTERM) }
func stopProcess(cmd *exec.Cmd) error      { return cmd.Process.Signal(syscall.SIGSTOP) }
func continueProcess(cmd *exec.Cmd) error  { return cmd.Process.Signal(syscall.SIGCONT) }
