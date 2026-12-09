//go:build !unix

package main

import (
	"errors"
	"os/exec"
)

func checkProcessControl() error {
	return errors.New("the demo needs Unix signals (SIGKILL, SIGSTOP); run it on Linux or macOS, or in the container")
}

func setProcessGroup(*exec.Cmd)            {}
func killProcess(cmd *exec.Cmd) error      { return cmd.Process.Kill() }
func terminateProcess(cmd *exec.Cmd) error { return cmd.Process.Kill() }
func stopProcess(*exec.Cmd) error          { return errors.ErrUnsupported }
func continueProcess(*exec.Cmd) error      { return errors.ErrUnsupported }
