package main

import (
	"os"

	"golang.org/x/sys/windows"
)

// pauseOnFailure only waits when Windows has interactive input and output.
// Services, pipes and redirected execution must retain unattended failure exits.
func pauseOnFailure() {
	var mode uint32
	if windows.GetConsoleMode(windows.Handle(os.Stdin.Fd()), &mode) != nil {
		return
	}
	if windows.GetConsoleMode(windows.Handle(os.Stderr.Fd()), &mode) != nil {
		return
	}
	waitForFailureAcknowledgement(os.Stdin, os.Stderr)
}
