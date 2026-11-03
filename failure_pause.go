package main

import (
	"bufio"
	"fmt"
	"io"
)

// waitForFailureAcknowledgement keeps an interactive error visible.
func waitForFailureAcknowledgement(input io.Reader, output io.Writer) {
	if _, err := fmt.Fprint(output, "\n按 Enter 键退出……"); err != nil {
		return
	}
	_, _ = bufio.NewReader(input).ReadString('\n')
}
