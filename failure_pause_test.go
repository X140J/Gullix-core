package main

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

type acknowledgementReader struct {
	output *bytes.Buffer
	read   bool
}

func (r *acknowledgementReader) Read(p []byte) (int, error) {
	if !strings.Contains(r.output.String(), "按 Enter 键退出") {
		return 0, io.ErrUnexpectedEOF
	}
	r.read = true
	return strings.NewReader("\r\n").Read(p)
}

func TestFailurePausePromptsBeforeWaitingForEnter(t *testing.T) {
	var output bytes.Buffer
	input := &acknowledgementReader{output: &output}
	waitForFailureAcknowledgement(input, &output)
	if !input.read {
		t.Fatal("failure did not prompt and wait for acknowledgement")
	}
}

func TestFailurePauseReturnsOnClosedInput(t *testing.T) {
	var output bytes.Buffer
	waitForFailureAcknowledgement(strings.NewReader(""), &output)
	if !strings.Contains(output.String(), "按 Enter 键退出") {
		t.Fatal("missing acknowledgement prompt")
	}
}
