/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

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
