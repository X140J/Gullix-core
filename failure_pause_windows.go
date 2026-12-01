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
