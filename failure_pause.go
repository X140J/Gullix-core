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
