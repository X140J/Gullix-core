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

package tui

import "io"

// clearTerminalScreen runs after the UI loop has restored the terminal and all
// application renderers have stopped. Clear only the viewport, not scrollback.
func clearTerminalScreen(w io.Writer) {
	_, _ = io.WriteString(w,
		"\x1b[0m"+ // reset styles before clearing
			"\x1b[r"+ // reset scrolling region
			"\x1b[?1006l\x1b[?1002l"+ // disable mouse reporting
			"\x1b[>4;0m"+ // reset modifyOtherKeys
			"\x1b[?25h"+ // show cursor
			"\x1b[2J\x1b[H", // clear viewport and move cursor home
	)
}
