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
