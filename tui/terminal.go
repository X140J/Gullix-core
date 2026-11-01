package tui

import (
	"fmt"
	"io"
)

// cleanupTerminal restores terminal modes. The TUI library owns alternate-screen
// restoration; clearing here would erase the user's normal terminal contents.
// It is intentionally idempotent so callers can use it during error cleanup.
func cleanupTerminal(w io.Writer) {
	if w == nil {
		return
	}
	_, _ = fmt.Fprint(w,
		"\x1b[0m"+ // reset styles
			"\x1b[r"+ // reset scrolling region
			"\x1b[?1006l"+ // disable SGR mouse mode
			"\x1b[?1002l"+ // disable mouse tracking
			"\x1b[>4;0m"+ // reset modifyOtherKeys
			"\x1b[?25h", // show the cursor
	)
}
