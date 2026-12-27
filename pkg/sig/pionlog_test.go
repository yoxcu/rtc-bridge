package sig

import (
	"bytes"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// pion's Warn for a check with another agent's ufrag is Debug for a caller's agents only
// (SD64); every other Warn, and a callee's, stays Warn.
func TestPionLogsCallerDowngrade(t *testing.T) {
	for _, c := range []struct {
		caller bool
		format string
		want   string
	}{
		{true, wrongUsername + " from (%s), %v", `"level":"debug"`},
		{false, wrongUsername + " from (%s), %v", `"level":"warn"`},
		{true, "Failed to discover mDNS candidate %s: %v", `"level":"warn"`},
	} {
		var buf bytes.Buffer
		l := pionLogs{z: zerolog.New(&buf), caller: c.caller}.NewLogger("ice")
		l.Warnf(c.format, "192.0.2.1:5000", "username mismatch")
		if out := buf.String(); !strings.Contains(out, c.want) || !strings.Contains(out, `"pion":"ice"`) {
			t.Errorf("caller %v, %q: %s", c.caller, c.format, out)
		}
	}
	var buf bytes.Buffer
	pionLogs{z: zerolog.New(&buf), caller: true}.NewLogger("ice").Warn(wrongUsername)
	if !strings.Contains(buf.String(), `"level":"debug"`) {
		t.Errorf("Warn: %s", buf.String())
	}
}
