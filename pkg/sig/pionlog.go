package sig

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/pion/logging"
	"github.com/pion/stun/v3"
	"github.com/rs/zerolog"
)

// pionLogs feeds pion's own logs into zerolog, Warn and Error only: its debug and info
// lines are per connectivity check, far too many for a probe's log. A caller's agents
// share the offer's broadcast candidates and credentials, so they routinely get checks
// from callee devices they are not bound to, and from their own before their start:
// pion's Warn for those is Debug for a caller's agents only (SD64).
type pionLogs struct {
	z      zerolog.Logger
	caller bool
	sends  *sendErrors
}

func (f pionLogs) NewLogger(scope string) logging.LeveledLogger {
	return pionLogger{z: f.z.With().Str("pion", scope).Logger(), caller: f.caller, sends: f.sends}
}

// wrongUsername is the start of pion's Warn for a check with another agent's ufrag
// (ice/agent.go:1768).
const wrongUsername = "Discard request with wrong username"

type pionLogger struct {
	z      zerolog.Logger
	caller bool
	sends  *sendErrors
}

func (pionLogger) Trace(string)          {}
func (pionLogger) Tracef(string, ...any) {}
func (pionLogger) Debug(string)          {}
func (pionLogger) Debugf(string, ...any) {}
func (pionLogger) Info(string)           {}

// Infof is dropped, but a check that could not be sent is counted: pion reports it nowhere
// else, and through a relay it names the TURN server's refusal.
func (l pionLogger) Infof(format string, args ...any) {
	if l.sends == nil || len(args) == 0 || !strings.HasPrefix(format, sendFailed) {
		return
	}
	if err, ok := args[0].(error); ok {
		l.sends.add(err)
	}
}

func (l pionLogger) Warn(msg string) { l.warn(msg, msg) }
func (l pionLogger) Warnf(format string, args ...any) {
	l.warn(format, fmt.Sprintf(format, args...))
}

func (l pionLogger) warn(format, msg string) {
	if l.caller && strings.HasPrefix(format, wrongUsername) {
		l.z.Debug().Msg(msg)
		return
	}
	l.z.Warn().Msg(msg)
}
func (l pionLogger) Error(msg string) { l.z.Error().Msg(msg) }
func (l pionLogger) Errorf(format string, args ...any) {
	l.z.Error().Msg(fmt.Sprintf(format, args...))
}

// sendFailed is the start of pion's Info for a packet a candidate could not send
// (ice/candidate_base.go:471).
const sendFailed = "Failed to send packet"

// sendErrors counts an agent's failed sends by reason, never with an address.
type sendErrors struct {
	mu sync.Mutex
	n  map[string]int
}

func (s *sendErrors) add(err error) {
	why := "other"
	var refused *stun.TurnError
	switch {
	case errors.As(err, &refused):
		why = fmt.Sprintf("TURN %s %d", refused.StunMessageType.Method, refused.ErrorCodeAttr.Code)
	case strings.Contains(err.Error(), "all retransmissions failed"):
		why = "TURN no answer"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.n == nil {
		s.n = map[string]int{}
	}
	s.n[why]++
}

// list is the counts, sorted: ["TURN CreatePermission 403: 7"].
func (s *sendErrors) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.n))
	for _, why := range slices.Sorted(maps.Keys(s.n)) {
		out = append(out, fmt.Sprintf("%s: %d", why, s.n[why]))
	}
	return out
}
