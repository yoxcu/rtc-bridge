// Package guard keeps a panic in call code from ending the process: that may be a text
// bridge, whose messages matter more than any call (SD82).
package guard

import (
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/rs/zerolog"
)

// ErrPanic is the error of a function that panicked and was recovered.
var ErrPanic = errors.New("internal error")

// Recover stops a panic, logs it and runs then (nil: nothing), whose own panic it stops
// too. It must be the deferred call itself: `defer guard.Recover(log, then)`; then does not
// run without a panic. The log has the panic's type and stack, not its value, which may
// quote what the peer sent. Defers registered before it run after it, and without a panic.
func Recover(log zerolog.Logger, then func()) {
	p := recover()
	if p == nil {
		return
	}
	log.Error().Str("type", fmt.Sprintf("%T", p)).Bytes("stack", debug.Stack()).Msg("panic in call code")
	if then != nil {
		defer Recover(log, nil)
		then()
	}
}
