package sigleg

import (
	"sync"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

var (
	_ OutCall            = (*sig.Call)(nil)
	_ bridge.OutboundLeg = (*Outbound)(nil)
)

// Outbound is an outgoing Signal call (Endpoint.Dial's) as the core's OutboundLeg
// (sg4-plan SD65). Its Done is the call's Ended. A decline or Busy from any callee
// device is bridge.CalleeRejected (the core's Declined; sg2-plan question 5: busy is
// declined), a NEED_PERMISSION is Refused (Failed). The core's Dialer gets it from Dial
// once the offer went out; a failed send is Dial's error, not a leg.
type Outbound struct {
	callMedia
	log      zerolog.Logger
	rejected sync.Once // the decline's log line, once
}

// NewOutbound makes the call from Dial the core's leg; log is the call's.
func NewOutbound(c OutCall, log zerolog.Logger) *Outbound {
	o := &Outbound{log: log}
	o.init(c, log)
	return o
}

// Accepted closes when the callee's accept came (pkg/sig: the first device both
// accepted and connected).
func (o *Outbound) Accepted() <-chan struct{} { return o.c.Accepted() }

// Refused is, after Done, whether the callee's client refused the call
// (NEED_PERMISSION: a message request).
func (o *Outbound) Refused() bool { return o.c.End().Kind == sig.EndNeedPermission }

// Hangup is the core's cancel before the accept and its end after it: NORMAL to every
// device of the callee. It returns once the end is decided.
func (o *Outbound) Hangup(reason string) { o.c.Hangup(reason) }

// Done closes once the end is decided (sig.Call's Ended); EndReason is final then.
func (o *Outbound) Done() <-chan struct{} { return o.c.Ended() }

// EndReason is bridge.CalleeRejected for a decline or a Busy from a callee device (the
// device and kind are logged once), else pkg/sig's text of the end ("ring timeout,
// hangup sent", "needs permission (1) via signalling, hangup sent", "remote hangup via
// rtp data"); "" before the end.
func (o *Outbound) EndReason() string {
	e := o.c.End()
	switch e.Kind {
	case 0:
		return ""
	case sig.EndDeclined, sig.EndBusy:
		o.rejected.Do(func() {
			o.log.Info().Stringer("end", e.Kind).Uint32("device", uint32(e.Device)).Str("via", e.Via).
				Msg("signal call rejected by the callee")
		})
		return bridge.CalleeRejected
	}
	return e.String()
}
