// Package sig is the Signal 1:1 call protocol in pure Go (sg-plan, route B): RingRTC's
// signalling as seen by one linked device, ICE on pion, SRTP AES-256-GCM keyed by the
// X25519 exchange in the offer and answer, RTP data (accept, hangup, status) and Opus
// audio, as callee (an offer reported by OnIncoming) and as caller (Endpoint.Dial).
//
// It knows nothing of the Signal service: the application turns signalmeow's
// CallMessage into Messages and an Envelope (the Signal fork's
// pkg/connector/signalcalls, which cmd/sig-test uses too) and gives the Endpoint a Send function for the way
// back. wrb's root module never imports signalmeow or libsignalgo (TestNoSignalmeow).
//
// Shape: an Endpoint routes a device's call messages by call id to Calls; a Call is one
// call's state machine, owned by one goroutine; a connection is one remote device's
// ICE agent, SRTP contexts, RTP data and audio. RingRTC (signalapp/ringrtc) is the
// reference; comments cite it where a rule is not obvious.
//
// Goroutines: no exported code runs on a call's goroutine. Proceed, Accept, Hangup and
// Drop wait for it to have run them; Hangup and Drop return once the end is decided
// (Ended), not at Done, and at once on an ended call, so they cannot deadlock from any
// goroutine. Config.Send runs on the call's signalling goroutine, OnIncoming's function
// on the endpoint's.
//
// Ended and Done: Ended closes when the end is decided, and End is final from then on;
// Done closes later, once the connection is closed and the last signalling message went
// out. pkg/sigleg, the core's InboundLeg over a Call (sg3-plan SD46), waits on Ended
// (its Done) and on Accepted, never on timers of its own.
//
// The caller (sg4-plan SD57-SD63): Dial sends one Offer to every device of the callee
// and builds one connection per device that answers (forking); all of them share the
// offer's X25519 key and ICE credentials. The first device that has both accepted (by
// RTP data) and connected wins; the others get Hangup{ACCEPTED, k}. On a Call from Dial,
// Proceed and Accept are errors; Hangup is the cancel before the accept and the end
// after it; Accepted closes when the peer's accept came, Connected at the first
// device's ICE connect (it rings with media ready); PeerDevice and Remote are zero until
// the accept, then the winner's; Info's Offered is when the offer was queued, Proceeded
// the first answer, Connected the first connect, Accepted the win, and OfferAge is 0. A
// decline, Busy or NEED_PERMISSION from device k ends the call as EndDeclined,
// EndBusy or EndNeedPermission (k), and the matching hangup goes to the others; a glare
// lost to the callee's own offer is EndGlare. End.SentHangup says that we queued a
// hangup of any type (a failed send of it is only logged): for a caller every end but
// EndRemote, EndReplaced and a failed offer send. A Dial interrupted by ctx while its
// offer is being sent queues NORMAL behind it, which is lost if that send fails.
// pkg/sigleg's Outbound (sg4-plan SD65) is the core's OutboundLeg over a Call from Dial:
// it waits on Accepted and Ended, and sig-test -bridge's !call dials through it.
package sig
