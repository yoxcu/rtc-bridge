package bridge

import (
	"strings"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// Network is what the core knows about the far side's network. The zero value is
// WhatsApp: CallOptions.defaults fills an empty Name with it, and its video is H.264.
type Network struct {
	Name string // in notices, reasons and logs: "WhatsApp", "Signal"
	// Codec is the far side's video, both ways: our camera track's codec, and whether the
	// Matrix camera, always VP8, is transcoded for it or passed on as it is.
	Codec media.VideoCodec
	// DialTimeout is how long an outgoing call rings unanswered before the core ends it:
	// longer than the network's own limit, so only the fallback for a lost end. Zero is
	// DefaultDialTimeout.
	DialTimeout time.Duration
}

// defaults gives the zero Network WhatsApp's name, the network the core was built for.
func (n *Network) defaults() {
	if n.Name == "" {
		n.Name = "WhatsApp"
	}
	if n.DialTimeout <= 0 {
		n.DialTimeout = DefaultDialTimeout
	}
}

// reason is a far-side reason: the lower-case name before the leg's EndReason
// ("whatsapp: hung up by the peer", "signal: hangup"), the one spelling of the prefix.
func (n Network) reason(endReason string) string {
	return strings.ToLower(n.Name) + ": " + endReason
}
