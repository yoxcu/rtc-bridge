package sig

import (
	"context"
	"time"

	"github.com/pion/ice/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// ICEServer is one STUN or TURN server group, as /v2/calling/relays returns it.
type ICEServer struct {
	URLs                 []string
	Username, Credential string
}

// RTCPMode is what RTCP we send (SD16).
type RTCPMode uint8

const (
	RTCPNone            RTCPMode = iota // no RTCP of ours without video (the first probe sessions)
	RTCPReceiverReports                 // reports about the peer's audio, every 5 s after the accept (with video, 1 s)
)

// Config is an Endpoint's: our linked device and the way out.
type Config struct {
	Device   DeviceID    // ours
	Identity IdentityKey // our ACI identity key
	// Send is the signalling transport. pkg/sig calls it from one goroutine per call, one
	// message at a time, in order, with a 15 s deadline.
	Send func(ctx context.Context, to Peer, m Message) error
	// ICEServers are the servers of the calls offered until Endpoint.SetICEServers
	// replaces them; each call keeps the ones of its offer.
	ICEServers []ICEServer
	RelayOnly  bool
	RTCP       RTCPMode
	Video      bool // take and send VP8 video (Call.SetVideo); false ignores video
	Log        zerolog.Logger

	// For tests: short timers, a fake connection, a fake clock for the media pacers.
	timers  timers      // zero = defaultTimers
	newConn connFactory // nil = the pion connection
	clock   media.Clock // nil = the wall clock
	iceOpts []ice.AgentOption
}

// timers are every protocol timer in one place (SD17).
type timers struct {
	offerMaxAge     time.Duration // an older offer is ignored (rr/core/call_manager.rs:68, :338-345)
	ring            time.Duration // from the offer's arrival to the accept (call_manager.rs:69)
	dataResend      time.Duration // the RTP data state is re-sent this often (rr/core/connection.rs:65-72)
	iceDisconnected time.Duration // pion: no traffic this long is "disconnected"…
	iceFailed       time.Duration // …and this much longer "failed"; also the checking limit
	icePairs        time.Duration // not connected this long after the start: the pairs are logged once
	pending         time.Duration // messages before their offer are kept this long
	send            time.Duration // one signalling send's deadline (Desktop's)
	rtcpInterval    time.Duration // receiver report interval (libwebrtc's audio interval)
	videoReports    time.Duration // the reports' interval with video (libwebrtc's video interval, rtcp_receiver.cc:85)
	videoFeedback   time.Duration // transport-wide feedback and NACK repeats (libwebrtc's default interval)
}

var defaultTimers = timers{
	offerMaxAge:     60 * time.Second,
	ring:            60 * time.Second,
	dataResend:      time.Second,
	iceDisconnected: 5 * time.Second,
	iceFailed:       25 * time.Second, // 30 s in all, libwebrtc's ice_inactive
	icePairs:        5 * time.Second,
	pending:         60 * time.Second,
	send:            15 * time.Second,
	rtcpInterval:    5 * time.Second,
	videoReports:    time.Second,
	videoFeedback:   100 * time.Millisecond,
}
