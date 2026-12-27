package sig

import (
	"crypto/ecdh"

	"github.com/pion/ice/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// connection is one remote device's media path: its ICE agent, SRTP contexts, RTP data
// and audio (sg-plan SD7). The call goroutine owns it: every method but stats and the
// video ones is called from there. What the connection learns comes back as connEvents, which the call runs
// on its goroutine too.
type connection interface {
	// local is our V4: the public key, ICE credentials and codecs for the answer (or,
	// as caller, the offer).
	local() ConnParams
	// start derives the SRTP keys from the remote V4 and the peer device's identity key
	// and starts ICE with its credentials; candidates are gathered from construction on.
	start(remote ConnParams, peer IdentityKey) error
	// addRemote adds a parsed remote candidate; only after start.
	addRemote(c Candidate) error
	// accept sends the callee's accept by RTP data, re-sent every second, and starts
	// media both ways (SD10).
	accept() error
	// startMedia starts media both ways without sending anything: the caller's half of
	// the accept, once the peer's accepted came (SD59).
	startMedia()
	// setCamera sends our camera's state by RTP data (SenderStatus).
	setCamera(on bool)
	// sendVideo sends one VP8 frame. Like setCamera and requestKeyframe it is safe from
	// any goroutine.
	sendVideo(f media.VideoFrame) error
	// requestKeyframe asks for a key frame of the peer's video with its next packet.
	requestKeyframe()
	// hangup merges a hangup into the RTP data state and sends it at once.
	hangup(t HangupType, device DeviceID)
	// close stops ICE, media and timers; it returns when no goroutine of it is left.
	close()
	// stats returns the counters since the previous call; safe from any goroutine.
	stats() Stats
}

// connConfig is what a connection is built from.
type connConfig struct {
	role     role
	callID   CallID
	device   DeviceID     // the remote device; 0 for a caller's parent before the first answer
	identity IdentityKey  // our own; start takes the peer's (SD58)
	local    *localParams // a caller's shared key and credentials; nil = the connection's own
	servers  []ICEServer
	relay    bool // RelayOnly
	rtcp     RTCPMode
	timers   timers
	clock    media.Clock
	log      zerolog.Logger
	audioOut media.Sink   // decoded inbound audio (the call's ring)
	play     media.Source // our audio, pulled after the accept
	video    *videoHooks  // nil = no video
	events   func(connEvent)
	iceOpts  []ice.AgentOption // tests: loopback only, renomination
}

// localParams is our side of an outgoing call, shared by every connection of it (SD58):
// one X25519 key and one set of ICE credentials, so one offer serves every callee device.
// The first connection built with an empty one fills it; the others reuse it. Each drops
// its own pointer at close, which never affects the others; clear drops the call's.
type localParams struct {
	key    *ecdh.PrivateKey
	params ConnParams // our V4: the key's public half, ufrag, pwd, codecs
}

func (l *localParams) clear() { l.key = nil }

// connFactory builds a connection; tests pass a fake.
type connFactory func(cc connConfig) (connection, error)

// iceState is the part of the ICE connection state a call acts on.
type iceState uint8

const (
	iceChecking iceState = iota + 1
	iceConnected
	iceDisconnected
	iceFailed
	iceClosed
)

func (s iceState) String() string {
	return [...]string{"", "checking", "connected", "disconnected", "failed", "closed"}[s]
}

type connEventKind uint8

const (
	evCandidate connEventKind = iota + 1 // a local candidate to signal
	evICE                                // the ICE state changed
	evPair                               // the selected pair changed
	evData                               // an RTP data message arrived (after its timestamp and size checks)
	evReady                              // the first inbound audio packet was decoded
	evSound                              // the first that was more than silence (media.IsSound)
	evDiagnosis                          // SD13's key diagnosis ran
	evPanic                              // its code panicked: the call cannot go on
)

// connEvent is one thing a connection tells its call.
type connEvent struct {
	kind          connEventKind
	opaque        []byte   // evCandidate: the IceCandidate to send
	state         iceState // evICE
	local, remote string   // evPair: "relay udp4", …
	data          dataMessage
	text          string // evDiagnosis
}
