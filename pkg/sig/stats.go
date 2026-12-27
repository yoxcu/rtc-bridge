package sig

import (
	"strconv"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// EndKind says why a call ended. The *Elsewhere kinds are a callee's, the four after
// EndReplaced a caller's (SD61).
type EndKind uint8

const (
	EndLocal             EndKind = iota + 1 // Hangup
	EndDropped                              // Drop
	EndRemote                               // the peer's NORMAL (or an unexpected type)
	EndAcceptedElsewhere                    // the caller's ACCEPTED: another of our devices answered
	EndDeclinedElsewhere                    // DECLINED: another of our devices declined
	EndBusyElsewhere                        // BUSY: another of our devices was busy
	EndTimeout                              // the 60 s ring timer
	EndICEFailed                            // ICE never connected, or failed for 30 s
	EndReplaced                             // the same peer device called again
	EndDeclined                             // a callee device's NORMAL before the accept
	EndBusy                                 // a callee device's Busy
	EndNeedPermission                       // a callee device's NEED_PERMISSION: its client refused the call
	EndGlare                                // the callee called us meanwhile, and its call won
)

func (k EndKind) String() string {
	switch k {
	case EndLocal:
		return "local hangup"
	case EndDropped:
		return "dropped"
	case EndRemote:
		return "remote hangup"
	case EndAcceptedElsewhere:
		return "accepted on another device"
	case EndDeclinedElsewhere:
		return "declined on another device"
	case EndBusyElsewhere:
		return "busy on another device"
	case EndTimeout:
		return "ring timeout"
	case EndICEFailed:
		return "ICE failed"
	case EndReplaced:
		return "replaced by a new call"
	case EndDeclined:
		return "declined"
	case EndBusy:
		return "busy"
	case EndNeedPermission:
		return "needs permission"
	case EndGlare:
		return "glare"
	}
	return "end(" + strconv.Itoa(int(k)) + ")"
}

// End is how a call ended; Call.End returns it once Ended is closed.
type End struct {
	Kind       EndKind
	Device     DeviceID // the device of an *Elsewhere, EndDeclined, EndBusy or EndNeedPermission end
	Reason     string   // Hangup's or Drop's reason
	Via        string   // "signalling" or "rtp data" for a received hangup
	SentHangup bool     // whether we queued a hangup, of any type; a failed send of it is only logged
}

func (e End) String() string {
	s := e.Kind.String()
	switch e.Kind {
	case EndAcceptedElsewhere, EndDeclinedElsewhere, EndBusyElsewhere, EndDeclined, EndBusy, EndNeedPermission:
		s += " (" + strconv.Itoa(int(e.Device)) + ")"
	}
	if e.Via != "" {
		s += " via " + e.Via
	}
	if e.Reason != "" {
		s += ": " + e.Reason
	}
	if e.SentHangup {
		s += ", hangup sent"
	}
	return s
}

// Stream is an inbound RTP stream's key.
type Stream struct {
	SSRC uint32
	PT   uint8
}

// Stats are a call's counters since the previous Stats call.
type Stats struct {
	Rx         media.RingStats   // the peer's audio ring
	Stream     media.StreamStats // the peer's Opus: lost, FEC, PLC, DTX
	Reorder    media.ReorderStats
	In         map[Stream]int // inbound RTP by SSRC and PT (audio, RTP data, video, anything)
	Frames     map[int]int    // inbound audio packets after the accept, by length in ms
	ArrivalGap time.Duration  // longest time between two of them
	DelayMin   time.Duration  // of their arrival against their RTP time, from the first packet's;
	DelayMax   time.Duration  // the difference is the jitter a buffer has to cover
	Jitter     time.Duration  // RFC 3550's, now
	PeerLoss   float64        // of our audio, the worst fraction the peer reported
	PeerJitter time.Duration  // of our audio, the worst the peer reported
	EarlyAudio int            // inbound audio before our accept, dropped
	LBRR       int            // inbound Opus packets with in-band FEC
	Padded     int            // inbound code-3 Opus packets with padding (DRED's carrier)
	OpusMin    int            // inbound Opus payload sizes; equal = CBR
	OpusMax    int
	SRTPFail   int
	SRTCPFail  int
	RTCPIn     map[uint8]int // inbound RTCP by packet type
	RTCPOut    int           // our reports, a compound packet each
	TxPackets  int           // our audio packets, AudioFrame each
	TxSilent   int           // 60 ms pulls where Play's source had nothing
	DataIn     int           // RTP data messages
	DataOut    int
	DataErrors int // RTP data a callee must not get (an accepted), and unparsable RTP data
	BadLines   int // unparsable remote candidates
	Video      VideoStats
}

// Tx is our audio as a ring's counters: the samples pkg/sig took for the packets it
// sent, and the 60 ms pulls that found nothing.
func (s Stats) Tx() media.RingStats {
	return media.RingStats{Out: s.TxPackets * media.Samples(AudioFrame), Underruns: s.TxSilent}
}

// Add folds b, the counters of a later interval, into s: sums, the extremes of the Opus
// sizes and the peaks, and b's ring fill (the newer level).
func (s *Stats) Add(b Stats) {
	s.Rx.In += b.Rx.In
	s.Rx.Out += b.Rx.Out
	s.Rx.Writes += b.Rx.Writes
	s.Rx.Underruns += b.Rx.Underruns
	s.Rx.Overflows += b.Rx.Overflows
	s.Rx.Dropped += b.Rx.Dropped
	s.Rx.Peak = max(s.Rx.Peak, b.Rx.Peak)
	s.Rx.Fill = b.Rx.Fill
	s.Rx.Late += b.Rx.Late
	s.Rx.Extra = max(s.Rx.Extra, b.Rx.Extra)
	s.Stream.Add(b.Stream)
	s.Reorder.Add(b.Reorder)
	s.In = addCounts(s.In, b.In)
	s.RTCPIn = addCounts(s.RTCPIn, b.RTCPIn)
	if b.OpusMin != 0 && (s.OpusMin == 0 || b.OpusMin < s.OpusMin) {
		s.OpusMin = b.OpusMin
	}
	s.OpusMax = max(s.OpusMax, b.OpusMax)
	switch {
	case len(b.Frames) == 0:
	case len(s.Frames) == 0:
		s.DelayMin, s.DelayMax = b.DelayMin, b.DelayMax
	default:
		s.DelayMin, s.DelayMax = min(s.DelayMin, b.DelayMin), max(s.DelayMax, b.DelayMax)
	}
	s.Frames = addCounts(s.Frames, b.Frames)
	s.ArrivalGap = max(s.ArrivalGap, b.ArrivalGap)
	s.Jitter = b.Jitter
	s.PeerLoss, s.PeerJitter = max(s.PeerLoss, b.PeerLoss), max(s.PeerJitter, b.PeerJitter)
	s.EarlyAudio += b.EarlyAudio
	s.LBRR += b.LBRR
	s.Padded += b.Padded
	s.SRTPFail += b.SRTPFail
	s.SRTCPFail += b.SRTCPFail
	s.RTCPOut += b.RTCPOut
	s.TxPackets += b.TxPackets
	s.TxSilent += b.TxSilent
	s.DataIn += b.DataIn
	s.DataOut += b.DataOut
	s.DataErrors += b.DataErrors
	s.BadLines += b.BadLines
	s.Video.Add(b.Video)
}

func addCounts[K comparable](a, b map[K]int) map[K]int {
	if len(b) == 0 {
		return a
	}
	if a == nil {
		a = make(map[K]int, len(b))
	}
	for k, n := range b {
		a[k] += n
	}
	return a
}

// Info is what a call's verdict reports besides counters.
type Info struct {
	Offered, Proceeded, Connected, Accepted time.Time
	OfferAge                                time.Duration // the offer's time on the server (Envelope.Age)
	Local, Remote                           string        // the selected pair: "relay udp4", "host udp6", …
	PeerStatus                              string        // the last SenderStatus, e.g. "audio=on video=off"
	KeyDiagnosis                            string        // SD13's finding, "" if not run
}
