package sig

import (
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/pion/ice/v4"
	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// CallID is a 1:1 call's id, chosen by the caller.
type CallID uint64

// String is RingRTC's log format (rr/common/mod.rs:45-49), so a line matches Desktop's
// debug log.
func (id CallID) String() string { return fmt.Sprintf("0x%x", uint64(id)) }

// DeviceID is a Signal device id: 1 is an account's primary, linked devices count up.
type DeviceID uint32

// IdentityKey is an ACI identity public key without its 0x05 type byte, the form the
// key derivation takes (Desktop strips the byte too, dt/ts/services/calling.preload.ts:3379).
type IdentityKey [32]byte

// ParseIdentityKey takes a serialized identity key: 33 bytes, 0x05 (DJB) first.
func ParseIdentityKey(serialized []byte) (IdentityKey, error) {
	var k IdentityKey
	if len(serialized) != 33 || serialized[0] != 0x05 {
		return k, fmt.Errorf("sig: identity key of %d bytes, want 33 starting with 0x05", len(serialized))
	}
	copy(k[:], serialized[1:])
	return k, nil
}

// Peer is the other account of a call.
type Peer struct {
	ACI      string      // the account's ACI (UUID string); logs show logid.ShortID(ACI)
	Identity IdentityKey // its ACI identity key, from the store
}

// Kind is the part of a CallMessage a Message carries.
type Kind uint8

const (
	KindOffer Kind = iota + 1
	KindAnswer
	KindICE
	KindBusy
	KindHangup
	KindOpaque
)

func (k Kind) String() string {
	switch k {
	case KindOffer:
		return "offer"
	case KindAnswer:
		return "answer"
	case KindICE:
		return "ice"
	case KindBusy:
		return "busy"
	case KindHangup:
		return "hangup"
	case KindOpaque:
		return "opaque"
	}
	return "kind(" + strconv.Itoa(int(k)) + ")"
}

// HangupType is a hangup's type; the values are those of both protos (SignalService's
// CallMessage.Hangup.Type and rtp_data's Hangup.Type).
type HangupType uint8

const (
	HangupNormal HangupType = iota
	HangupAccepted
	HangupDeclined
	HangupBusy
	HangupNeedPermission
)

func (h HangupType) String() string {
	switch h {
	case HangupNormal:
		return "normal"
	case HangupAccepted:
		return "accepted"
	case HangupDeclined:
		return "declined"
	case HangupBusy:
		return "busy"
	case HangupNeedPermission:
		return "need_permission"
	}
	return "hangup(" + strconv.Itoa(int(h)) + ")"
}

// Message is one part of a Signal CallMessage (an offer, an answer, a list of ICE
// updates, a busy, a hangup or an opaque blob) with its destinationDeviceId.
type Message struct {
	Kind         Kind
	CallID       CallID
	Video        bool       // KindOffer: OFFER_VIDEO_CALL
	Opaque       []byte     // KindOffer, KindAnswer: RingRTC's Offer/Answer; KindOpaque: its data
	Immediate    bool       // KindOpaque: urgency HANDLE_IMMEDIATELY
	ICE          [][]byte   // KindICE: one RingRTC IceCandidate per IceUpdate
	Hangup       HangupType // KindHangup
	HangupDevice DeviceID   // KindHangup; 0 for NORMAL
	Destination  DeviceID   // destinationDeviceId; 0 = every device
}

// MarshalZerologObject logs what SG0 asks of a message: the decoded V4 of an offer or
// answer (lengths of the key and credentials, never their values), the candidate types
// of an ICE list, a hangup's type and device. Ids show as RingRTC logs them.
func (m Message) MarshalZerologObject(e *zerolog.Event) {
	e.Stringer("kind", m.Kind).Stringer("call", m.CallID)
	if m.Destination != 0 {
		e.Uint32("dest", uint32(m.Destination))
	} else {
		e.Str("dest", "-")
	}
	switch m.Kind {
	case KindOffer, KindAnswer:
		if m.Kind == KindOffer {
			e.Bool("video", m.Video)
		}
		parse := ParseAnswer
		if m.Kind == KindOffer {
			parse = ParseOffer
		}
		if p, err := parse(m.Opaque); err != nil {
			e.Str("v4_error", err.Error())
		} else {
			e.Object("v4", p)
		}
	case KindICE:
		e.Strs("candidates", ICEKinds(m.ICE))
	case KindHangup:
		e.Stringer("hangup", m.Hangup).Uint32("hangup_device", uint32(m.HangupDevice))
	case KindOpaque:
		e.Int("len", len(m.Opaque)).Bool("immediate", m.Immediate)
	}
}

// Envelope is what the transport knows of a received CallMessage's sender.
type Envelope struct {
	From       Peer
	FromDevice DeviceID
	ToPNI      bool          // sent to our PNI: offers are ignored (Desktop: only from a message request)
	Age        time.Duration // time on the server (X-Signal-Timestamp − server timestamp, else now − it)
}

// VideoCodec is a V4 video codec type (rrproto/signaling.proto VideoCodecType); values
// other than VP8 and VP9 are kept for logs.
type VideoCodec uint32

const (
	VP8 VideoCodec = 8
	VP9 VideoCodec = 9
)

func (c VideoCodec) String() string {
	switch c {
	case VP8:
		return "VP8"
	case VP9:
		return "VP9"
	case 40:
		return "H264_CB"
	case 46:
		return "H264_CH"
	}
	return strconv.FormatUint(uint64(c), 10)
}

// ConnParams is RingRTC's ConnectionParametersV4: an offer's or answer's X25519 key,
// ICE credentials, video codecs and the bitrate the sender wants to receive.
type ConnParams struct {
	PublicKey              []byte
	Ufrag, Pwd             string
	Codecs, Encode, Decode []VideoCodec // V4 fields 4, 6, 7
	MaxBitrate             uint64
}

// MarshalZerologObject logs the parameters without the key and credentials.
func (p ConnParams) MarshalZerologObject(e *zerolog.Event) {
	e.Int("key", len(p.PublicKey)).Int("ufrag", len(p.Ufrag)).Int("pwd", len(p.Pwd)).
		Str("codecs", codecList(p.Codecs)).Str("encode", codecList(p.Encode)).Str("decode", codecList(p.Decode)).
		Uint64("max_bitrate_bps", p.MaxBitrate)
}

func codecList(cs []VideoCodec) string {
	s := make([]string, len(cs))
	for i, c := range cs {
		s[i] = c.String()
	}
	return "[" + strings.Join(s, ",") + "]"
}

// ParseOffer decodes an offer's opaque (RingRTC's Offer).
func ParseOffer(opaque []byte) (ConnParams, error) { return decodeOfferAnswer("offer", opaque) }

// ParseAnswer decodes an answer's opaque (RingRTC's Answer).
func ParseAnswer(opaque []byte) (ConnParams, error) { return decodeOfferAnswer("answer", opaque) }

// Candidate is one decoded ICE update.
type Candidate struct {
	Line    string         // "candidate:…"; "" for a removal
	Type    string         // host, srflx, prflx, relay; "" if unparsable
	Network string         // udp4, udp6, tcp4, …
	Removed netip.AddrPort // valid for a removal
}

// ParseICE decodes one ICE update (RingRTC's IceCandidate). A removal comes with
// RingRTC's dummy added candidate, which is dropped (rr/core/signaling.rs:280-315). A
// line pion cannot parse is returned with an empty Type; only a broken protobuf is an
// error.
func ParseICE(opaque []byte) (Candidate, error) {
	u, err := decodeICEUpdate(opaque)
	if err != nil {
		return Candidate{}, err
	}
	if u.removed != nil {
		ip, ok := netip.AddrFromSlice(u.removed.ip)
		if !ok {
			return Candidate{}, errors.New("sig: ICE removal with a bad address")
		}
		return Candidate{Removed: netip.AddrPortFrom(ip.Unmap(), uint16(u.removed.port))}, nil
	}
	if u.sdp == nil {
		return Candidate{}, errors.New("sig: ICE update with neither a candidate nor a removal")
	}
	c := Candidate{Line: *u.sdp}
	if pc, err := ice.UnmarshalCandidate(c.Line); err == nil {
		c.Type, c.Network = pc.Type().String(), pc.NetworkType().String()
	}
	return c, nil
}

// The kinds of an ICE update that names no candidate type.
const (
	ICERemoved    = "removed"    // a candidate removal
	ICEUnparsable = "unparsable" // neither we nor pion could read it
)

// ICEKind is how logs and summaries show one ICE update: the candidate's type and
// network ("host udp4", "relay udp6"), ICERemoved or ICEUnparsable.
func ICEKind(opaque []byte) string {
	c, err := ParseICE(opaque)
	switch {
	case err != nil || (c.Line != "" && c.Type == ""):
		return ICEUnparsable
	case c.Line == "":
		return ICERemoved
	}
	return c.Type + " " + c.Network
}

// ICEKinds is ICEKind of each update, in order.
func ICEKinds(updates [][]byte) []string {
	kinds := make([]string, len(updates))
	for i, b := range updates {
		kinds[i] = ICEKind(b)
	}
	return kinds
}

// ICESummary counts the updates' kinds in order of first appearance ("host udp4 2,
// relay udp4 1, removed 1"); "none" without updates.
func ICESummary(updates [][]byte) string {
	var order []string
	count := map[string]int{}
	for _, k := range ICEKinds(updates) {
		if count[k] == 0 {
			order = append(order, k)
		}
		count[k]++
	}
	if len(order) == 0 {
		return "none"
	}
	parts := make([]string, len(order))
	for i, k := range order {
		parts[i] = fmt.Sprintf("%s %d", k, count[k])
	}
	return strings.Join(parts, ", ")
}

// shortACI is how logs show an account.
func shortACI(aci string) string { return logid.ShortID(aci) }
