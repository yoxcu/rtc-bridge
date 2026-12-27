// SPDX-License-Identifier: AGPL-3.0-only
//
// A hand-written codec for RingRTC's two protobuf files (sg-plan SD5), derived from
// rrproto/signaling.proto and rrproto/rtp_data.proto (Copyright 2019-2021 Signal
// Messenger, LLC, AGPL-3.0-only): Offer, Answer, ConnectionParametersV4, VideoCodec,
// IceCandidate, IceCandidateV3, SocketAddr, and rtp_data's Message, Accepted, Hangup,
// SenderStatus and ReceiverStatus. Both files are proto2, so presence matters: optional
// scalars are pointers. Fields are written in field-number order, as protoc and prost
// do; decoding skips unknown fields, rejects a known field of the wrong wire type and
// merges a repeated singular message, as the protobuf spec says.

package sig

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

// Field numbers. signaling.proto:
const (
	fOfferV4 protowire.Number = 4 // Offer.v4, Answer.v4

	fV4PublicKey  protowire.Number = 1
	fV4Ufrag      protowire.Number = 2
	fV4Pwd        protowire.Number = 3
	fV4Codecs     protowire.Number = 4 // receive_video_codecs (both directions)
	fV4MaxBitrate protowire.Number = 5
	fV4Encode     protowire.Number = 6
	fV4Decode     protowire.Number = 7

	fCodecType protowire.Number = 1

	fICEAdded   protowire.Number = 2 // added_V3
	fICERemoved protowire.Number = 3
	fICESdp     protowire.Number = 1 // IceCandidateV3.sdp
	fAddrIP     protowire.Number = 1
	fAddrPort   protowire.Number = 2
)

// rtp_data.proto:
const (
	fDataAccepted       protowire.Number = 1
	fDataHangup         protowire.Number = 2
	fDataSenderStatus   protowire.Number = 3
	fDataSeqnum         protowire.Number = 4
	fDataReceiverStatus protowire.Number = 5

	fID protowire.Number = 1 // the call id of every rtp_data part

	fHangupType   protowire.Number = 2
	fHangupDevice protowire.Number = 3

	fStatusVideo  protowire.Number = 2
	fStatusScreen protowire.Number = 3
	fStatusAudio  protowire.Number = 4

	fReceiverMaxBitrate protowire.Number = 2
)

// fieldFn decodes one field's value at the start of b: how much of b it took, and
// whether it knew the field (unknown fields are skipped by walk).
type fieldFn = func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error)

// fieldMap is a message's known fields.
type fieldMap map[protowire.Number]fieldFn

func (m fieldMap) field(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
	if f, ok := m[num]; ok {
		return f(num, typ, b)
	}
	return 0, false, nil
}

// walk calls field for every field of a message.
func walk(b []byte, field fieldFn) error {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		m, known, err := field(num, typ, b)
		if err != nil {
			return err
		}
		if !known {
			if m = protowire.ConsumeFieldValue(num, typ, b); m < 0 {
				return protowire.ParseError(m)
			}
		}
		b = b[m:]
	}
	return nil
}

func wireType(num protowire.Number, got, want protowire.Type) error {
	if got != want {
		return fmt.Errorf("sig: field %d has wire type %d, want %d", num, got, want)
	}
	return nil
}

func consumeVarint(num protowire.Number, typ protowire.Type, b []byte) (uint64, int, error) {
	if err := wireType(num, typ, protowire.VarintType); err != nil {
		return 0, 0, err
	}
	v, n := protowire.ConsumeVarint(b)
	if n < 0 {
		return 0, 0, protowire.ParseError(n)
	}
	return v, n, nil
}

func consumeBytes(num protowire.Number, typ protowire.Type, b []byte) ([]byte, int, error) {
	if err := wireType(num, typ, protowire.BytesType); err != nil {
		return nil, 0, err
	}
	v, n := protowire.ConsumeBytes(b)
	if n < 0 {
		return nil, 0, protowire.ParseError(n)
	}
	return v, n, nil
}

func appendVarintField(b []byte, num protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(b, num, protowire.VarintType), v)
}

func appendBytesField(b []byte, num protowire.Number, v []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(b, num, protowire.BytesType), v)
}

func boolVarint(v bool) uint64 {
	if v {
		return 1
	}
	return 0
}

// --- signaling.proto ---

// encodeOfferAnswer encodes an Offer or an Answer: both are {v4 = 4}.
func encodeOfferAnswer(p ConnParams) []byte {
	return appendBytesField(nil, fOfferV4, encodeConnParams(p))
}

func decodeOfferAnswer(what string, b []byte) (ConnParams, error) {
	var p ConnParams
	found := false
	err := walk(b, fieldMap{fOfferV4: func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
		found = true
		return sub(connParamsFields(&p))(num, typ, b)
	}}.field)
	switch {
	case err != nil:
		return ConnParams{}, fmt.Errorf("sig: %s: %w", what, err)
	case !found:
		// RingRTC: UnknownSignaledProtocolVersion.
		return ConnParams{}, fmt.Errorf("sig: %s without V4 parameters", what)
	}
	return p, nil
}

// encodeConnParams writes every field RingRTC writes: the strings and the bitrate are
// always present, the codec lists as given.
func encodeConnParams(p ConnParams) []byte {
	var b []byte
	b = appendBytesField(b, fV4PublicKey, p.PublicKey)
	b = appendBytesField(b, fV4Ufrag, []byte(p.Ufrag))
	b = appendBytesField(b, fV4Pwd, []byte(p.Pwd))
	b = appendCodecs(b, fV4Codecs, p.Codecs)
	b = appendVarintField(b, fV4MaxBitrate, p.MaxBitrate)
	b = appendCodecs(b, fV4Encode, p.Encode)
	b = appendCodecs(b, fV4Decode, p.Decode)
	return b
}

func appendCodecs(b []byte, num protowire.Number, cs []VideoCodec) []byte {
	for _, c := range cs {
		b = appendBytesField(b, num, appendVarintField(nil, fCodecType, uint64(c)))
	}
	return b
}

// connParamsFields decodes ConnectionParametersV4 into p. A codec without a type is
// dropped, as RingRTC's proto_to_rffi does (rr/webrtc/sdp_observer.rs).
func connParamsFields(p *ConnParams) fieldMap {
	str := func(dst *string) fieldFn {
		return func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
			v, n, err := consumeBytes(num, typ, b)
			*dst = string(v)
			return n, true, err
		}
	}
	codecs := func(dst *[]VideoCodec) fieldFn {
		return func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
			var c *VideoCodec
			n, _, err := sub(fieldMap{fCodecType: varintInto(&c, func(v uint64) VideoCodec { return VideoCodec(uint32(v)) })})(num, typ, b)
			if c != nil {
				*dst = append(*dst, *c)
			}
			return n, true, err
		}
	}
	return fieldMap{
		fV4PublicKey: func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
			v, n, err := consumeBytes(num, typ, b)
			p.PublicKey = append([]byte(nil), v...)
			return n, true, err
		},
		fV4Ufrag:  str(&p.Ufrag),
		fV4Pwd:    str(&p.Pwd),
		fV4Codecs: codecs(&p.Codecs),
		fV4MaxBitrate: func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
			v, n, err := consumeVarint(num, typ, b)
			p.MaxBitrate = v
			return n, true, err
		},
		fV4Encode: codecs(&p.Encode),
		fV4Decode: codecs(&p.Decode),
	}
}

// iceUpdate is RingRTC's IceCandidate: an added candidate line or a removal.
type iceUpdate struct {
	sdp     *string     // added_V3.sdp
	removed *socketAddr // removed
}

type socketAddr struct {
	ip   []byte
	port uint32
}

func encodeICEUpdate(u iceUpdate) []byte {
	var b []byte
	if u.sdp != nil {
		b = appendBytesField(b, fICEAdded, appendBytesField(nil, fICESdp, []byte(*u.sdp)))
	}
	if u.removed != nil {
		var a []byte
		a = appendBytesField(a, fAddrIP, u.removed.ip)
		a = appendVarintField(a, fAddrPort, uint64(u.removed.port))
		b = appendBytesField(b, fICERemoved, a)
	}
	return b
}

func decodeICEUpdate(b []byte) (iceUpdate, error) {
	var u iceUpdate
	addr := &socketAddr{}
	removed := false
	err := walk(b, fieldMap{
		fICEAdded: sub(fieldMap{fICESdp: func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
			v, n, err := consumeBytes(num, typ, b)
			u.sdp = ptr(string(v))
			return n, true, err
		}}),
		fICERemoved: func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
			removed = true
			return sub(fieldMap{
				fAddrIP: func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
					v, n, err := consumeBytes(num, typ, b)
					addr.ip = append([]byte(nil), v...)
					return n, true, err
				},
				fAddrPort: func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
					v, n, err := consumeVarint(num, typ, b)
					addr.port = uint32(v)
					return n, true, err
				},
			})(num, typ, b)
		},
	}.field)
	if removed {
		u.removed = addr
	}
	return u, err
}

// --- rtp_data.proto ---

// dataMessage is rtp_data's Message, the payload of an RTP data packet.
type dataMessage struct {
	accepted       *dataAccepted
	hangup         *dataHangup
	senderStatus   *senderStatus
	seqnum         *uint64
	receiverStatus *receiverStatus
}

type dataAccepted struct {
	id *uint64
}

type dataHangup struct {
	id     *uint64
	typ    *int32 // Hangup.Type; unknown values kept
	device *uint32
}

type senderStatus struct {
	id                   *uint64
	video, screen, audio *bool
}

type receiverStatus struct {
	id         *uint64
	maxBitrate *uint64
}

func ptr[T any](v T) *T { return &v }

func (m dataMessage) encode() []byte {
	var b []byte
	if a := m.accepted; a != nil {
		var p []byte
		if a.id != nil {
			p = appendVarintField(p, fID, *a.id)
		}
		b = appendBytesField(b, fDataAccepted, p)
	}
	if h := m.hangup; h != nil {
		var p []byte
		if h.id != nil {
			p = appendVarintField(p, fID, *h.id)
		}
		if h.typ != nil {
			p = appendVarintField(p, fHangupType, uint64(int64(*h.typ))) // int32 enums sign-extend
		}
		if h.device != nil {
			p = appendVarintField(p, fHangupDevice, uint64(*h.device))
		}
		b = appendBytesField(b, fDataHangup, p)
	}
	if s := m.senderStatus; s != nil {
		var p []byte
		if s.id != nil {
			p = appendVarintField(p, fID, *s.id)
		}
		for _, f := range []struct {
			num protowire.Number
			v   *bool
		}{{fStatusVideo, s.video}, {fStatusScreen, s.screen}, {fStatusAudio, s.audio}} {
			if f.v != nil {
				p = appendVarintField(p, f.num, boolVarint(*f.v))
			}
		}
		b = appendBytesField(b, fDataSenderStatus, p)
	}
	if m.seqnum != nil {
		b = appendVarintField(b, fDataSeqnum, *m.seqnum)
	}
	if r := m.receiverStatus; r != nil {
		var p []byte
		if r.id != nil {
			p = appendVarintField(p, fID, *r.id)
		}
		if r.maxBitrate != nil {
			p = appendVarintField(p, fReceiverMaxBitrate, *r.maxBitrate)
		}
		b = appendBytesField(b, fDataReceiverStatus, p)
	}
	return b
}

// sub decodes an embedded message field with fields; a repeated one merges.
func sub(fields fieldMap) fieldFn {
	return func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
		v, n, err := consumeBytes(num, typ, b)
		if err != nil {
			return 0, true, err
		}
		return n, true, walk(v, fields.field)
	}
}

// varintInto decodes a varint field into *dst through conv.
func varintInto[T any](dst **T, conv func(uint64) T) fieldFn {
	return func(num protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
		v, n, err := consumeVarint(num, typ, b)
		*dst = ptr(conv(v))
		return n, true, err
	}
}

func u64(v uint64) uint64 { return v }
func u32(v uint64) uint32 { return uint32(v) }
func i32(v uint64) int32  { return int32(v) }
func isSet(v uint64) bool { return v != 0 }

func decodeDataMessage(b []byte) (dataMessage, error) {
	var m dataMessage
	m.accepted, m.hangup, m.senderStatus, m.receiverStatus = &dataAccepted{}, &dataHangup{}, &senderStatus{}, &receiverStatus{}
	a, h, s, r := m.accepted, m.hangup, m.senderStatus, m.receiverStatus
	var seen [fDataReceiverStatus + 1]bool
	mark := func(num protowire.Number, f fieldFn) fieldFn {
		return func(n protowire.Number, typ protowire.Type, b []byte) (int, bool, error) {
			seen[num] = true
			return f(n, typ, b)
		}
	}
	err := walk(b, fieldMap{
		fDataAccepted: mark(fDataAccepted, sub(fieldMap{fID: varintInto(&a.id, u64)})),
		fDataHangup: mark(fDataHangup, sub(fieldMap{
			fID:           varintInto(&h.id, u64),
			fHangupType:   varintInto(&h.typ, i32),
			fHangupDevice: varintInto(&h.device, u32),
		})),
		fDataSenderStatus: mark(fDataSenderStatus, sub(fieldMap{
			fID:           varintInto(&s.id, u64),
			fStatusVideo:  varintInto(&s.video, isSet),
			fStatusScreen: varintInto(&s.screen, isSet),
			fStatusAudio:  varintInto(&s.audio, isSet),
		})),
		fDataSeqnum: varintInto(&m.seqnum, u64),
		fDataReceiverStatus: mark(fDataReceiverStatus, sub(fieldMap{
			fID:                 varintInto(&r.id, u64),
			fReceiverMaxBitrate: varintInto(&r.maxBitrate, u64),
		})),
	}.field)
	// An absent part stays nil; a present but empty one is not.
	if !seen[fDataAccepted] {
		m.accepted = nil
	}
	if !seen[fDataHangup] {
		m.hangup = nil
	}
	if !seen[fDataSenderStatus] {
		m.senderStatus = nil
	}
	if !seen[fDataReceiverStatus] {
		m.receiverStatus = nil
	}
	return m, err
}
