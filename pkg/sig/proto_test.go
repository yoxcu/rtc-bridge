package sig

import (
	"bytes"
	"encoding/hex"
	"net/netip"
	"reflect"
	"strings"
	"testing"
)

func unhex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Hand-computed wire bytes: tag = field<<3 | wire type (0 varint, 2 bytes).
func TestDataMessageBytes(t *testing.T) {
	for _, c := range []struct {
		name string
		m    dataMessage
		hex  string
	}{
		{"accepted", dataMessage{accepted: &dataAccepted{id: ptr[uint64](1)}, seqnum: ptr[uint64](1)}, "0a 02 08 01 20 01"},
		{"hangup normal", dataMessage{hangup: &dataHangup{id: ptr[uint64](0x105), typ: ptr[int32](0)}, seqnum: ptr[uint64](2)},
			"12 05 08 85 02 10 00 20 02"},
		{"hangup accepted 2", dataMessage{hangup: &dataHangup{id: ptr[uint64](7), typ: ptr[int32](1), device: ptr[uint32](2)}},
			"12 06 08 07 10 01 18 02"},
		{"sender status", dataMessage{senderStatus: &senderStatus{id: ptr[uint64](7), video: ptr(false), audio: ptr(true)}, seqnum: ptr[uint64](3)},
			"1a 06 08 07 10 00 20 01 20 03"},
		{"receiver status", dataMessage{receiverStatus: &receiverStatus{id: ptr[uint64](7), maxBitrate: ptr[uint64](300)}},
			"2a 05 08 07 10 ac 02"},
		{"empty parts", dataMessage{accepted: &dataAccepted{}, hangup: &dataHangup{}}, "0a 00 12 00"},
		{"nothing", dataMessage{}, ""},
	} {
		got := c.m.encode()
		if want := unhex(t, c.hex); !bytes.Equal(got, want) {
			t.Errorf("%s: encode = % x, want % x", c.name, got, want)
		}
		back, err := decodeDataMessage(got)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !reflect.DeepEqual(back, c.m) {
			t.Errorf("%s: round trip %+v, want %+v", c.name, back, c.m)
		}
	}
}

func TestDataMessagePresence(t *testing.T) {
	// audio_enabled absent, false and true are three different messages.
	absent, _ := decodeDataMessage(unhex(t, "1a 02 08 07"))
	off, _ := decodeDataMessage(unhex(t, "1a 04 08 07 20 00"))
	on, _ := decodeDataMessage(unhex(t, "1a 04 08 07 20 01"))
	if absent.senderStatus.audio != nil || off.senderStatus.audio == nil || *off.senderStatus.audio ||
		on.senderStatus.audio == nil || !*on.senderStatus.audio {
		t.Fatalf("absent %v, off %v, on %v", absent.senderStatus.audio, off.senderStatus.audio, on.senderStatus.audio)
	}
	if absent.seqnum != nil || absent.accepted != nil || absent.hangup != nil || absent.receiverStatus != nil {
		t.Fatalf("absent parts set: %+v", absent)
	}
	// seqnum 0 is present.
	m, _ := decodeDataMessage(unhex(t, "20 00"))
	if m.seqnum == nil || *m.seqnum != 0 {
		t.Fatal("seqnum 0 lost")
	}
}

func TestDataMessageUnknownAndMerge(t *testing.T) {
	// An unknown varint field 9, an unknown fixed64 field 10 inside the hangup, an
	// unknown bytes field 11, then the hangup again with its device: merged.
	b := unhex(t, "48 05 12 0d 08 07 51 0102030405060708 10 02 5a 01 ff 12 02 18 03 20 09")
	m, err := decodeDataMessage(b)
	if err != nil {
		t.Fatal(err)
	}
	if h := m.hangup; h == nil || *h.id != 7 || *h.typ != 2 || h.device == nil || *h.device != 3 || *m.seqnum != 9 {
		t.Fatalf("%+v %+v", m, m.hangup)
	}
	// Unknown enum values are kept as numbers; a negative int32 enum is 10 bytes
	// (sign-extended, as protobuf encodes int32): protoc's text format refuses it, so no
	// golden can hold it.
	neg := dataMessage{hangup: &dataHangup{typ: ptr[int32](-1)}}.encode()
	if want := unhex(t, "12 0b 10 ff ff ff ff ff ff ff ff ff 01"); !bytes.Equal(neg, want) {
		t.Fatalf("negative type encoded as % x, want % x", neg, want)
	}
	m, err = decodeDataMessage(neg)
	if err != nil || *m.hangup.typ != -1 {
		t.Fatalf("%v %v", err, m.hangup)
	}
}

func TestDecodeErrors(t *testing.T) {
	for _, c := range []struct{ name, hex string }{
		{"seqnum as bytes", "22 01 00"},
		{"accepted as varint", "08 01"},
		{"truncated varint", "20 ff"},
		{"truncated bytes", "0a 05 08 01"},
		{"bad tag", "00 00"},
		{"inner wrong type", "0a 02 0a 00"},
	} {
		if _, err := decodeDataMessage(unhex(t, c.hex)); err == nil {
			t.Errorf("%s: decoded", c.name)
		}
	}
	if _, err := ParseOffer(unhex(t, "22 02 0a 05")); err == nil {
		t.Error("broken V4 parsed")
	}
	if _, err := ParseOffer(unhex(t, "1a 00")); err == nil || !strings.Contains(err.Error(), "without V4") {
		t.Errorf("an offer without V4: %v", err)
	}
	if _, err := ParseICE(unhex(t, "")); err == nil {
		t.Error("an empty ICE update parsed")
	}
}

func sampleParams() ConnParams {
	return ConnParams{
		PublicKey:  bytes.Repeat([]byte{0xab}, 32),
		Ufrag:      "uFrA",
		Pwd:        "0123456789abcdefghijklmn",
		Codecs:     []VideoCodec{VP8, VP9},
		Encode:     []VideoCodec{VP8},
		Decode:     []VideoCodec{VP8, VP9, 40},
		MaxBitrate: 2_000_000,
	}
}

func TestConnParamsRoundTrip(t *testing.T) {
	p := sampleParams()
	b := encodeOfferAnswer(p)
	for _, parse := range []func([]byte) (ConnParams, error){ParseOffer, ParseAnswer} {
		got, err := parse(b)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, p) {
			t.Fatalf("got %+v\nwant %+v", got, p)
		}
	}
	// Canonical field order: v4 { 1 key, 2 ufrag, 3 pwd, 4 codecs…, 5 bitrate, 6…, 7… }.
	want := "22 " + "5e" + // v4, 94 bytes
		" 0a 20 " + strings.Repeat("ab", 32) +
		" 12 04 75467241" +
		" 1a 18 303132333435363738396162636465666768696a6b6c6d6e" +
		" 22 02 08 08  22 02 08 09" +
		" 28 80 89 7a" +
		" 32 02 08 08" +
		" 3a 02 08 08  3a 02 08 09  3a 02 08 28"
	if w := unhex(t, want); !bytes.Equal(b, w) {
		t.Fatalf("encode\n% x\nwant\n% x", b, w)
	}
}

func TestConnParamsDecodeRules(t *testing.T) {
	// A codec without a type is dropped; an unknown codec field and an unknown V4 field
	// are skipped; the deprecated codec field 2 (H264 level) too.
	v4 := unhex(t, "22 00  22 04 08 08 10 05  42 01 00  28 0a  62 03 616263")
	b := appendBytesField(nil, fOfferV4, v4)
	b = appendBytesField(b, 5, []byte("v5")) // a future version slot
	p, err := ParseOffer(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(p.Codecs, []VideoCodec{VP8}) || p.MaxBitrate != 10 || p.PublicKey == nil && len(p.PublicKey) != 0 {
		t.Fatalf("%+v", p)
	}
}

func TestICEUpdates(t *testing.T) {
	line := "candidate:842163049 1 udp 1677729535 203.0.113.7 61234 typ srflx raddr 10.0.0.2 rport 61234 generation 0 ufrag uFrA network-id 1 network-cost 10"
	b := encodeICEUpdate(iceUpdate{sdp: &line})
	if want := unhex(t, "12 93 01 0a 90 01"); len(line) != 144 || !bytes.HasPrefix(b, want) {
		t.Fatalf("% x", b[:6])
	}
	c, err := ParseICE(b)
	if err != nil {
		t.Fatal(err)
	}
	if c.Line != line || c.Type != "srflx" || c.Network != "udp4" || c.Removed.IsValid() {
		t.Fatalf("%+v", c)
	}

	// A removal carries RingRTC's dummy candidate, which is not reported.
	dummy := "candidate:FAKE 1 tcp 0 127.0.0.1 0 typ host"
	b = encodeICEUpdate(iceUpdate{sdp: &dummy, removed: &socketAddr{ip: []byte{198, 51, 100, 9}, port: 5000}})
	c, err = ParseICE(b)
	if err != nil {
		t.Fatal(err)
	}
	if c.Line != "" || c.Removed != netip.MustParseAddrPort("198.51.100.9:5000") {
		t.Fatalf("%+v", c)
	}
	v6 := netip.MustParseAddr("2001:db8::1").As16()
	c, err = ParseICE(encodeICEUpdate(iceUpdate{removed: &socketAddr{ip: v6[:], port: 1}}))
	if err != nil || c.Removed != netip.MustParseAddrPort("[2001:db8::1]:1") {
		t.Fatalf("%+v %v", c, err)
	}
	if _, err := ParseICE(encodeICEUpdate(iceUpdate{removed: &socketAddr{ip: []byte{1, 2, 3}}})); err == nil {
		t.Fatal("a 3-byte address parsed")
	}

	// An unparsable line is kept, with no type.
	bad := "candidate:garbage"
	c, err = ParseICE(encodeICEUpdate(iceUpdate{sdp: &bad}))
	if err != nil || c.Line != bad || c.Type != "" {
		t.Fatalf("%+v %v", c, err)
	}
}

// libwebrtc-shaped lines (IceCandidate::ToString) as RingRTC sends them.
func TestParseICELines(t *testing.T) {
	for _, c := range []struct{ line, typ, network string }{
		{"candidate:1 1 udp 2122260223 192.168.1.20 50000 typ host generation 0 ufrag abcd network-id 1", "host", "udp4"},
		{"candidate:2 1 udp 2122262783 2001:db8::20 50001 typ host generation 0 ufrag abcd network-id 2 network-cost 50", "host", "udp6"},
		{"candidate:3 1 udp 1686052607 203.0.113.7 50000 typ srflx raddr 192.168.1.20 rport 50000 generation 0", "srflx", "udp4"},
		{"candidate:4 1 udp 41885439 198.51.100.1 3478 typ relay raddr 203.0.113.7 rport 50000 generation 0 ufrag abcd", "relay", "udp4"},
		{"candidate:5 1 tcp 1518280447 192.168.1.20 9 typ host tcptype active generation 0", "host", "tcp4"},
		{"candidate:6 1 udp 2122260223 3b9a2bd4-7b2c-4ef4-a0a7-2c3d2e1f0a9b.local 50000 typ host generation 0", "host", "udp4"},
		{"candidate:7 1 udp 1845501695 203.0.113.7 50002 typ prflx raddr 0.0.0.0 rport 0", "prflx", "udp4"},
	} {
		got, err := ParseICE(encodeICEUpdate(iceUpdate{sdp: &c.line}))
		if err != nil {
			t.Fatal(err)
		}
		if got.Type != c.typ || got.Network != c.network {
			t.Errorf("%s: %s %s, want %s %s", c.line, got.Type, got.Network, c.typ, c.network)
		}
	}
}

func TestParseIdentityKey(t *testing.T) {
	raw := bytes.Repeat([]byte{7}, 32)
	k, err := ParseIdentityKey(append([]byte{5}, raw...))
	if err != nil || !bytes.Equal(k[:], raw) {
		t.Fatalf("%x %v", k, err)
	}
	for _, b := range [][]byte{raw, append([]byte{6}, raw...), append([]byte{5}, raw[:31]...), append(append([]byte{5}, raw...), 0)} {
		if _, err := ParseIdentityKey(b); err == nil {
			t.Errorf("% x parsed", b[:2])
		}
	}
}

func FuzzDecodeDataMessage(f *testing.F) {
	f.Add(unhex(f, "0a 02 08 01 20 01"))
	f.Add(unhex(f, "12 06 08 07 10 01 18 02"))
	f.Add(unhex(f, "1a 06 08 07 10 00 20 01 20 03 2a 05 08 07 10 ac 02"))
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := decodeDataMessage(b)
		if err != nil {
			return
		}
		// Re-encoding is canonical: decoding it gives the same message and the same bytes.
		enc := m.encode()
		m2, err := decodeDataMessage(enc)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(m, m2) || !bytes.Equal(enc, m2.encode()) {
			t.Fatalf("unstable: %+v vs %+v", m, m2)
		}
	})
}

func FuzzDecodeOffer(f *testing.F) {
	f.Add(encodeOfferAnswer(sampleParams()))
	f.Add(unhex(f, "22 00"))
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := ParseOffer(b)
		if err != nil {
			return
		}
		p2, err := ParseOffer(encodeOfferAnswer(p))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(encodeOfferAnswer(p), encodeOfferAnswer(p2)) {
			t.Fatalf("unstable: %+v vs %+v", p, p2)
		}
	})
}

func FuzzDecodeICE(f *testing.F) {
	line := "candidate:1 1 udp 2122260223 192.168.1.20 50000 typ host"
	f.Add(encodeICEUpdate(iceUpdate{sdp: &line}))
	f.Add(encodeICEUpdate(iceUpdate{removed: &socketAddr{ip: []byte{1, 2, 3, 4}, port: 9}}))
	f.Fuzz(func(t *testing.T, b []byte) {
		u, err := decodeICEUpdate(b)
		if err != nil {
			return
		}
		u2, err := decodeICEUpdate(encodeICEUpdate(u))
		if err != nil || !reflect.DeepEqual(u, u2) {
			t.Fatalf("unstable: %+v vs %+v (%v)", u, u2, err)
		}
		_, _ = ParseICE(b)
	})
}
