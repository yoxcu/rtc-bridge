package sig

import (
	"bytes"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// The protoc goldens (sg-plan SD5, §7.2): testdata/<name>.bin is what protoc made from
// testdata/<name>.txtpb with RingRTC's own .proto files (scripts/sig-proto-goldens.sh).
// Each is decoded with proto.go and compared with the values written here, not only
// round-tripped: a decoder and an encoder that agree on a wrong field number would pass
// a round trip. Then it is re-encoded byte for byte. The test reads only testdata, so it
// needs neither protoc nor the cached RingRTC clone.

// callID is the call id of the rtp_data fixtures, 0x8f3a5c21d4e6b709: ten varint bytes,
// the top bit set.
const callID uint64 = 10320662796448478985

// rfc7748Alice and rfc7748Bob are RFC 7748 §6.1's X25519 public keys.
const (
	rfc7748Alice = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"
	rfc7748Bob   = "de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f"
)

const fakeCandidate = "candidate:FAKE 1 tcp 0 127.0.0.1 0 typ host" // rr/core/signaling.rs:307

type golden struct {
	msg  string     // the fixture's "# proto-message:"
	want any        // ConnParams (Offer, Answer), iceUpdate (IceCandidate), dataMessage
	cand *Candidate // ParseICE's result, for an IceCandidate
}

func goldens(t *testing.T) map[string]golden {
	const (
		host  = "candidate:1467250027 1 udp 2122260223 192.168.1.20 56143 typ host generation 0 ufrag Nq2v network-id 1"
		relay = "candidate:3745012321 1 udp 41885439 198.51.100.1 3478 typ relay raddr 203.0.113.7 rport 61234 generation 0 ufrag Nq2v network-id 1 network-cost 10"
	)
	id := ptr(callID)
	v6 := netip.MustParseAddr("2001:db8:85a3::8a2e:370:7334")
	return map[string]golden{
		"offer": {msg: "signaling.Offer", want: ConnParams{
			PublicKey:  unhex(t, rfc7748Alice),
			Ufrag:      "Nq2v",
			Pwd:        "k8Fz0wQb3rLm/Tx9YpVd+e1H",
			Codecs:     []VideoCodec{VP9, VP8},
			MaxBitrate: 2_000_000,
			Encode:     []VideoCodec{VP8},
			Decode:     []VideoCodec{VP9, VP8, 46, 40},
		}},
		"offer_no_codecs": {msg: "signaling.Offer", want: ConnParams{
			PublicKey: unhex(t, rfc7748Alice),
			Ufrag:     "Nq2v",
			Pwd:       "k8Fz0wQb3rLm/Tx9YpVd+e1H",
		}},
		"answer": {msg: "signaling.Answer", want: ConnParams{
			PublicKey:  unhex(t, rfc7748Bob),
			Ufrag:      "pQwErTyUiOpAsDfG",
			Pwd:        "hJkLzXcVbNmQwErTyUiOpAsDfGhJkLzX",
			Codecs:     []VideoCodec{VP8},
			MaxBitrate: 2_000_000,
			Encode:     []VideoCodec{VP8},
			Decode:     []VideoCodec{VP8},
		}},

		"ice_host": {msg: "signaling.IceCandidate", want: iceUpdate{sdp: ptr(host)},
			cand: &Candidate{Line: host, Type: "host", Network: "udp4"}},
		"ice_relay": {msg: "signaling.IceCandidate", want: iceUpdate{sdp: ptr(relay)},
			cand: &Candidate{Line: relay, Type: "relay", Network: "udp4"}},
		"ice_removed_v4": {msg: "signaling.IceCandidate",
			want: iceUpdate{sdp: ptr(fakeCandidate), removed: &socketAddr{ip: []byte{198, 51, 100, 9}, port: 50000}},
			cand: &Candidate{Removed: netip.MustParseAddrPort("198.51.100.9:50000")}},
		"ice_removed_v6": {msg: "signaling.IceCandidate",
			want: iceUpdate{sdp: ptr(fakeCandidate), removed: &socketAddr{ip: v6.AsSlice(), port: 61234}},
			cand: &Candidate{Removed: netip.AddrPortFrom(v6, 61234)}},

		"data_accepted": {msg: "rtp_data.Message", want: dataMessage{
			accepted: &dataAccepted{id: id}, seqnum: ptr[uint64](1)}},
		"data_sender_status": {msg: "rtp_data.Message", want: dataMessage{
			accepted:     &dataAccepted{id: id},
			senderStatus: &senderStatus{id: id, video: ptr(false), screen: ptr(false), audio: ptr(true)},
			seqnum:       ptr[uint64](2)}},
		"data_video_call": {msg: "rtp_data.Message", want: dataMessage{
			senderStatus: &senderStatus{id: id, video: ptr(true), screen: ptr(false), audio: ptr(true)},
			seqnum:       ptr[uint64](5)}},
		"data_audio_off": {msg: "rtp_data.Message", want: dataMessage{
			senderStatus: &senderStatus{id: id, audio: ptr(false)}}},
		"data_seqnum_zero": {msg: "rtp_data.Message", want: dataMessage{
			senderStatus: &senderStatus{id: id, audio: ptr(true)}, seqnum: ptr[uint64](0)}},
		"data_receiver_status": {msg: "rtp_data.Message", want: dataMessage{
			receiverStatus: &receiverStatus{id: id, maxBitrate: ptr[uint64](1_000_000)}, seqnum: ptr[uint64](3)}},
		"data_hangup_normal": {msg: "rtp_data.Message", want: dataMessage{
			hangup: &dataHangup{id: id, typ: ptr[int32](0)}, seqnum: ptr[uint64](4)}},
		"data_hangup_device": {msg: "rtp_data.Message", want: dataMessage{
			hangup: &dataHangup{id: id, typ: ptr[int32](1), device: ptr[uint32](2)}}},
		"data_hangup_numeric": {msg: "rtp_data.Message", want: dataMessage{
			hangup: &dataHangup{id: id, typ: ptr[int32](4), device: ptr[uint32](0)}, seqnum: ptr[uint64](9)}},
		"data_all": {msg: "rtp_data.Message", want: dataMessage{
			accepted:       &dataAccepted{id: id},
			hangup:         &dataHangup{id: id, typ: ptr[int32](2), device: ptr[uint32](3)},
			senderStatus:   &senderStatus{id: id, video: ptr(true), screen: ptr(true), audio: ptr(true)},
			seqnum:         ptr[uint64](300),
			receiverStatus: &receiverStatus{id: id, maxBitrate: ptr[uint64](2_000_000)}}},
		"data_empty_parts": {msg: "rtp_data.Message", want: dataMessage{
			accepted: &dataAccepted{}, hangup: &dataHangup{}, senderStatus: &senderStatus{}, receiverStatus: &receiverStatus{}}},
		"data_empty": {msg: "rtp_data.Message", want: dataMessage{}},
	}
}

var protoMessageLine = regexp.MustCompile(`(?m)^#\s*proto-message:\s*(\S+)\s*$`)

// fixtureNames is every name with a .txtpb or a .bin in testdata.
func fixtureNames(t *testing.T) []string {
	t.Helper()
	seen := map[string]bool{}
	for _, pat := range []string{"*.txtpb", "*.bin"} {
		files, err := filepath.Glob(filepath.Join("testdata", pat))
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			seen[strings.TrimSuffix(filepath.Base(f), filepath.Ext(f))] = true
		}
	}
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func TestProtoGoldens(t *testing.T) {
	cases := goldens(t)
	names := fixtureNames(t)
	if len(names) == 0 {
		t.Fatal("no fixtures in testdata")
	}
	for _, name := range names {
		if _, ok := cases[name]; !ok {
			t.Errorf("testdata/%s has no case in goldens", name)
		}
	}
	order := make([]string, 0, len(cases))
	for name := range cases {
		order = append(order, name)
	}
	sort.Strings(order)
	for _, name := range order {
		g := cases[name]
		t.Run(name, func(t *testing.T) {
			txt, err := os.ReadFile(filepath.Join("testdata", name+".txtpb"))
			if err != nil {
				t.Fatalf("the case has no fixture: %v", err)
			}
			bin, err := os.ReadFile(filepath.Join("testdata", name+".bin"))
			if err != nil {
				t.Fatalf("the fixture has no golden (run scripts/sig-proto-goldens.sh): %v", err)
			}
			if m := protoMessageLine.FindAllSubmatch(txt, -1); len(m) != 1 || string(m[0][1]) != g.msg {
				t.Fatalf("%s.txtpb's proto-message lines %q, want one %q", name, m, g.msg)
			}
			got, enc := decodeGolden(t, g.msg, bin)
			if !reflect.DeepEqual(got, g.want) {
				t.Errorf("decoded\n%s\nwant\n%s", show(got), show(g.want))
			}
			if !bytes.Equal(enc, bin) {
				t.Errorf("re-encoded\n% x\nprotoc\n% x", enc, bin)
			}
			if g.cand != nil {
				c, err := ParseICE(bin)
				if err != nil || c != *g.cand {
					t.Errorf("ParseICE = %+v, %v; want %+v", c, err, *g.cand)
				}
			}
		})
	}
}

// decodeGolden decodes b as msg with proto.go and re-encodes the result.
func decodeGolden(t *testing.T, msg string, b []byte) (any, []byte) {
	t.Helper()
	switch msg {
	case "signaling.Offer", "signaling.Answer":
		parse := ParseOffer
		if msg == "signaling.Answer" {
			parse = ParseAnswer
		}
		p, err := parse(b)
		if err != nil {
			t.Fatal(err)
		}
		return p, encodeOfferAnswer(p)
	case "signaling.IceCandidate":
		u, err := decodeICEUpdate(b)
		if err != nil {
			t.Fatal(err)
		}
		return u, encodeICEUpdate(u)
	case "rtp_data.Message":
		m, err := decodeDataMessage(b)
		if err != nil {
			t.Fatal(err)
		}
		return m, m.encode()
	}
	t.Fatalf("no decoder for %s", msg)
	return nil, nil
}

// show prints v with its pointers followed, so a mismatch shows values, not addresses.
func show(v any) string {
	var b strings.Builder
	showValue(&b, reflect.ValueOf(v))
	return b.String()
}

func showValue(b *strings.Builder, v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			b.WriteString("nil")
			return
		}
		b.WriteString("&")
		showValue(b, v.Elem())
	case reflect.Struct:
		b.WriteString("{")
		for i := 0; i < v.NumField(); i++ {
			if i > 0 {
				b.WriteString(" ")
			}
			b.WriteString(v.Type().Field(i).Name + ":")
			showValue(b, v.Field(i))
		}
		b.WriteString("}")
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			fmt.Fprintf(b, "%x", v)
			return
		}
		fmt.Fprintf(b, "%v", v)
	default:
		fmt.Fprintf(b, "%v", v)
	}
}
