package sig

import (
	"bytes"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func logLine(m Message) string {
	var b bytes.Buffer
	l := zerolog.New(&b)
	l.Info().EmbedObject(m).Msg("call message")
	return b.String()
}

func TestMessageLog(t *testing.T) {
	p := sampleParams()
	line := logLine(Message{Kind: KindOffer, CallID: 0x5f1e, Opaque: encodeOfferAnswer(p)})
	for _, want := range []string{`"kind":"offer"`, `"call":"0x5f1e"`, `"dest":"-"`, `"video":false`,
		`"v4":{"key":32,"ufrag":4,"pwd":24,"codecs":"[VP8,VP9]","encode":"[VP8]","decode":"[VP8,VP9,H264_CB]","max_bitrate_bps":2000000}`} {
		if !strings.Contains(line, want) {
			t.Errorf("%s lacks %s", line, want)
		}
	}
	if strings.Contains(line, p.Pwd) || strings.Contains(line, p.Ufrag) {
		t.Errorf("credentials logged: %s", line)
	}

	host, relay, bad := "candidate:1 1 udp 2122260223 192.168.1.20 50000 typ host", "candidate:4 1 udp 41885439 198.51.100.1 3478 typ relay raddr 203.0.113.7 rport 50000", "candidate:x"
	line = logLine(Message{Kind: KindICE, CallID: 1, Destination: 1, ICE: [][]byte{
		encodeICEUpdate(iceUpdate{sdp: &host}), encodeICEUpdate(iceUpdate{sdp: &relay}),
		encodeICEUpdate(iceUpdate{removed: &socketAddr{ip: []byte{1, 2, 3, 4}, port: 1}}),
		encodeICEUpdate(iceUpdate{sdp: &bad}), {0xff}}})
	for _, want := range []string{`"dest":1`, `"candidates":["host udp4","relay udp4","removed","unparsable","unparsable"]`} {
		if !strings.Contains(line, want) {
			t.Errorf("%s lacks %s", line, want)
		}
	}
	line = logLine(Message{Kind: KindHangup, CallID: 1, Hangup: HangupAccepted, HangupDevice: 1})
	if !strings.Contains(line, `"hangup":"accepted","hangup_device":1`) {
		t.Error(line)
	}
	if line = logLine(Message{Kind: KindAnswer, Opaque: []byte{1}}); !strings.Contains(line, `"v4_error"`) {
		t.Error(line)
	}
}

func TestStrings(t *testing.T) {
	if CallID(0x5f1e).String() != "0x5f1e" || HangupNeedPermission.String() != "need_permission" ||
		HangupType(9).String() != "hangup(9)" || KindOpaque.String() != "opaque" || VideoCodec(77).String() != "77" {
		t.Fatal("strings")
	}
	e := End{Kind: EndAcceptedElsewhere, Device: 1, Via: "signalling"}
	if e.String() != "accepted on another device (1) via signalling" {
		t.Fatal(e.String())
	}
	if e := (End{Kind: EndLocal, Reason: "max duration", SentHangup: true}); e.String() != "local hangup: max duration, hangup sent" {
		t.Fatal(e.String())
	}
}

// ICEKind and ICESummary are the one classification every log line and summary uses
// (review F3): a removal and an unparsable update have fixed names.
func TestICEKindAndSummary(t *testing.T) {
	host, relay := "candidate:1 1 udp 2122260223 192.168.1.20 50000 typ host", "candidate:4 1 udp 41885439 198.51.100.1 3478 typ relay raddr 203.0.113.7 rport 50000"
	bad := "candidate:x"
	updates := [][]byte{
		encodeICEUpdate(iceUpdate{sdp: &relay}), encodeICEUpdate(iceUpdate{sdp: &host}),
		encodeICEUpdate(iceUpdate{removed: &socketAddr{ip: []byte{1, 2, 3, 4}, port: 1}}),
		encodeICEUpdate(iceUpdate{sdp: &bad}), {0xff}, encodeICEUpdate(iceUpdate{sdp: &relay}),
	}
	want := []string{"relay udp4", "host udp4", ICERemoved, ICEUnparsable, ICEUnparsable, "relay udp4"}
	for i, b := range updates {
		if got := ICEKind(b); got != want[i] {
			t.Errorf("ICEKind(update %d) = %q, want %q", i, got, want[i])
		}
	}
	if got := ICESummary(updates); got != "relay udp4 2, host udp4 1, removed 1, unparsable 2" {
		t.Errorf("ICESummary = %q", got)
	}
	if got := ICESummary(nil); got != "none" {
		t.Errorf("ICESummary(nil) = %q", got)
	}
}
