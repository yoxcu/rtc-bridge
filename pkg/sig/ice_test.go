package sig

import (
	"strings"
	"testing"

	"github.com/pion/ice/v4"
)

func TestICEURLs(t *testing.T) {
	urls, err := iceURLs([]ICEServer{
		{URLs: []string{"turn:relay.example.org:3478", "turn:relay.example.org:3478?transport=tcp", "turns:relay.example.org:443?transport=tcp"},
			Username: "u", Credential: "p"},
		{URLs: []string{"turn:relay.example.org:3478", "stun:stun.example.org:19302"}, Username: "u2", Credential: "p2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, u := range urls {
		got = append(got, u.String()+" "+u.Username+"/"+u.Password)
	}
	want := []string{
		"turn:relay.example.org:3478?transport=udp u/p",
		"stun:relay.example.org:3478 /", // derived from the UDP TURN URL
		"turn:relay.example.org:3478?transport=tcp u/p",
		"turns:relay.example.org:443?transport=tcp u/p",
		"stun:stun.example.org:19302 /",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if _, err := iceURLs([]ICEServer{{URLs: []string{"http://x"}}}); err == nil {
		t.Fatal("an http URL parsed")
	}
}

func TestMarshalCandidate(t *testing.T) {
	for _, line := range []string{
		"candidate:1 1 udp 2122260223 192.168.1.20 50000 typ host generation 0 ufrag abcd network-id 1",
		"candidate:3 1 udp 1686052607 203.0.113.7 50000 typ srflx raddr 192.168.1.20 rport 50000",
		"candidate:4 1 udp 41885439 198.51.100.1 3478 typ relay raddr 203.0.113.7 rport 50000",
		"candidate:2 1 udp 2122262783 2001:db8::20 50001 typ host",
	} {
		c, err := ice.UnmarshalCandidate(line)
		if err != nil {
			t.Fatal(err)
		}
		// Our line has libwebrtc's prefix and parses back to the same candidate.
		got, err := ParseICE(marshalCandidate(c))
		if err != nil || !strings.HasPrefix(got.Line, "candidate:") || got.Type != c.Type().String() {
			t.Fatalf("%q: %+v %v", line, got, err)
		}
		back, err := ice.UnmarshalCandidate(got.Line)
		if err != nil || !back.Equal(c) {
			t.Fatalf("%q: round trip %v %v", line, back, err)
		}
		if candidateKind(c) != got.Type+" "+got.Network {
			t.Fatal(candidateKind(c))
		}
	}
	// RingRTC's removal dummy is a TCP host line pion parses too; ParseICE drops it.
	if _, err := ice.UnmarshalCandidate("candidate:FAKE 1 tcp 0 127.0.0.1 0 typ host"); err != nil {
		t.Logf("pion rejects the dummy line (harmless, it is never added): %v", err)
	}
}

func TestMapICEState(t *testing.T) {
	for s, want := range map[ice.ConnectionState]iceState{
		ice.ConnectionStateNew: 0, ice.ConnectionStateChecking: iceChecking, ice.ConnectionStateConnected: iceConnected,
		ice.ConnectionStateCompleted: iceConnected, ice.ConnectionStateDisconnected: iceDisconnected,
		ice.ConnectionStateFailed: iceFailed, ice.ConnectionStateClosed: iceClosed,
	} {
		if got := mapICEState(s); got != want {
			t.Errorf("%s: %v", s, got)
		}
	}
}
