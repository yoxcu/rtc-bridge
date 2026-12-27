package bridge

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// texts are what a call says about its network: the notices, the reason and the error.
type texts struct {
	notices []string
	reason  string
	err     string // "" without an error
}

// networkCase drives one call to an end that the network shows in.
type networkCase struct {
	name string
	run  func(t *testing.T, o CallOptions) *run
	want texts // with Network{Name: "Signal"}
}

// networkCases cover every notice and every far-side reason of both directions.
func networkCases() []networkCase {
	answeredIn := func(t *testing.T, o CallOptions) *run {
		r := newRun().start(o)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
		r.wa.end("hangup")
		return r
	}
	endWhileRinging := func(reason string) func(t *testing.T, o CallOptions) *run {
		return func(t *testing.T, o CallOptions) *run {
			r := ringing(t, o)
			r.wa.end(reason)
			return r
		}
	}
	const inStart, outStart = "Incoming Signal call from Alice (+491)", "Calling Alice (+491) on Signal: join the call"
	return []networkCase{
		{"inbound answered", answeredIn,
			texts{[]string{inStart, "Signal call from Alice (+491) ended after 0:00"}, "signal: hangup", ""}},
		{"inbound declined", func(t *testing.T, o CallOptions) *run {
			r := newRun()
			r.wa.rejectErr = errors.New("send failed")
			r.start(o)
			r.rang(t)
			r.events <- decline(alice, notif)
			return r
		}, texts{[]string{inStart, "Declined Signal call from Alice (+491)"}, "declined by @alice:hs",
			"rejecting the Signal call: send failed"}},
		{"inbound missed", func(t *testing.T, o CallOptions) *run {
			o.RingTimeout = 50 * time.Millisecond
			return newRun().start(o)
		}, texts{[]string{inStart, "Missed Signal call from Alice (+491)"}, "nobody joined within 50ms", ""}},
		{"inbound caller gone", func(t *testing.T, o CallOptions) *run {
			r := newRun().start(o)
			r.rang(t)
			r.wa.end("timeout")
			return r
		}, texts{[]string{inStart, "Missed Signal call from Alice (+491)"}, "signal: timeout", ""}},
		{"inbound failed", func(t *testing.T, o CallOptions) *run {
			r := newRun()
			r.wa.answerErr = errors.New("send accept")
			r.start(o)
			r.rang(t)
			r.events <- joined(alice, key1)
			return r
		}, texts{[]string{inStart, "Signal call from Alice (+491) failed: answering the Signal call: send accept"},
			"answering the Signal call: send accept", "answering the Signal call: send accept"}},
		{"inbound answered elsewhere", func(t *testing.T, o CallOptions) *run {
			r := newRun().start(o)
			r.rang(t)
			r.wa.end(AnsweredElsewhere)
			return r
		}, texts{[]string{inStart, "Signal call from Alice (+491) answered on another device"},
			"signal: " + AnsweredElsewhere, ""}},
		{"inbound watchdog", func(t *testing.T, o CallOptions) *run {
			o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 20*time.Millisecond, 60*time.Millisecond
			r := newRun().start(o)
			r.rang(t)
			r.events <- joined(alice, key1)
			return r
		}, texts{[]string{inStart, "Signal call from Alice (+491) ended after 0:00"},
			"watchdog: no Signal audio for 60ms", ""}},
		{"outbound answered", func(t *testing.T, o CallOptions) *run {
			r := ringing(t, o)
			r.accept(t)
			r.wa.end("hung up by the peer")
			return r
		}, texts{[]string{outStart, "Signal call to Alice (+491) ended after 0:00"}, "signal: hung up by the peer", ""}},
		{"outbound declined", endWhileRinging(CalleeRejected),
			texts{[]string{outStart, "Alice (+491) declined the Signal call"}, "signal: rejected", ""}},
		{"outbound missed", func(t *testing.T, o CallOptions) *run {
			o.Network.DialTimeout = 50 * time.Millisecond
			return ringing(t, o)
		}, texts{[]string{outStart, "Alice (+491) did not answer on Signal"}, "no answer on Signal within 50ms", ""}},
		{"outbound missed by the far side", endWhileRinging("timeout"),
			texts{[]string{outStart, "Alice (+491) did not answer on Signal"}, "signal: timeout", ""}},
		{"outbound cancelled", func(t *testing.T, o CallOptions) *run {
			r := ringing(t, o)
			r.events <- left(alice, key1)
			return r
		}, texts{[]string{outStart, "Call to Alice (+491) cancelled"}, "everyone left the Matrix call", ""}},
		{"outbound refused", endWhileRinging("server:403"),
			texts{[]string{outStart, "Call to Alice (+491) failed: signal: server:403"}, "signal: server:403",
				"signal: server:403"}},
		{"outbound dial fails", func(t *testing.T, o CallOptions) *run {
			r := newRun().dialOut(o, errors.New("no devices"), nil)
			r.rang(t)
			r.events <- joined(alice, key1)
			return r
		}, texts{[]string{outStart, "Call to Alice (+491) failed: dialling Signal: no devices"},
			"dialling Signal: no devices", "dialling Signal: no devices"}},
	}
}

// runTexts runs c with network n and returns its texts and its log.
func runTexts(t *testing.T, c networkCase, n Network) (texts, string) {
	t.Helper()
	o, logs := logged()
	o.Network = n
	r := c.run(t, o)
	out := r.wait(t)
	got := texts{notices: r.room.posted(), reason: out.Reason}
	if out.Err != nil {
		got.err = out.Err.Error()
	}
	return got, logs.String()
}

func (x texts) equal(y texts) bool {
	return slices.Equal(x.notices, y.notices) && x.reason == y.reason && x.err == y.err
}

// A Signal call names Signal in every notice, reason and log line, and WhatsApp nowhere.
func TestNetworkNotices(t *testing.T) {
	for _, c := range networkCases() {
		t.Run(c.name, func(t *testing.T) {
			got, log := runTexts(t, c, Network{Name: "Signal"})
			if !got.equal(c.want) {
				t.Errorf("texts = %q, want %q", got, c.want)
			}
			for _, s := range append(slices.Clone(got.notices), got.reason, got.err, log) {
				if strings.Contains(strings.ToLower(s), "whatsapp") {
					t.Errorf("names WhatsApp: %q", s)
				}
			}
		})
	}
}

// The media joins with the network's codec: H.264 unless it says otherwise.
func TestNetworkCodec(t *testing.T) {
	for _, n := range []Network{{}, {Name: "Signal", Codec: media.VP8}} {
		o := options()
		o.Network, o.RingTimeout = n, 20*time.Millisecond
		r := newRun()
		r.call.codec = 99
		r.start(o)
		r.wait(t)
		r.call.mu.Lock()
		if r.call.codec != n.Codec {
			t.Errorf("%q: ConnectMedia got codec %d, want %s", n.Name, r.call.codec, n.Codec)
		}
		r.call.mu.Unlock()
	}
}

// The zero Network is WhatsApp: the same texts as Network{Name: "WhatsApp"}, which are
// the Signal ones with the name swapped.
func TestNetworkZeroIsWhatsApp(t *testing.T) {
	swap := strings.NewReplacer("Signal", "WhatsApp", "signal: ", "whatsapp: ")
	for _, c := range networkCases() {
		t.Run(c.name, func(t *testing.T) {
			zero, _ := runTexts(t, c, Network{})
			named, _ := runTexts(t, c, Network{Name: "WhatsApp"})
			if !zero.equal(named) {
				t.Errorf("Network{} texts = %q, Network{WhatsApp} %q", zero, named)
			}
			want := texts{reason: swap.Replace(c.want.reason), err: swap.Replace(c.want.err)}
			for _, n := range c.want.notices {
				want.notices = append(want.notices, swap.Replace(n))
			}
			if !zero.equal(want) {
				t.Errorf("Network{} texts = %q, want %q", zero, want)
			}
		})
	}
}

// With default options the 9 log messages built from the network are WhatsApp's,
// byte for byte (sg2-plan S18's msg-before.txt; the watchdog's lost its meowcaller
// suffix, SD30). Runbooks grep them (docs/m3.md, m4.md, m5.md, m7.md). A Signal call
// logs the same messages with Signal in them, and WhatsApp nowhere in its log.
func TestDefaultNetworkLogLines(t *testing.T) {
	toSignal := strings.NewReplacer("WhatsApp", "Signal")
	for _, c := range []struct {
		msg string
		run func(t *testing.T, o CallOptions) *run
	}{
		{"answered the WhatsApp call", func(t *testing.T, o CallOptions) *run {
			r := newRun().start(o)
			r.rang(t)
			r.events <- joined(alice, key1)
			waitFor(t, "answer", func() bool { return slices.Contains(r.wa.calls(), "answer") })
			r.wa.end("hangup")
			return r
		}},
		{"ring declined: rejecting the WhatsApp call", func(t *testing.T, o CallOptions) *run {
			r := newRun().start(o)
			r.rang(t)
			r.events <- decline(alice, notif)
			return r
		}},
		{"nobody is in the Matrix call any more: not dialling WhatsApp", func(t *testing.T, o CallOptions) *run {
			o.NoRing = true
			r := newRun()
			r.call.present = map[string]rtc.CallMember{key1: {Sender: alice, Timestamp: 1}} // left again
			return r.dialOut(o, nil, nil)
		}},
		{"dialling WhatsApp", func(t *testing.T, o CallOptions) *run {
			r := ringing(t, o)
			r.events <- left(alice, key1)
			return r
		}},
		{"dialled WhatsApp: ringing", func(t *testing.T, o CallOptions) *run {
			r := ringing(t, o)
			r.events <- left(alice, key1)
			return r
		}},
		{"ring declined: not dialling WhatsApp", func(t *testing.T, o CallOptions) *run {
			r := newRun().dialOut(o, nil, nil)
			r.rang(t)
			r.events <- decline(alice, notif)
			return r
		}},
		{"the callee accepted the WhatsApp call", func(t *testing.T, o CallOptions) *run {
			r := ringing(t, o)
			r.accept(t)
			r.wa.end("hung up by the peer")
			return r
		}},
		{"the callee accepted the WhatsApp call as it ended", func(t *testing.T, o CallOptions) *run {
			r := newRun()
			r.dialOut(o, nil, func() { close(r.wa.accepted); r.wa.end("rejected") })
			r.rang(t)
			r.events <- joined(alice, key1)
			return r
		}},
		{"no inbound audio from WhatsApp", func(t *testing.T, o CallOptions) *run {
			o.StatsEvery, o.SilenceWarn, o.NoMediaTimeout = 5*time.Millisecond, 20*time.Millisecond, 60*time.Millisecond
			r := newRun().start(o)
			r.rang(t)
			r.events <- joined(alice, key1)
			return r
		}},
	} {
		t.Run(c.msg, func(t *testing.T) {
			o, logs := logged()
			c.run(t, o).wait(t)
			if logs.line(c.msg) == nil {
				t.Errorf("no log line %q in:\n%s", c.msg, logs)
			}
		})
		t.Run(toSignal.Replace(c.msg), func(t *testing.T) {
			o, logs := logged()
			o.Network = Network{Name: "Signal"}
			c.run(t, o).wait(t)
			if msg := toSignal.Replace(c.msg); logs.line(msg) == nil {
				t.Errorf("no log line %q in:\n%s", msg, logs)
			}
			if strings.Contains(strings.ToLower(logs.String()), "whatsapp") {
				t.Errorf("names WhatsApp:\n%s", logs)
			}
		})
	}
}
