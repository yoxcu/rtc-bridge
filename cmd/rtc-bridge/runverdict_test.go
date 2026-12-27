package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

var t0 = time.Unix(1000, 0) // the offer

func at(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }

// simulateRun feeds runStats one interval per second for n seconds: meowcaller pulls
// all along, WhatsApp audio and alice's track flow from the second numbered from on
// (alice's ends in the last), and the membership restarts every 4 s.
func simulateRun(n, from int) *runStats { return simulateRunWith(n, from, nil) }

// simulateRunWith is simulateRun with more set by more (if not nil) in second i's stats.
func simulateRunWith(n, from int, more func(i int, s *bridge.Stats)) *runStats {
	st := &runStats{}
	for i := 1; i <= n; i++ {
		s := bridge.Stats{FarTx: media.RingStats{Out: media.SampleRate}}
		if i%4 == 0 {
			s.Matrix.Membership.Restarts = 1
		}
		s.Matrix.LK.TxFrames = 50
		if i >= from {
			s.FarRx = media.RingStats{In: media.SampleRate, Writes: 16, Peak: 0.3}
			s.Matrix.LK.Tracks = []lk.TrackStats{{RemoteTrack: alice, Ended: i == n,
				StreamStats: media.StreamStats{Packets: 50, Samples: 50 * media.FrameSamples, Peak: 0.3}}}
		}
		if more != nil {
			more(i, &s)
		}
		st.add(at(float64(i)), s)
	}
	return st
}

// answeredCall is a healthy answered call: rang 1.5 s after the offer, answered 0.3 s
// after the join at 5 s, 25 s bridged, ended by the caller.
func answeredCall() bridge.Outcome {
	return bridge.Outcome{Result: bridge.Answered, Reason: "whatsapp: terminate",
		Joining: at(0.5), Rang: at(1.5), Bound: at(2), FirstJoin: at(5), Answered: at(5.3), Ready: at(5.8), Ended: at(30.3)}
}

func TestRunVerdictAnswered(t *testing.T) {
	v := simulateRun(31, 6).verdict(answeredCall(), "Alice (+49123)", t0, incoming)
	mustPass(t, v)
	for name, want := range map[string]string{
		"caller":                          "Alice (+49123)",
		"result":                          "answered",
		"end reason":                      "whatsapp: terminate",
		"duration":                        "25.0 s answered, after 5.3 s of ringing",
		"rang the room":                   "1.5 s after the offer",
		"answered after the first joiner": "0.3 s after the first membership",
		"inbound media started":           "0.5 s after answering",
		"joined and publishing":           "1.5 s from call.member",
		"track 1 packets received":        "1300",
	} {
		if c := find(v, name); !strings.Contains(c.What, want) {
			t.Errorf("%s: %q does not contain %q", name, c.What, want)
		}
	}
	for _, c := range v {
		if strings.Contains(c.Name, "recordings") {
			t.Errorf("recordings line without recordings: %+v", c)
		}
	}
}

func TestRunVerdictAnsweredSlowly(t *testing.T) {
	out := answeredCall()
	out.Rang, out.FirstJoin = at(6), at(3) // rang late; answered 2.3 s after the join
	v := simulateRun(31, 6).verdict(out, "x", t0, incoming)
	if c := find(v, "rang the room"); c.Pass {
		t.Errorf("ring after 6 s passed: %s", c.What)
	}
	if c := find(v, "answered after the first joiner"); c.Pass {
		t.Errorf("answer after 2.3 s passed: %s", c.What)
	}
}

func TestRunVerdictAnsweredWithoutRing(t *testing.T) {
	out := answeredCall()
	out.Rang = time.Time{} // someone was in the call already
	v := simulateRun(31, 6).verdict(out, "x", t0, incoming)
	mustPass(t, v)
	if c := find(v, "rang the room"); !c.Info {
		t.Fatalf("%+v", c)
	}
}

// A ring that failed is a FAIL even when someone joined anyway.
func TestRunVerdictAnsweredRingFailed(t *testing.T) {
	out := answeredCall()
	out.Rang, out.RingErr = time.Time{}, errors.New("ringing the room: 429")
	v := simulateRun(31, 6).verdict(out, "x", t0, incoming)
	if c := find(v, "rang the room"); c.Pass || c.Info || !strings.Contains(c.What, "429") {
		t.Fatalf("%+v", c)
	}
}

// meowcaller pulling only silence (the Matrix audio never reached the WhatsApp leg)
// passes the M1 "outbound audio taken" check but not this one.
func TestRunVerdictAnsweredSilentToWhatsApp(t *testing.T) {
	st := simulateRun(31, 6)
	if c := find(st.verdict(answeredCall(), "x", t0, incoming), "Matrix audio reached WhatsApp"); !c.Pass {
		t.Fatalf("%+v", c)
	}
	st = simulateRunWith(31, 6, func(i int, s *bridge.Stats) {
		if i == 31 {
			s.FarTx.Underruns = 31 * media.SampleRate / meowcaller.FrameSamples // every pull was silence
		}
	})
	v := st.verdict(answeredCall(), "x", t0, incoming)
	if c := find(v, "Matrix audio reached WhatsApp"); c.Pass {
		t.Fatalf("%+v", c)
	}
	if c := find(v, "outbound audio taken by meowcaller"); !c.Pass {
		t.Fatalf("%+v", c)
	}
}

func TestRunVerdictAnsweredNoMedia(t *testing.T) {
	// Nothing ever came from WhatsApp or the Matrix side: the M1 and M2 checks fail.
	v := simulateRun(31, 99).verdict(answeredCall(), "x", t0, incoming)
	for _, name := range []string{"inbound packets kept arriving", "remote audio tracks"} {
		if c := find(v, name); c.Pass {
			t.Errorf("%s passed: %s", name, c.What)
		}
	}
	out := answeredCall()
	out.Ready = time.Time{}
	v = simulateRun(31, 99).verdict(out, "x", t0, incoming)
	if c := find(v, "inbound media started"); c.Pass || c.What != "meowcaller never decoded an inbound packet (OnReady)" {
		t.Errorf("%+v", c)
	}
}

func TestRunVerdictUnanswered(t *testing.T) {
	rang := at(1.5)
	for _, c := range []struct {
		name  string
		out   bridge.Outcome
		ok    bool
		check string // a check that must be there, and fail if !ok
	}{
		{"declined", bridge.Outcome{Result: bridge.Declined, Rang: rang, Ended: at(8)}, true, "WhatsApp call rejected"},
		{"declined, reject failed", bridge.Outcome{Result: bridge.Declined, Rang: rang, Ended: at(8),
			Err: errors.New("rejecting the WhatsApp call: send failed")}, false, "WhatsApp call rejected"},
		{"missed", bridge.Outcome{Result: bridge.Missed, Rang: rang, Ended: at(91.5)}, true, "rang the room"},
		{"missed, nobody rung", bridge.Outcome{Result: bridge.Missed, Ended: at(91.5),
			RingErr: errors.New("nobody else in the room to ring")}, false, "rang the room"},
		{"caller gone", bridge.Outcome{Result: bridge.CallerGone, Rang: rang, Ended: at(20)}, true, "rang the room"},
		{"caller gone before the ring", bridge.Outcome{Result: bridge.CallerGone, Ended: at(1)}, true, "rang the room"},
		{"caller gone, ringing failed", bridge.Outcome{Result: bridge.CallerGone, Ended: at(20),
			RingErr: errors.New("ringing the room: 429")}, false, "rang the room"},
		{"interrupted", bridge.Outcome{Result: bridge.Interrupted, Rang: rang, Ended: at(4)}, true, "rang the room"},
		{"failed", bridge.Outcome{Result: bridge.Failed, Reason: "joining the Matrix call: 403", Ended: at(1),
			Err: errors.New("joining the Matrix call: 403")}, false, "call set up"},
	} {
		t.Run(c.name, func(t *testing.T) {
			v := simulateRun(3, 99).verdict(c.out, "x", t0, incoming)
			if v.OK() != c.ok {
				var b strings.Builder
				v.Print(&b, "test", "")
				t.Fatalf("ok = %v\n%s", v.OK(), b.String())
			}
			if chk := find(v, c.check); !c.ok && chk.Pass {
				t.Fatalf("%+v", chk)
			}
			if find(v, "result").What != string(c.out.Result) {
				t.Fatal("result line")
			}
			for _, chk := range v {
				if chk.Name == "inbound media started" || chk.Name == "joined and publishing" {
					t.Fatalf("media checks for an unanswered call: %+v", chk)
				}
			}
		})
	}
	v := simulateRun(3, 99).verdict(bridge.Outcome{Result: bridge.Declined, Rang: rang, Ended: at(8)}, "x", t0, incoming)
	if c := find(v, "duration"); c.What != "8.0 s from the offer to the end" {
		t.Fatal(c.What)
	}
}

func TestRunVerdictInterruptedAfterAnswer(t *testing.T) {
	out := answeredCall()
	out.Result, out.Reason = bridge.Interrupted, "interrupted"
	v := simulateRun(31, 6).verdict(out, "x", t0, incoming)
	mustPass(t, v)
	find(v, "inbound media started") // an answered call is judged as one
	if !strings.Contains(confirmText(out, incoming, false), "by ear") {
		t.Fatal(confirmText(out, incoming, false))
	}
	if strings.Contains(confirmText(bridge.Outcome{Result: bridge.Missed}, incoming, false), "by ear") {
		t.Fatal("by-ear check for a missed call")
	}
}

// dialledCall is a healthy outgoing call: the command at t0, rang 1.5 s later, the
// first joiner at 5 s, dialled 0.4 s later, accepted at 9 s (inbound media at 9.3 s,
// meowcaller pulling since the offer ack), 25 s bridged.
func dialledCall() bridge.Outcome {
	return bridge.Outcome{Result: bridge.Answered, Reason: "whatsapp: hung up by the peer", Joining: at(0.5),
		Rang: at(1.5), Bound: at(2), FirstJoin: at(5), Dialed: at(5.4), Answered: at(9), Ready: at(9.3), Ended: at(34)}
}

func TestRunVerdictOutboundAnswered(t *testing.T) {
	out := dialledCall()
	v := simulateRun(35, 10).verdict(out, "Bob (+49173)", t0, outgoing)
	mustPass(t, v)
	for name, want := range map[string]string{
		"callee":                         "Bob (+49173)",
		"duration":                       "25.0 s answered, 9.0 s after the command",
		"rang the room":                  "1.5 s after the command",
		"dialled after the first joiner": "0.4 s after the first membership",
		"WhatsApp rang":                  "3.6 s until the accept",
		"inbound media started":          "0.3 s after answering",
		"call long enough to judge":      "25.0 s answered",
	} {
		if c := find(v, name); !strings.Contains(c.What, want) {
			t.Errorf("%s: %q does not contain %q", name, c.What, want)
		}
	}
	for _, c := range v {
		if c.Name == "caller" || c.Name == "answered after the first joiner" {
			t.Errorf("inbound line in an outbound verdict: %+v", c)
		}
	}
	if got := outgoing.title(out); got != "outgoing call result (answered)" {
		t.Fatal(got)
	}
	if got := incoming.title(out); got != "incoming call result (answered)" {
		t.Fatal(got)
	}
	if c := confirmText(out, outgoing, false); !strings.Contains(c, "the callee and the Element user") {
		t.Fatal(c)
	}

	// meowcaller may decode the callee's first packet before the accept arrives.
	out.Ready = at(8.5)
	if c := find(simulateRun(35, 10).verdict(out, "x", t0, outgoing), "inbound media started"); !c.Pass ||
		!strings.Contains(c.What, "0.0 s after answering") {
		t.Fatalf("%+v", c)
	}

	// Dialled late, and nobody was rung (someone was in the call already).
	out = dialledCall()
	out.Rang, out.FirstJoin = time.Time{}, at(1)
	v = simulateRun(35, 10).verdict(out, "x", t0, outgoing)
	if c := find(v, "dialled after the first joiner"); c.Pass {
		t.Errorf("dial 4.4 s after the join passed: %s", c.What)
	}
	if c := find(v, "rang the room"); !c.Info || !strings.Contains(c.What, "already in the call") {
		t.Errorf("%+v", c)
	}
}

func TestRunVerdictOutboundUnanswered(t *testing.T) {
	rang, join, dialed := at(1.5), at(5), at(5.4)
	for _, c := range []struct {
		name   string
		out    bridge.Outcome
		ok     bool
		check  string // a check that must be there, and fail if !ok
		rangWA string // the "WhatsApp rang" line must contain this; "" = no such line
	}{
		{"declined", bridge.Outcome{Result: bridge.Declined, Reason: "whatsapp: rejected", Rang: rang, FirstJoin: join,
			Dialed: dialed, Ended: at(12)}, true, "dialled after the first joiner", "6.6 s until the end"},
		{"declined at once", bridge.Outcome{Result: bridge.Declined, Reason: "whatsapp: rejected", Rang: rang,
			FirstJoin: join, Dialed: dialed, Ended: at(5.9)}, true, "dialled after the first joiner", "meowcaller #25"},
		{"missed", bridge.Outcome{Result: bridge.Missed, Reason: "no answer on WhatsApp within 1m0s", Rang: rang,
			FirstJoin: join, Dialed: dialed, Ended: at(65.4)}, true, "WhatsApp rang", "60.0 s until the end"},
		{"caller gone while WhatsApp rang", bridge.Outcome{Result: bridge.CallerGone,
			Reason: "everyone left the Matrix call", Rang: rang, FirstJoin: join, Dialed: dialed, Ended: at(20)},
			true, "dialled after the first joiner", "14.6 s until the end"},
		{"nobody joined", bridge.Outcome{Result: bridge.CallerGone, Reason: "nobody joined within 1m30s", Rang: rang,
			Ended: at(91.5)}, true, "rang the room", ""},
		{"ring failed", bridge.Outcome{Result: bridge.CallerGone, Reason: "nobody joined within 1m30s",
			RingErr: errors.New("ringing the room: 429"), Ended: at(91.5)}, false, "rang the room", ""},
		{"dial failed", bridge.Outcome{Result: bridge.Failed, Reason: "dialling WhatsApp: place call: no LID",
			Rang: rang, FirstJoin: join, Ended: at(6), Err: errors.New("dialling WhatsApp: place call: no LID")},
			false, "call set up", ""},
		{"refused by the server", bridge.Outcome{Result: bridge.Failed, Reason: "whatsapp: server:403", Rang: rang,
			FirstJoin: join, Dialed: dialed, Ended: at(6), Err: errors.New("whatsapp: server:403")},
			false, "call set up", "0.6 s until the end"},
		{"interrupted while WhatsApp rang", bridge.Outcome{Result: bridge.Interrupted, Reason: "interrupted",
			Rang: rang, FirstJoin: join, Dialed: dialed, Ended: at(8)}, true, "WhatsApp rang", "2.6 s until the end"},
	} {
		t.Run(c.name, func(t *testing.T) {
			v := simulateRun(3, 99).verdict(c.out, "x", t0, outgoing)
			if v.OK() != c.ok {
				var b strings.Builder
				v.Print(&b, "test", "")
				t.Fatalf("ok = %v\n%s", v.OK(), b.String())
			}
			if chk := find(v, c.check); !c.ok && chk.Pass {
				t.Fatalf("%+v", chk)
			}
			var rangWA *probe.Check
			for i, chk := range v {
				switch chk.Name {
				case "inbound media started", "joined and publishing", "WhatsApp call rejected", "answered after the first joiner":
					t.Fatalf("unexpected check for an unanswered outgoing call: %+v", chk)
				case "WhatsApp rang":
					rangWA = &v[i]
				}
			}
			switch {
			case c.rangWA == "" && rangWA != nil:
				t.Fatalf("WhatsApp rang without a dial: %+v", rangWA)
			case c.rangWA != "" && (rangWA == nil || !rangWA.Info || !strings.Contains(rangWA.What, c.rangWA)):
				t.Fatalf("WhatsApp rang: %+v, want %q", rangWA, c.rangWA)
			}
			if c.name != "declined at once" && rangWA != nil && strings.Contains(rangWA.What, "#25") {
				t.Fatal("quick-reject hint for a slow end")
			}
		})
	}
	v := simulateRun(3, 99).verdict(bridge.Outcome{Result: bridge.CallerGone, Rang: rang, Ended: at(91.5)}, "x", t0, outgoing)
	if c := find(v, "duration"); c.What != "91.5 s from the command to the end" {
		t.Fatal(c.What)
	}
	if c := confirmText(bridge.Outcome{Result: bridge.Missed}, outgoing, false); !strings.Contains(c, "callee's phone") {
		t.Fatal(c)
	}
}
