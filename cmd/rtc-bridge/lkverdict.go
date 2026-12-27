package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

// lk-test thresholds (M2).
const (
	maxSetup = 10 * time.Second // call.member sent → our track bound
	maxLoss  = 0.05             // per remote track, of sequence numbers
)

// lkStats accumulates per-second room and membership stats into what M2 is judged on.
type lkStats struct {
	start time.Time // just before the call.member was sent
	bound time.Time // our track bound: media can flow

	restarts, restartErrors, rejoins int
	lastError                        string
	lastErrorAt, lastRestartAt       time.Time

	txFrames, txBytes, txErrors, reconnects int
	subscribedToUs                          bool

	tracks []*trackAcc // in order of first appearance
}

// trackAcc is one remote track over the whole run. A track the SDK resubscribes after
// a restart keeps its RemoteTrack, so it stays one entry.
type trackAcc struct {
	lk.RemoteTrack
	media.StreamStats
	reorder media.ReorderStats
	lastRx  time.Time
	maxGap  time.Duration // longest run without packets that packets ended
	tail    time.Duration // the current run without packets
	ended   bool
}

func (s *lkStats) markBound(t time.Time) {
	if s.bound.IsZero() {
		s.bound = t
	}
}

// add folds in one interval ending at now.
func (s *lkStats) add(now time.Time, st lk.Stats, ms rtc.MembershipStats) {
	s.txFrames += st.TxFrames
	s.txBytes += st.TxBytes
	s.txErrors += st.TxErrors
	s.reconnects += st.Reconnects
	s.subscribedToUs = s.subscribedToUs || st.RemoteSubscribedToUs

	s.restarts += ms.Restarts
	s.rejoins += ms.Rejoins
	if ms.Restarts > 0 {
		s.lastRestartAt = now
	}
	if ms.RestartErrors > 0 {
		s.restartErrors += ms.RestartErrors
		s.lastError, s.lastErrorAt = ms.LastError, now
	}

	for _, ts := range st.Tracks {
		t := s.track(ts.RemoteTrack)
		if ts.Packets > 0 {
			t.maxGap, t.tail = max(t.maxGap, t.tail), 0
			t.lastRx = now
		} else if !t.lastRx.IsZero() {
			t.tail = now.Sub(t.lastRx)
		}
		t.StreamStats.Add(ts.StreamStats)
		t.reorder.Add(ts.Reorder)
		t.ended = ts.Ended
	}
}

// finish folds in the last interval, taken after Room.Close. Close ended every track,
// so here Ended does not mean the sender left: a track that went quiet before is a stall.
func (s *lkStats) finish(end time.Time, st lk.Stats, ms rtc.MembershipStats) {
	for i := range st.Tracks {
		st.Tracks[i].Ended = false
	}
	s.add(end, st, ms)
}

func (s *lkStats) track(rt lk.RemoteTrack) *trackAcc {
	for _, t := range s.tracks {
		if t.RemoteTrack == rt {
			return t
		}
	}
	t := &trackAcc{RemoteTrack: rt}
	s.tracks = append(s.tracks, t)
	return t
}

// verdict judges the run. The membership must have stayed alive (a restart after the
// last error counts as recovered), and every remote track must have arrived with little
// loss, without stalls and not silent. rec lists each track's recordings.
func (s *lkStats) verdict(end time.Time, rec map[lk.RemoteTrack][]string) probe.Verdict {
	var v probe.Verdict
	if s.bound.IsZero() {
		v = append(v, probe.Check{Name: "joined and publishing", What: "our track was never bound: no audio could flow (see lksdk warnings)"})
	} else {
		d := s.bound.Sub(s.start)
		v = append(v, probe.Check{Pass: d <= maxSetup, Name: "joined and publishing",
			What: fmt.Sprintf("%.1f s from call.member to our track bound (need ≤ %.0f s)", d.Seconds(), maxSetup.Seconds())})
	}

	mem := fmt.Sprintf("%d restarts, %d errors, %d rejoins", s.restarts, s.restartErrors, s.rejoins)
	recovered := s.restartErrors == 0 || s.lastRestartAt.After(s.lastErrorAt)
	if s.restartErrors > 0 {
		state := "not recovered"
		if recovered {
			state = "recovered"
		}
		mem += fmt.Sprintf(" (%s; last: %s)", state, s.lastError)
	}
	v = append(v, probe.Check{Pass: s.restarts > 0 && recovered, Name: "membership kept alive", What: mem})

	v = append(v, probe.Check{Pass: len(s.tracks) > 0, Name: "remote audio tracks", What: tracksWhat(len(s.tracks))})
	for i, t := range s.tracks {
		v = append(v, t.checks(fmt.Sprintf("track %d", i+1), end, rec[t.RemoteTrack])...)
	}

	who := "yes"
	if !s.subscribedToUs {
		who = "no: nobody heard the tone"
	}
	v = append(v, probe.Check{Info: true, Name: "someone subscribed to our track", What: who})
	v = append(v, probe.Check{Info: true, Name: "outbound audio",
		What: fmt.Sprintf("%d frames (%.1f s), %.0f kB, %d errors; %d livekit reconnects",
			s.txFrames, media.Duration(s.txFrames*media.FrameSamples).Seconds(), float64(s.txBytes)/1000, s.txErrors, s.reconnects)})
	return v
}

func tracksWhat(n int) string {
	if n == 0 {
		return "none: join the call in the room from Element (audio on)"
	}
	return fmt.Sprint(n)
}

// checks judges one track. A track that ended (its sender left) is not blamed for the
// silence before the end; a live one is, up to end. rec are its recordings; without
// any (run records nothing) the line is left out.
func (t *trackAcc) checks(name string, end time.Time, rec []string) probe.Verdict {
	v := probe.Verdict{{Info: true, Name: name, What: fmt.Sprintf("%s (%s)", t.Identity, t.TrackSID)}}
	v = append(v, probe.Check{Pass: t.Packets > 0, Name: name + " packets received", What: fmt.Sprint(t.Packets)})
	if t.Packets > 0 {
		loss := float64(t.Lost) / float64(t.Packets+t.Lost)
		v = append(v, probe.Check{Pass: loss <= maxLoss, Name: name + " loss",
			What: fmt.Sprintf("%d lost (%.1f %%, need ≤ %.0f %%)", t.Lost, 100*loss, 100*maxLoss)})
		gap := t.maxGap
		if !t.ended {
			gap = max(gap, end.Sub(t.lastRx))
		}
		v = append(v, probe.GapCheck(name+" packets kept arriving", gap))
		v = append(v, probe.PeakCheck(name+" audio not silent", t.Peak, "speak into the mic"))
		v = append(v, probe.Check{Info: true, Name: name + " recovery",
			What: fmt.Sprintf("FEC %d, PLC %d frames (%.1f s concealed), DTX %d packets in %d pauses, late %d, dup %d, "+
				"max hold %d ms, resyncs %d, decode errors %d",
				t.FEC, t.PLCFrames, media.Duration(t.ConcealedSamples).Seconds(), t.DTXPackets, t.DTXGaps,
				t.reorder.Late, t.reorder.Dup, t.reorder.MaxHold.Milliseconds(), t.Resyncs+t.reorder.Resyncs, t.DecodeErrors)})
	}
	if len(rec) > 0 {
		what := strings.Join(rec, ", ")
		if t.Packets > 0 {
			what += fmt.Sprintf(" (%.1f s of audio decoded)", media.Duration(t.Samples).Seconds())
		}
		v = append(v, probe.Check{Info: true, Name: name + " recordings", What: what})
	}
	return v
}
