package sig

import (
	"reflect"
	"testing"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// Add sums the per-interval counters of Call.Stats into a call's totals: counts add,
// the Opus size range widens (0 = no packet), peaks take the maximum, the fill the
// newer level, and the maps merge without aliasing b's.
func TestStatsAdd(t *testing.T) {
	audio, data := Stream{SSRC: 1002, PT: 102}, Stream{SSRC: 0xD, PT: 101}
	var total Stats
	total.Add(Stats{}) // nothing yet: stays zero, maps nil
	if !reflect.DeepEqual(total, Stats{}) {
		t.Fatalf("after an empty interval: %+v", total)
	}
	b := Stats{
		Rx:     media.RingStats{In: 16000, Writes: 17, Peak: 0.5, Fill: 1600},
		Stream: media.StreamStats{Packets: 17, Lost: 1},
		In:     map[Stream]int{audio: 17, data: 1}, RTCPIn: map[uint8]int{200: 1},
		OpusMin: 80, OpusMax: 90, LBRR: 17, SRTPFail: 1, TxPackets: 16, DataIn: 1, DataOut: 1,
	}
	total.Add(b)
	total.Add(Stats{}) // a quiet second: no Opus sizes, so the range stays
	total.Add(Stats{
		Rx:     media.RingStats{In: 8000, Writes: 8, Peak: 0.25, Fill: 800, Underruns: 1},
		Stream: media.StreamStats{Packets: 8, PLCFrames: 2},
		In:     map[Stream]int{audio: 8}, OpusMin: 70, OpusMax: 85,
		TxPackets: 17, TxSilent: 1, DataErrors: 1, BadLines: 2, EarlyAudio: 3,
	})
	want := Stats{
		Rx:     media.RingStats{In: 24000, Writes: 25, Peak: 0.5, Fill: 800, Underruns: 1},
		Stream: media.StreamStats{Packets: 25, Lost: 1, PLCFrames: 2},
		In:     map[Stream]int{audio: 25, data: 1}, RTCPIn: map[uint8]int{200: 1},
		OpusMin: 70, OpusMax: 90, LBRR: 17, SRTPFail: 1, TxPackets: 33, TxSilent: 1,
		DataIn: 1, DataOut: 1, DataErrors: 1, BadLines: 2, EarlyAudio: 3,
	}
	if !reflect.DeepEqual(total, want) {
		t.Fatalf("total\n got %+v\nwant %+v", total, want)
	}
	if b.In[audio] != 17 {
		t.Fatal("Add changed its argument's map")
	}
}

// Tx counts our audio as a ring does: AudioFrame's samples per packet sent, and the
// empty pulls as underruns (sig-test's verdict and pkg/sigleg read it).
func TestStatsTx(t *testing.T) {
	s := Stats{TxPackets: 3, TxSilent: 2, Rx: media.RingStats{Out: 7}}
	if got, want := s.Tx(), (media.RingStats{Out: 3 * 960, Underruns: 2}); got != want {
		t.Fatalf("%+v, want %+v", got, want)
	}
	if got := (Stats{}).Tx(); got != (media.RingStats{}) {
		t.Fatalf("%+v", got)
	}
}

// The caller's four kinds keep their values after the callee's, and End.String names the
// device of each kind that has one.
func TestEndStrings(t *testing.T) {
	if EndDeclined != EndReplaced+1 || EndBusy != EndReplaced+2 || EndNeedPermission != EndReplaced+3 || EndGlare != EndReplaced+4 {
		t.Fatal("EndKind values moved")
	}
	for _, c := range []struct {
		e    End
		want string
	}{
		{End{Kind: EndDeclined, Device: 3, Via: "signalling", SentHangup: true}, "declined (3) via signalling, hangup sent"},
		{End{Kind: EndBusy, Device: 1, SentHangup: true}, "busy (1), hangup sent"},
		{End{Kind: EndNeedPermission, Device: 2, Via: "rtp data"}, "needs permission (2) via rtp data"},
		{End{Kind: EndGlare, Reason: "the callee's call won", SentHangup: true}, "glare: the callee's call won, hangup sent"},
		{End{Kind: EndAcceptedElsewhere, Device: 1, Via: "signalling"}, "accepted on another device (1) via signalling"},
		{End{Kind: EndRemote, Device: 4, Via: "rtp data"}, "remote hangup via rtp data"},
		{End{Kind: EndTimeout, SentHangup: true}, "ring timeout, hangup sent"},
		{End{Kind: EndKind(99)}, "end(99)"},
	} {
		if got := c.e.String(); got != c.want {
			t.Errorf("%+v: %q, want %q", c.e, got, c.want)
		}
	}
}
