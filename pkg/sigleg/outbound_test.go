package sigleg_test

import (
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
)

var _ bridge.OutboundLeg = (*sigleg.Outbound)(nil)

// outCall is a fake outgoing call: its channels and End are the test's.
type outCall struct {
	accepted, ended, ready chan struct{}
	out                    media.Source

	mu      sync.Mutex
	end     sig.End
	hangups []string
	playing media.Source
	stats   sig.Stats
	video   sig.VideoHandler
}

func newOutCall() *outCall {
	return &outCall{accepted: make(chan struct{}), ended: make(chan struct{}), ready: make(chan struct{}),
		out: media.NewMixer()}
}

func (c *outCall) Accepted() <-chan struct{} { return c.accepted }
func (c *outCall) Ended() <-chan struct{}    { return c.ended }
func (c *outCall) Ready() <-chan struct{}    { return c.ready }
func (c *outCall) AudioOut() media.Source    { return c.out }

func (c *outCall) End() sig.End {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.end
}

func (c *outCall) Hangup(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hangups = append(c.hangups, reason)
}

func (c *outCall) Play(src media.Source) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.playing = src
}

func (c *outCall) Stats() sig.Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

func (c *outCall) SetVideo(h sig.VideoHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.video = h
}

func (c *outCall) SetCamera(bool) error             { return nil }
func (c *outCall) SendVideo(media.VideoFrame) error { return nil }
func (c *outCall) RequestKeyframe()                 {}

func (c *outCall) finish(e sig.End) {
	c.mu.Lock()
	c.end = e
	c.mu.Unlock()
	close(c.ended)
}

// outboundEnds is the EndReason table: every EndKind (TestOutboundEndReasonCoversEveryKind).
var outboundEnds = []struct {
	end     sig.End
	want    string
	refused bool
	logged  bool // the rejection's Info line
}{
	{sig.End{Kind: sig.EndLocal, Reason: "everyone left the Matrix call", SentHangup: true}, "local hangup: everyone left the Matrix call, hangup sent", false, false},
	{sig.End{Kind: sig.EndDropped, Reason: "shutdown", SentHangup: true}, "dropped: shutdown, hangup sent", false, false},
	{sig.End{Kind: sig.EndDropped, Reason: "offer not sent: refused"}, "dropped: offer not sent: refused", false, false},
	{sig.End{Kind: sig.EndRemote, Via: "rtp data"}, "remote hangup via rtp data", false, false},
	{sig.End{Kind: sig.EndAcceptedElsewhere, Device: 1, Via: "signalling"}, "accepted on another device (1) via signalling", false, false},
	{sig.End{Kind: sig.EndDeclinedElsewhere, Device: 1, Via: "signalling"}, "declined on another device (1) via signalling", false, false},
	{sig.End{Kind: sig.EndBusyElsewhere, Device: 1, Via: "signalling"}, "busy on another device (1) via signalling", false, false},
	{sig.End{Kind: sig.EndTimeout, SentHangup: true}, "ring timeout, hangup sent", false, false},
	{sig.End{Kind: sig.EndICEFailed, SentHangup: true}, "ICE failed, hangup sent", false, false},
	{sig.End{Kind: sig.EndReplaced}, "replaced by a new call", false, false},
	{sig.End{Kind: sig.EndDeclined, Device: 3, Via: "signalling", SentHangup: true}, bridge.CalleeRejected, false, true},
	{sig.End{Kind: sig.EndBusy, Device: 1, SentHangup: true}, bridge.CalleeRejected, false, true},
	{sig.End{Kind: sig.EndNeedPermission, Device: 1, Via: "signalling", SentHangup: true}, "needs permission (1) via signalling, hangup sent", true, false},
	{sig.End{Kind: sig.EndGlare, Reason: "the callee's call won", SentHangup: true}, "glare: the callee's call won, hangup sent", false, false},
}

func TestOutboundEndReason(t *testing.T) {
	for _, tc := range outboundEnds {
		c := newOutCall()
		var log syncBuf
		l := sigleg.NewOutbound(c, zerolog.New(&log))
		if got := l.EndReason(); got != "" {
			t.Errorf("EndReason before the end = %q", got)
		}
		c.finish(tc.end)
		if !isClosed(l.Done()) {
			t.Errorf("%v: Done not closed with Ended", tc.end.Kind)
		}
		if got := l.EndReason(); got != tc.want {
			t.Errorf("%v: EndReason = %q, want %q", tc.end.Kind, got, tc.want)
		}
		_ = l.EndReason() // a second call logs nothing more
		if got := l.Refused(); got != tc.refused {
			t.Errorf("%v: Refused = %v, want %v", tc.end.Kind, got, tc.refused)
		}
		lines := strings.Count(log.String(), "signal call rejected by the callee")
		if want := map[bool]int{true: 1}[tc.logged]; lines != want {
			t.Errorf("%v: %d rejection lines, want %d: %s", tc.end.Kind, lines, want, log.String())
		}
		if tc.logged && !strings.Contains(log.String(), `"device":`+strconv.Itoa(int(tc.end.Device))) {
			t.Errorf("%v: the rejection line has no device: %s", tc.end.Kind, log.String())
		}
	}
}

// Every EndKind has a row in TestOutboundEndReason's table.
func TestOutboundEndReasonCoversEveryKind(t *testing.T) {
	rows := map[sig.EndKind]bool{}
	for _, tc := range outboundEnds {
		rows[tc.end.Kind] = true
	}
	for k := sig.EndLocal; k <= sig.EndGlare; k++ {
		if !rows[k] {
			t.Errorf("EndKind %v has no row", k)
		}
	}
	if s := (sig.EndGlare + 1).String(); !strings.HasPrefix(s, "end(") {
		t.Errorf("an EndKind after EndGlare (%q): add it to TestOutboundEndReason", s)
	}
}

// Accepted, Done, Hangup and the media are the call's.
func TestOutboundPassesThrough(t *testing.T) {
	c := newOutCall()
	l := sigleg.NewOutbound(c, zerolog.Nop())
	if isClosed(l.Accepted()) || isClosed(l.Done()) || isClosed(l.Ready()) {
		t.Fatal("closed before the call's")
	}
	close(c.accepted)
	close(c.ready)
	if !isClosed(l.Accepted()) || !isClosed(l.Ready()) {
		t.Fatal("Accepted or Ready not the call's")
	}
	if l.Refused() {
		t.Fatal("Refused before the end")
	}
	src := media.NewMixer()
	l.Play(src)
	if l.AudioOut() != c.out {
		t.Error("AudioOut is not the call's")
	}
	l.Hangup("everyone left the Matrix call")
	c.mu.Lock()
	playing, hangups := c.playing, c.hangups
	c.stats = sig.Stats{TxPackets: 3, TxSilent: 1, DataIn: 7}
	c.mu.Unlock()
	if playing != src {
		t.Error("Play did not reach the call")
	}
	if len(hangups) != 1 || hangups[0] != "everyone left the Matrix call" {
		t.Errorf("hangups = %q", hangups)
	}
	_, tx := l.Stats()
	if tx.Out != 3*media.Samples(sig.AudioFrame) || tx.Underruns != 1 || l.LastStats().DataIn != 7 {
		t.Errorf("tx %+v, last %+v", tx, l.LastStats())
	}
	c.finish(sig.End{Kind: sig.EndRemote, Via: "rtp data"})
	if !isClosed(l.Done()) {
		t.Fatal("Done is not the call's Ended")
	}
}
