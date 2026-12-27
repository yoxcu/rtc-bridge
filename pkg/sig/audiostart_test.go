package sig

import (
	"strings"
	"testing"
	"time"

	"github.com/pion/turn/v5"
)

// A relay-only callee with the production timers and a caller that sends from our accept
// on, as a phone calls: the first packet is decoded at once, whenever the accept comes, so
// no timer of ours holds the start back; and the log has the first packet and sound.
func TestRelayAudioStart(t *testing.T) {
	for _, wait := range []time.Duration{0, 700 * time.Millisecond, 4600 * time.Millisecond} {
		t.Run(wait.String(), func(t *testing.T) {
			t.Parallel()
			log := &logBuffer{}
			tm := defaultTimers
			l := newLoop(t, loopOpts{relayOnly: true, relays: localTURN(t, turn.DefaultPermissionHandler, nil),
				timers: &tm, rtcp: RTCPReceiverReports, video: &videoHooks{}, log: log})
			c := l.incoming()
			if err := c.Proceed(); err != nil {
				t.Fatal(err)
			}
			within(t, c.Connected(), 5*time.Second, "connected")
			time.Sleep(wait)
			if err := c.Accept(); err != nil {
				t.Fatal(err)
			}
			within(t, c.Ready(), 500*time.Millisecond, "the first packet")
			time.Sleep(1500 * time.Millisecond)
			s := c.Stats()
			if s.Frames[60] < 20 || len(s.Frames) != 1 || s.ArrivalGap < 40*time.Millisecond || s.ArrivalGap > 300*time.Millisecond ||
				s.DelayMax-s.DelayMin > 300*time.Millisecond || s.Stream.Lost != 0 || s.SRTPFail != 0 {
				t.Errorf("%+v", s)
			}
			if in := s.In[Stream{callerAudioSSRC, opusPT}]; in != s.Frames[60]+s.EarlyAudio {
				t.Errorf("%d audio packets in, %d counted, %d early", in, s.Frames[60], s.EarlyAudio)
			}
			for _, msg := range []string{"signal media flowing (first inbound packet decoded)", "signal first sound decoded"} {
				if lines := log.lines(msg); len(lines) != 1 || !strings.Contains(lines[0], `"after_accept_ms":`) {
					t.Errorf("%s: %q", msg, lines)
				}
			}
			endByCaller(t, l, c)
		})
	}
}
