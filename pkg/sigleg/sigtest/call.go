// Package sigtest is for tests of pkg/sigleg and of the core with a Signal leg: Call is
// a scripted incoming Signal call (sg3-plan SD54), Net a fake Signal network of real
// sig.Endpoints with scripted callee devices for outgoing calls (sg4-plan SD70).
//
// Call has sigleg.Call's methods and follows pkg/sig's rules for what goes to the caller
// (§2.2): nothing before Proceed; the accept only once ICE is connected (held until
// then); NORMAL for a Hangup at any time, and after the accept also for a Drop or an
// ICE failure; nothing for the caller's ends, the *Elsewhere ends, the ring timeout or
// a replace.
package sigtest

import (
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// Options script a Call.
type Options struct {
	// ICEDelay is when ICE connects after Proceed: 0 inside Proceed, a negative value
	// only on ConnectICE.
	ICEDelay time.Duration
	// ProceedErr makes Proceed fail with it; the call then ends dropped, silently, as
	// pkg/sig's does for a connection it cannot build.
	ProceedErr error
	// ToneHz is the caller's audio once our accept went out (default 440 Hz).
	ToneHz float64
	// EndedLag is how long Ended closes after the end is decided (0: at once, inside
	// the call that ended it). pkg/sig's Hangup and Drop return with End set, and Ended
	// closes right after, in the same loop pass.
	EndedLag time.Duration
	// DoneDelay is how long Done closes after Ended (pkg/sig's last signalling send).
	DoneDelay time.Duration
}

// Call is a scripted incoming Signal call. Once our accept went out it plays a sine
// at ToneHz in real time, 60 ms per packet, and pulls what Play gives it at the same
// pace, recording it; before that it neither plays nor pulls (pkg/sig sends audio only
// after the accept and drops the caller's early audio).
type Call struct {
	opts Options
	rx   *media.Ring
	play media.Switch

	connected, accepted, ready, ended, done chan struct{}

	mu        sync.Mutex
	proceeded bool
	iceUp     bool
	queued    bool
	flowing   bool // the caller's first audio was written (Ready)
	end       sig.End
	info      sig.Info
	calls     []string // "proceed", "accept", "hangup <reason>", "drop <reason>"
	sent      []string // to the caller: "answer", "accept", "hangup"
	rec       []float32
	txPackets int
	txSilent  int

	// The video (video.go).
	hooks       sync.Mutex // held across a handler call, as pkg/sig does
	handler     sig.VideoHandler
	camera      bool // the caller's
	cameras     []bool
	frames      []media.VideoFrame
	keyRequests int
	video       sig.VideoStats
}

// New is an offered call; nothing is sent before Proceed.
func New(o Options) *Call {
	if o.ToneHz == 0 {
		o.ToneHz = 440
	}
	return &Call{opts: o, rx: media.NewRing(media.Samples(media.RingPrefill), media.Samples(media.RingMax)),
		connected: make(chan struct{}), accepted: make(chan struct{}), ready: make(chan struct{}),
		ended: make(chan struct{}), done: make(chan struct{}), info: sig.Info{Offered: time.Now()}}
}

// Proceed sends our Answer and starts ICE.
func (c *Call) Proceed() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "proceed")
	switch {
	case c.end.Kind != 0:
		return sig.ErrEnded
	case c.proceeded:
		return sig.ErrProceeded
	case c.opts.ProceedErr != nil:
		c.finish(sig.End{Kind: sig.EndDropped, Reason: fmt.Sprintf("connection: %v", c.opts.ProceedErr)})
		return c.opts.ProceedErr
	}
	c.proceeded = true
	c.info.Proceeded = time.Now()
	c.sent = append(c.sent, "answer")
	switch d := c.opts.ICEDelay; {
	case d == 0:
		c.connect()
	case d > 0:
		time.AfterFunc(d, c.ConnectICE)
	}
	return nil
}

// Accept is our accept: sent at once when ICE is connected, else held until it is.
func (c *Call) Accept() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "accept")
	switch {
	case c.end.Kind != 0:
		return sig.ErrEnded
	case !c.proceeded:
		return sig.ErrNotProceeded
	case c.iceUp:
		c.doAccept()
	default:
		c.queued = true
	}
	return nil
}

// Hangup is our end: NORMAL to the caller in every state. It returns once the end is
// decided; on an ended call it does nothing.
func (c *Call) Hangup(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "hangup "+reason)
	c.finish(sig.End{Kind: sig.EndLocal, Reason: reason})
}

// Drop is any other end of ours: silent before the accept, NORMAL after it.
func (c *Call) Drop(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "drop "+reason)
	c.finish(sig.End{Kind: sig.EndDropped, Reason: reason})
}

// ConnectICE connects ICE now (a proceeded call only); a held accept goes out.
func (c *Call) ConnectICE() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.connect()
}

// FailICE fails ICE: the call ends, NORMAL to the caller only after our accept.
func (c *Call) FailICE() { c.Finish(sig.End{Kind: sig.EndICEFailed}) }

// Finish ends the call as e, as the caller or pkg/sig itself would: a hangup received
// (EndRemote, EndAcceptedElsewhere, EndDeclinedElsewhere, EndBusyElsewhere, with Via
// and Device), EndTimeout, EndICEFailed or EndReplaced. e.SentHangup is ignored: it
// follows pkg/sig's rules. EndTimeout after our accept does nothing (pkg/sig stops its
// ring timer at the accept).
func (c *Call) Finish(e sig.End) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e.Kind == sig.EndTimeout && !c.info.Accepted.IsZero() {
		return
	}
	c.finish(e)
}

// sendsHangup is pkg/sig's rule (sg3-plan SD47): a Hangup always sends NORMAL; after
// the accept, so do a Drop and an ICE failure.
func sendsHangup(k sig.EndKind, accepted bool) bool {
	return k == sig.EndLocal || accepted && (k == sig.EndDropped || k == sig.EndICEFailed)
}

// finish ends the call once; c.mu is held.
func (c *Call) finish(e sig.End) {
	if c.end.Kind != 0 {
		return
	}
	e.SentHangup = sendsHangup(e.Kind, !c.info.Accepted.IsZero())
	if e.SentHangup {
		c.sent = append(c.sent, "hangup")
	}
	c.end = e
	if d := c.opts.EndedLag; d > 0 {
		time.AfterFunc(d, c.closeEnded)
	} else {
		c.closeEnded()
	}
}

// closeEnded closes Ended, and Done DoneDelay later; once, after finish set the end.
func (c *Call) closeEnded() {
	close(c.ended)
	if d := c.opts.DoneDelay; d > 0 {
		time.AfterFunc(d, func() { close(c.done) })
	} else {
		close(c.done)
	}
}

// connect is ICE connecting; c.mu is held.
func (c *Call) connect() {
	if c.end.Kind != 0 || !c.proceeded || c.iceUp {
		return
	}
	c.iceUp = true
	c.info.Connected = time.Now()
	close(c.connected)
	if c.queued {
		c.doAccept()
	}
}

// doAccept sends the accept and starts the audio; c.mu is held.
func (c *Call) doAccept() {
	if !c.info.Accepted.IsZero() {
		return
	}
	c.info.Accepted = time.Now()
	c.sent = append(c.sent, "accept")
	close(c.accepted)
	go c.media()
}

// media plays the caller's tone into AudioOut and pulls Play, a packet every 60 ms,
// until the end.
func (c *Call) media() {
	frame := media.Samples(sig.AudioFrame)
	tone := sine(c.opts.ToneHz)
	in, out := make([]float32, frame), make([]float32, frame)
	pos := 0
	tick := time.NewTicker(sig.AudioFrame)
	defer tick.Stop()
	for {
		select {
		case <-c.ended:
			return
		case <-tick.C:
		}
		for i := range in {
			in[i] = tone[pos]
			pos = (pos + 1) % len(tone)
		}
		c.rx.WritePCM(in)
		silent := !c.play.ReadPCM(out)
		if silent {
			clear(out)
		}
		c.mu.Lock()
		if !c.flowing {
			c.flowing = true
			close(c.ready)
		}
		c.txPackets++
		if silent {
			c.txSilent++
		}
		c.rec = append(c.rec, out...)
		c.mu.Unlock()
	}
}

// sine is one second of a sine at hz, amplitude 0.3: whole periods for a whole hz, so
// it loops without a click.
func sine(hz float64) []float32 {
	s := make([]float32, media.SampleRate)
	for i := range s {
		s[i] = 0.3 * float32(math.Sin(2*math.Pi*hz*float64(i)/media.SampleRate))
	}
	return s
}

// Accepted closes when our accept went out.
func (c *Call) Accepted() <-chan struct{} { return c.accepted }

// Connected closes when ICE connects.
func (c *Call) Connected() <-chan struct{} { return c.connected }

// Ended closes EndedLag after the end is decided; End is final from the decision on.
func (c *Call) Ended() <-chan struct{} { return c.ended }

// Done closes DoneDelay after Ended.
func (c *Call) Done() <-chan struct{} { return c.done }

// Ready closes with the caller's first audio.
func (c *Call) Ready() <-chan struct{} { return c.ready }

// End is how the call ended; zero before.
func (c *Call) End() sig.End {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.end
}

// Info has the call's times (Offered, Proceeded, Connected, Accepted).
func (c *Call) Info() sig.Info {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.info
}

// Play sets what we send, pulled after the accept; nil = silence.
func (c *Call) Play(src media.Source) { c.play.Set(src) }

// AudioOut is the caller's audio at 16 kHz; one puller.
func (c *Call) AudioOut() media.Source { return c.rx }

// Stats returns the counters since the previous call: the caller's ring, and our
// packets and silent pulls, and the frames of both cameras.
func (c *Call) Stats() sig.Stats {
	c.mu.Lock()
	s := sig.Stats{TxPackets: c.txPackets, TxSilent: c.txSilent, Video: c.video}
	c.txPackets, c.txSilent, c.video = 0, 0, sig.VideoStats{}
	c.mu.Unlock()
	s.Rx = c.rx.Take()
	return s
}

// Calls lists what was called, in order: "proceed", "accept", "hangup <reason>",
// "drop <reason>".
func (c *Call) Calls() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.calls)
}

// Sent lists what went to the caller, in order: "answer" (Proceed), "accept" (once ICE
// was connected), "hangup" (NORMAL).
func (c *Call) Sent() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.sent)
}

// Recorded is what Play gave, from our accept on (silence where it had nothing).
func (c *Call) Recorded() []float32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.rec)
}
