package sigtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// The accounts of a Net: ours (the bridge's, device OurDevice) and the callee's.
const (
	OurACI    = "0a0a0a0a-0000-4000-8000-00000000000a"
	CalleeACI = "0b0b0b0b-0000-4000-8000-00000000000b"
	OurDevice = sig.DeviceID(2) // sig-test is the test account's linked device 2
)

var (
	ourIdentity    = sig.IdentityKey{0: 0x0a, 31: 0x0a}
	calleeIdentity = sig.IdentityKey{0: 0x0b, 31: 0x0b}
)

// Action is what a callee device does with an incoming call.
type Action uint8

const (
	// Ignore never proceeds: the call rings until the caller ends it (signal-cli,
	// mautrix-signal).
	Ignore Action = iota
	// Ring proceeds after Script.Proceed and rings with media ready, never accepting.
	Ring
	// Accept proceeds after Script.Proceed and accepts Script.After later.
	Accept
	// Decline proceeds after Script.Proceed and hangs up (NORMAL) Script.After later.
	Decline
	// Busy drops the call silently and sends a raw Busy Script.After the offer (Desktop
	// in another call).
	Busy
	// NeedPermission drops the call silently and sends a raw Hangup{NEED_PERMISSION}
	// Script.After the offer (a message-request caller).
	NeedPermission
)

// Script is one callee device's behaviour.
type Script struct {
	Do      Action
	Proceed time.Duration // Ring, Accept, Decline: from the offer to its Proceed
	After   time.Duration // Accept, Decline: from the Proceed; Busy, NeedPermission: from the offer
	ToneHz  float64       // what it plays once it accepted (default 440 Hz)
}

// NetOptions are a Net's: the callee's devices and the server's behaviour.
type NetOptions struct {
	Devices map[sig.DeviceID]Script
	// RefuseOffer, if set, is the server's answer to our offer: Send fails with it and no
	// callee device gets the offer (later messages of the call are delivered).
	RefuseOffer error
	// Video is every endpoint's sig.Config.Video. The devices' scripts send no video: a
	// test uses the calls' own methods (Device.Call).
	Video bool
	Log   zerolog.Logger
}

// Net is a fake Signal network of real sig.Endpoints over real pion ICE (sg4-plan
// SD70): our Endpoint (OurDevice of OurACI) and one Endpoint per scripted device of
// CalleeACI. It delivers every Send to every device of the addressed account, as
// Signal's server does, with the sender's Envelope and the Destination unchanged; each
// receiving Endpoint filters by Destination. ICE uses pion's defaults (host
// candidates on the host's non-loopback interfaces), so a Net needs one, and its
// timing is real.
type Net struct {
	ours    *sig.Endpoint
	devices map[sig.DeviceID]*Device
	refuse  error
	quit    chan struct{}
	wg      sync.WaitGroup
	closed  sync.Once
}

// Device is one callee device of a Net.
type Device struct {
	ID     sig.DeviceID
	script Script
	ep     *sig.Endpoint
	net    *Net
	came   chan struct{} // closed at its first incoming call

	mu     sync.Mutex
	offers int // offers delivered to it, before its Endpoint's filters
	call   *sig.Call
	rec    []float32
	errs   []string
}

// NewNet starts the endpoints; Close stops them.
func NewNet(o NetOptions) (*Net, error) {
	n := &Net{devices: map[sig.DeviceID]*Device{}, refuse: o.RefuseOffer, quit: make(chan struct{})}
	ours := sig.Peer{ACI: OurACI, Identity: ourIdentity}
	var err error
	n.ours, err = sig.NewEndpoint(sig.Config{
		Device: OurDevice, Identity: ourIdentity, Video: o.Video, Log: o.Log.With().Str("side", "caller").Logger(),
		Send: func(_ context.Context, to sig.Peer, m sig.Message) error {
			if to.ACI != CalleeACI {
				return fmt.Errorf("sigtest: no account %q", to.ACI)
			}
			if m.Kind == sig.KindOffer && n.refuse != nil {
				return n.refuse
			}
			for _, d := range n.devices {
				d.receive(sig.Envelope{From: ours, FromDevice: OurDevice}, m)
			}
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	callee := sig.Peer{ACI: CalleeACI, Identity: calleeIdentity}
	ids := make([]sig.DeviceID, 0, len(o.Devices))
	for id := range o.Devices {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		d := &Device{ID: id, script: o.Devices[id], net: n, came: make(chan struct{})}
		if d.script.ToneHz == 0 {
			d.script.ToneHz = 440
		}
		env := sig.Envelope{From: callee, FromDevice: id}
		d.ep, err = sig.NewEndpoint(sig.Config{
			Device: id, Identity: calleeIdentity, Video: o.Video, Log: o.Log.With().Uint32("callee", uint32(id)).Logger(),
			Send: func(_ context.Context, to sig.Peer, m sig.Message) error { return n.toUs(to, env, m) },
		})
		if err != nil {
			n.Close()
			return nil, err
		}
		d.ep.OnIncoming(d.incoming)
		n.devices[id] = d
	}
	return n, nil
}

// toUs delivers a callee device's message to our account's one device.
func (n *Net) toUs(to sig.Peer, env sig.Envelope, m sig.Message) error {
	if to.ACI != OurACI {
		return fmt.Errorf("sigtest: no account %q", to.ACI)
	}
	n.ours.Receive(env, m)
	return nil
}

// Ours is our Endpoint, the caller.
func (n *Net) Ours() *sig.Endpoint { return n.ours }

// Callee is the callee account to Dial (its ACI only: pkg/sig takes each device's
// identity from its answer).
func (n *Net) Callee() sig.Peer { return sig.Peer{ACI: CalleeACI} }

// Dial dials the callee from our Endpoint.
func (n *Net) Dial(ctx context.Context, video bool) (*sig.Call, error) {
	return n.ours.Dial(ctx, n.Callee(), video, nil)
}

// Device is the callee device id, nil if it has no script.
func (n *Net) Device(id sig.DeviceID) *Device { return n.devices[id] }

// Devices are the callee devices, by id.
func (n *Net) Devices() []*Device {
	ds := make([]*Device, 0, len(n.devices))
	for _, d := range n.devices {
		ds = append(ds, d)
	}
	slices.SortFunc(ds, func(a, b *Device) int { return int(a.ID) - int(b.ID) })
	return ds
}

// Close stops the scripts and every Endpoint (ours first, which ends our calls with
// what pkg/sig sends then) and waits for them.
func (n *Net) Close() {
	n.closed.Do(func() {
		close(n.quit)
		if n.ours != nil {
			n.ours.Close()
		}
		for _, d := range n.devices {
			d.ep.Close()
		}
		n.wg.Wait()
	})
}

// receive is the server delivering m to this device.
func (d *Device) receive(env sig.Envelope, m sig.Message) {
	if m.Kind == sig.KindOffer {
		d.mu.Lock()
		d.offers++
		d.mu.Unlock()
	}
	d.ep.Receive(env, m)
}

// incoming is the device's OnIncoming (on its Endpoint's goroutine): the first call
// runs the script, a later one is left to ring.
func (d *Device) incoming(c *sig.Call) {
	d.mu.Lock()
	first := d.call == nil
	if first {
		d.call = c
	}
	d.mu.Unlock()
	if !first {
		return
	}
	close(d.came)
	d.net.wg.Go(func() { d.run(c) })
}

// run plays the script on c.
func (d *Device) run(c *sig.Call) {
	s := d.script
	switch s.Do {
	case Ignore:
		return
	case Busy, NeedPermission:
		if !d.sleep(c, s.After) {
			return
		}
		c.Drop("scripted " + map[Action]string{Busy: "busy", NeedPermission: "need permission"}[s.Do])
		m := sig.Message{Kind: sig.KindBusy, CallID: c.ID()}
		if s.Do == NeedPermission {
			m = sig.Message{Kind: sig.KindHangup, CallID: c.ID(), Hangup: sig.HangupNeedPermission, HangupDevice: d.ID}
		}
		d.note(d.net.toUs(c.Peer(), sig.Envelope{From: sig.Peer{ACI: CalleeACI, Identity: calleeIdentity},
			FromDevice: d.ID}, m))
		return
	}
	if !d.sleep(c, s.Proceed) {
		return
	}
	if err := c.Proceed(); err != nil {
		d.note(fmt.Errorf("proceed: %w", err))
		return
	}
	if s.Do == Ring || !d.sleep(c, s.After) {
		return
	}
	if s.Do == Decline {
		c.Hangup("scripted decline")
		return
	}
	c.Play(media.NewClip(sine(s.ToneHz), true))
	if err := c.Accept(); err != nil {
		d.note(fmt.Errorf("accept: %w", err))
		return
	}
	select {
	case <-c.Accepted():
	case <-c.Ended():
		return
	case <-d.net.quit:
		return
	}
	d.record(c)
}

// sleep waits for dt; false if the call ended or the Net closed first.
func (d *Device) sleep(c *sig.Call, dt time.Duration) bool {
	t := time.NewTimer(dt)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-c.Ended():
		return false
	case <-d.net.quit:
		return false
	}
}

// record keeps what the device hears, a 20 ms frame at a time, until the call ends.
func (d *Device) record(c *sig.Call) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-c.Ended():
		case <-d.net.quit:
		}
		cancel()
	}()
	media.Pump(ctx, media.RealClock{}, media.FrameSamples, c.AudioOut(), recorder{d})
}

type recorder struct{ d *Device }

func (r recorder) WritePCM(src []float32) {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	r.d.rec = append(r.d.rec, src...)
}

// note keeps a script's failure. That the call ended is none: another device's answer may
// end it while this script's step is due, and WaitEnd tells how it ended.
func (d *Device) note(err error) {
	if err == nil || errors.Is(err, sig.ErrEnded) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.errs = append(d.errs, err.Error())
}

// Endpoint is the device's Endpoint (to dial us from it, say).
func (d *Device) Endpoint() *sig.Endpoint { return d.ep }

// Offers counts the offers the server delivered to the device.
func (d *Device) Offers() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.offers
}

// Call is the device's first incoming call, nil before it came.
func (d *Device) Call() *sig.Call {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.call
}

// ErrNoCall is WaitEnd's error when no call came within the wait.
var ErrNoCall = errors.New("sigtest: no incoming call")

// WaitEnd waits up to timeout for the device's first call to come and end, and
// returns its End.
func (d *Device) WaitEnd(timeout time.Duration) (sig.End, error) {
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-d.came:
	case <-t.C:
		return sig.End{}, fmt.Errorf("device %d: %w", d.ID, ErrNoCall)
	}
	c := d.Call()
	select {
	case <-c.Ended():
		return c.End(), nil
	case <-t.C:
		return sig.End{}, fmt.Errorf("device %d: the call has not ended", d.ID)
	}
}

// Recorded is what the device heard from its accept on.
func (d *Device) Recorded() []float32 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.rec)
}

// Errors are the script's failures ("proceed: …", a failed raw send), in order.
func (d *Device) Errors() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.errs)
}
