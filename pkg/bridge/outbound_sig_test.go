package bridge_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/sig"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg"
	"github.com/yoxcu/rtc-bridge/pkg/sigleg/sigtest"
)

// An outgoing Signal call (pkg/sigleg.Outbound over a real sig.Endpoint) through
// RunOutbound, with the unit fakes for Matrix (export_test.go) and sigtest.Net as
// Signal (sg4-plan S34). The Net runs real pion over the host's interfaces (SD70,
// SR52), so the waits on Signal are wide.

// sigWait bounds a wait on the Signal side (real ICE over a host interface).
const sigWait = 15 * time.Second

// outSig is one outbound run against a Net.
type outSig struct {
	net   *sigtest.Net
	run   *bridge.UnitRun
	dials chan error // each Dial's result
}

// startOutSig dials the Net's callee for alice's first join; o is sigOptions with
// tweaks.
func startOutSig(t *testing.T, devices map[sig.DeviceID]sigtest.Script, refuse error, tweak func(*bridge.CallOptions)) *outSig {
	t.Helper()
	n, err := sigtest.NewNet(sigtest.NetOptions{Devices: devices, RefuseOffer: refuse,
		Log: zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.InfoLevel)})
	if err != nil {
		t.Fatal(err)
	}
	// Registered before n.Close, so it runs after it: every script is done.
	t.Cleanup(func() {
		for _, d := range n.Devices() {
			if errs := d.Errors(); len(errs) != 0 {
				t.Errorf("device %d's script failed: %q", d.ID, errs)
			}
		}
	})
	t.Cleanup(n.Close)
	s := &outSig{net: n, dials: make(chan error, 1)}
	o := sigOptions()
	if tweak != nil {
		tweak(&o)
	}
	dial := func(ctx context.Context, video bool) (bridge.OutboundLeg, error) {
		c, err := n.Dial(ctx, video)
		s.dials <- err
		if err != nil {
			return nil, err
		}
		return sigleg.NewOutbound(c, o.Log), nil
	}
	s.run = bridge.StartOutbound(dial, o)
	s.run.Rang(t)
	s.run.Join()
	return s
}

// dialled waits for the Dialer's result.
func (s *outSig) dialled(t *testing.T) error {
	t.Helper()
	select {
	case err := <-s.dials:
		return err
	case <-time.After(sigWait):
		t.Fatal("never dialled")
		return nil
	}
}

// waitAccepted waits until device d's call accepted (its accept reached us).
func (s *outSig) waitAccepted(t *testing.T, d sig.DeviceID) *sig.Call {
	t.Helper()
	deadline := time.Now().Add(sigWait)
	for {
		if c := s.net.Device(d).Call(); c != nil {
			select {
			case <-c.Accepted():
				return c
			case <-time.After(sigWait):
				t.Fatalf("device %d never accepted", d)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("device %d got no call", d)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitProceeded waits until device d's call proceeded.
func (s *outSig) waitProceeded(t *testing.T, d sig.DeviceID) {
	t.Helper()
	for deadline := time.Now().Add(sigWait); ; time.Sleep(5 * time.Millisecond) {
		if c := s.net.Device(d).Call(); c != nil && !c.Info().Proceeded.IsZero() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("device %d never proceeded", d)
		}
	}
}

// checkDeviceEnds checks each device's End kind (and its device, for the *Elsewhere
// kinds).
func (s *outSig) checkDeviceEnds(t *testing.T, want map[sig.DeviceID]sig.End) {
	t.Helper()
	for id, w := range want {
		e, err := s.net.Device(id).WaitEnd(sigWait)
		if err != nil {
			t.Errorf("device %d: %v", id, err)
			continue
		}
		if e.Kind != w.Kind || e.Device != w.Device {
			t.Errorf("device %d ended %v, want %v (%d)", id, e, w.Kind, w.Device)
		}
	}
}

func checkOutNotices(t *testing.T, r *bridge.UnitRun, end string) {
	t.Helper()
	want := []string{"Calling " + sigPeer + " on Signal: join the call", end}
	if got := r.Notices(); !slices.Equal(got, want) {
		t.Errorf("notices = %q, want %q", got, want)
	}
}

// Device 1 accepts while 3 rings: Answered; 3 ends accepted elsewhere; 1's hangup
// ends the call.
func TestSignalOutboundAnswered(t *testing.T) {
	s := startOutSig(t, map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.Accept}, 3: {Do: sigtest.Ring}}, nil, nil)
	if err := s.dialled(t); err != nil {
		t.Fatal(err)
	}
	in1 := s.waitAccepted(t, 1)
	s.checkDeviceEnds(t, map[sig.DeviceID]sig.End{3: {Kind: sig.EndAcceptedElsewhere, Device: 1}})
	in1.Hangup("bye")
	o := s.run.Wait(t)

	if o.Result != bridge.Answered || !strings.HasPrefix(o.Reason, "signal: remote hangup via ") {
		t.Errorf("outcome = %q (%q), want Answered by the remote hangup", o.Result, o.Reason)
	}
	if got := s.run.Notices(); len(got) != 2 || !strings.HasPrefix(got[1], "Signal call to "+sigPeer+" ended after 0:0") {
		t.Errorf("notices = %q", got)
	}
	s.checkDeviceEnds(t, map[sig.DeviceID]sig.End{1: {Kind: sig.EndLocal}})
}

// A decline on device 1 (its NORMAL before the accept) is Declined; 3 ends declined
// elsewhere.
func TestSignalOutboundDeclined(t *testing.T) {
	s := startOutSig(t, map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.Decline}, 3: {Do: sigtest.Ring}}, nil, nil)
	if err := s.dialled(t); err != nil {
		t.Fatal(err)
	}
	s.checkDeviceEnds(t, map[sig.DeviceID]sig.End{1: {Kind: sig.EndLocal}, 3: {Kind: sig.EndDeclinedElsewhere, Device: 1}})
	o := s.run.Wait(t)

	checkOutcome(t, o, bridge.Declined, "signal: "+bridge.CalleeRejected)
	checkOutNotices(t, s.run, sigPeer+" declined the Signal call")
}

// Busy from device 1 is Declined too (sg2-plan question 5); 3 ends busy elsewhere.
func TestSignalOutboundBusy(t *testing.T) {
	s := startOutSig(t, map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.Busy}, 3: {Do: sigtest.Ring}}, nil, nil)
	if err := s.dialled(t); err != nil {
		t.Fatal(err)
	}
	s.checkDeviceEnds(t, map[sig.DeviceID]sig.End{1: {Kind: sig.EndDropped}, 3: {Kind: sig.EndBusyElsewhere, Device: 1}})
	o := s.run.Wait(t)

	checkOutcome(t, o, bridge.Declined, "signal: "+bridge.CalleeRejected)
	checkOutNotices(t, s.run, sigPeer+" declined the Signal call")
}

// NEED_PERMISSION from device 1 is Refused: Failed.
func TestSignalOutboundNeedPermission(t *testing.T) {
	s := startOutSig(t, map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.NeedPermission}, 3: {Do: sigtest.Ignore}}, nil, nil)
	if err := s.dialled(t); err != nil {
		t.Fatal(err)
	}
	s.checkDeviceEnds(t, map[sig.DeviceID]sig.End{1: {Kind: sig.EndDropped}, 3: {Kind: sig.EndRemote}})
	o := s.run.Wait(t)

	const reason = "signal: needs permission (1) via signalling, hangup sent"
	checkOutcome(t, o, bridge.Failed, reason)
	checkOutNotices(t, s.run, "Call to "+sigPeer+" failed: "+reason)
}

// The server refuses the offer: Dial's error fails the call, and no device saw an
// offer.
func TestSignalOutboundOfferRefused(t *testing.T) {
	s := startOutSig(t, map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.Accept}, 3: {Do: sigtest.Ring}},
		errors.New("428 challenge"), nil)
	if err := s.dialled(t); err == nil {
		t.Fatal("dialled without an error")
	}
	o := s.run.Wait(t)

	const reason = "dialling Signal: sig: offer not sent: 428 challenge"
	checkOutcome(t, o, bridge.Failed, reason)
	checkOutNotices(t, s.run, "Call to "+sigPeer+" failed: "+reason)
	for _, d := range s.net.Devices() {
		if n := d.Offers(); n != 0 || d.Call() != nil {
			t.Errorf("device %d saw %d offers", d.ID, n)
		}
	}
}

// Nobody answers within the core's 1 s DialTimeout: Missed, and every device stops
// ringing (our NORMAL), whether it proceeded (1) or not (3).
func TestSignalOutboundRingOut(t *testing.T) {
	s := startOutSig(t, map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.Ring}, 3: {Do: sigtest.Ignore}}, nil,
		func(o *bridge.CallOptions) { o.Network.DialTimeout = time.Second })
	if err := s.dialled(t); err != nil {
		t.Fatal(err)
	}
	s.waitProceeded(t, 1)
	o := s.run.Wait(t)

	checkOutcome(t, o, bridge.Missed, "no answer on Signal within 1s")
	checkOutNotices(t, s.run, sigPeer+" did not answer on Signal")
	s.checkDeviceEnds(t, map[sig.DeviceID]sig.End{1: {Kind: sig.EndRemote}, 3: {Kind: sig.EndRemote}})
}

// alice leaves while Signal rings (1 proceeded, 3 not): CallerGone, and every
// device stops ringing.
func TestSignalOutboundLeftWhileRinging(t *testing.T) {
	s := startOutSig(t, map[sig.DeviceID]sigtest.Script{1: {Do: sigtest.Ring}, 3: {Do: sigtest.Ignore}}, nil, nil)
	if err := s.dialled(t); err != nil {
		t.Fatal(err)
	}
	s.waitProceeded(t, 1)
	for deadline := time.Now().Add(sigWait); s.net.Device(3).Call() == nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("device 3 never rang")
		}
	}
	s.run.Leave()
	o := s.run.Wait(t)

	checkOutcome(t, o, bridge.CallerGone, "everyone left the Matrix call")
	checkOutNotices(t, s.run, "Call to "+sigPeer+" cancelled")
	s.checkDeviceEnds(t, map[sig.DeviceID]sig.End{1: {Kind: sig.EndRemote}, 3: {Kind: sig.EndRemote}})
}
