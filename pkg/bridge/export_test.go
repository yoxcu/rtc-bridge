package bridge

import "testing"

// This file shows the unit fakes (fakeRoom, fakeCall, run) to the tests in package
// bridge_test, whose far legs cannot live here: pkg/sigleg imports pkg/bridge
// (inbound_sig_test.go, sg3-plan SD54). Go shows test exports only to this package's
// own test binary.

// UnitRun is a RunInbound or RunOutbound of a far leg over the unit fakes, with alice
// as the human.
type UnitRun struct{ r *run }

// UnitOptions are the unit tests' options: long enough never to fire unless a test
// shortens them.
func UnitOptions() CallOptions { return options() }

// StartInbound runs RunInbound(leg) in the background over a fakeRoom and a fakeCall.
func StartInbound(leg InboundLeg, o CallOptions) *UnitRun {
	r := newRun()
	ctx := r.prepare(&o)
	go func() { r.out <- RunInbound(ctx, leg, r.room, r.events, o) }()
	return &UnitRun{r}
}

// StartOutbound runs RunOutbound(dial) in the background over a fakeRoom and a fakeCall.
func StartOutbound(dial Dialer, o CallOptions) *UnitRun {
	r := newRun()
	ctx := r.prepare(&o)
	go func() { r.out <- RunOutbound(ctx, dial, r.room, r.events, o) }()
	return &UnitRun{r}
}

// Rang waits for the ring.
func (u *UnitRun) Rang(t *testing.T) { t.Helper(); u.r.rang(t) }

// Join is alice joining the Matrix call.
func (u *UnitRun) Join() { u.r.events <- joined(alice, key1) }

// Leave is alice leaving the Matrix call.
func (u *UnitRun) Leave() { u.r.events <- left(alice, key1) }

// Decline is alice declining our ring.
func (u *UnitRun) Decline() { u.r.events <- decline(alice, notif) }

// Cancel cancels the run's context (Ctrl+C).
func (u *UnitRun) Cancel() { u.r.cancel() }

// Wait returns the outcome (failing after 5 s).
func (u *UnitRun) Wait(t *testing.T) Outcome { t.Helper(); return u.r.wait(t) }

// Notices are the notices posted to the room.
func (u *UnitRun) Notices() []string { return u.r.room.posted() }

// MatrixHangups are the reasons the Matrix leg was hung up with.
func (u *UnitRun) MatrixHangups() []string { return u.r.call.hungUp() }
