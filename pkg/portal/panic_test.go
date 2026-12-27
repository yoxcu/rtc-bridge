package portal

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
)

// panicking is a Switched session whose methods panic while they are named in what.
type panicking struct {
	*fakeSession
	what atomic.Value // string
	told atomic.Int32
}

func (s *panicking) boom(what string) {
	if s.what.Load() == what {
		panic("boom")
	}
}
func (s *panicking) Label(context.Context, string) string { s.boom("label"); return label }
func (s *panicking) SetCallsOn(*Login, bool)              { s.told.Add(1); s.boom("switch") }
func (s *panicking) Dial(ctx context.Context, peer string, video bool, offering func(string), log zerolog.Logger) (
	bridge.OutboundLeg, error) {
	s.boom("dial")
	return s.fakeSession.Dial(ctx, peer, video, offering, log)
}

func (s *panicking) GroupCallTargets(ctx context.Context, group string) ([]string, error) {
	s.boom("roster")
	return s.fakeSession.GroupCallTargets(ctx, group)
}

func newPanicEnv(t *testing.T) (*env, *panicking) {
	e := newEnvOn(t, sigNet, Config{})
	s := &panicking{fakeSession: e.sess}
	s.what.Store("")
	e.l = e.h.Attach("gen1", loginA, owner, s)
	e.waitSwept(e.l)
	return e, s
}

// works checks that the login still takes a call.
func (e *env) works(t *testing.T, callID string) {
	t.Helper()
	leg := e.incoming(e.l, callID, peerA, false)
	if !e.h.Bridged(loginA, callID) {
		t.Fatal("the next call is not bridged")
	}
	e.ghostJoined(t)
	leg.end("hung up by the peer")
	e.waitCallOver(roomA)
}

// A panic in the network's code ends that call; the login and the room take the next one
// (SD82).
func TestPanicFreesTheLogin(t *testing.T) {
	t.Run("NewLeg", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e, _ := newPanicEnv(t)
			func() {
				defer func() {
					if recover() == nil {
						t.Error("Offer's caller does not learn of the panic")
					}
				}()
				e.h.Offer(t.Context(), e.l, Offer{CallID: "CALL1", Peer: peerA, At: time.Now(),
					NewLeg: func(zerolog.Logger) bridge.InboundLeg { panic("boom") }})
			}()
			if e.h.Bridged(loginA, "CALL1") {
				t.Error("counts as bridged: the bridge posts no notice either")
			}
			e.works(t, "CALL2")
			start := time.Now()
			e.h.Detach("gen1")
			if d := time.Since(start); d != 0 {
				t.Errorf("Detach waited %v", d)
			}
		})
	})
	t.Run("incoming", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e, s := newPanicEnv(t)
			s.what.Store("label")
			e.incoming(e.l, "CALL1", peerA, false)
			e.waitCallOver(roomA)
			s.what.Store("")
			e.works(t, "CALL2")
		})
	})
	t.Run("outgoing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e, s := newPanicEnv(t)
			for _, what := range []string{"label", "dial"} {
				s.what.Store(what)
				e.ownerJoins(roomA)
				e.waitCallOver(roomA)
				e.ownerLeaves(roomA)
			}
			e.ghostJoined(t) // the dial's; the label's never joined
			s.what.Store("")
			if n := e.hs.notices(roomA, ghostA); !slices.ContainsFunc(n, func(s string) bool { return strings.Contains(s, "failed: ") }) {
				t.Errorf("notices %q", n)
			}
			e.works(t, "CALL2")
		})
	})
}

// A session that panics at a new setting is told again; a sweep that panics opens the gate.
func TestPanicInBackground(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnvOn(t, sigNet, Config{})
		e.kv.onRead = func(key string) {
			if key == sigNet.markersKey(loginA) {
				panic("boom")
			}
		}
		s := &panicking{fakeSession: e.sess}
		s.what.Store("switch")
		e.l = e.h.Attach("gen1", loginA, owner, s)
		e.waitSwept(e.l)
		e.kv.change(func() { e.kv.onRead = nil })
		synctest.Wait()
		if n := s.told.Load(); n != 1 {
			t.Fatalf("told %d times", n)
		}
		s.what.Store("")
		time.Sleep(settingRetry + time.Second)
		if n := s.told.Load(); n != 2 {
			t.Errorf("told %d times after the retry, want 2", n)
		}
		e.works(t, "CALL1")
	})
}

// A panic while a group's call waits for its press ends the wait: the next press calls.
func TestPanicWhileWaiting(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	s := &panicking{fakeSession: e.sess}
	s.what.Store("roster")
	e.l = e.h.Attach("gen2", loginA, owner, s)
	e.waitSwept(e.l)
	e.ownerJoins(roomG)
	waitFor(t, "the wait to end", func() bool { return e.idle(roomG) })
	e.ownerLeaves(roomG)
	s.what.Store("")
	e.ownerPresses(roomG, "")
	e.ghostJoined(t)
	e.dialled(t).end("hung up by the peer")
	e.waitCallOver(roomG)
}

// The owner's setting is read once for a membership, so that one decision holds (SD73): the
// second read here would fail, or find another setting.
func TestSettingReadOnce(t *testing.T) {
	for _, room := range []id.RoomID{roomA, roomG} {
		t.Run(string(room), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				net := sigNet
				net.Groups = true
				e := newEnvOn(t, net, groupCalls(false))
				e.hs.groupPortal(roomG, false)
				e.res.rooms[roomG] = Room{ID: roomG, Owner: owner, Peer: groupG, Group: true}
				e.attach()
				e.kv.set(net.settingKey(owner), "video")
				reads := 0
				e.kv.change(func() {
					e.kv.onRead = func(key string) {
						if key == net.settingKey(owner) {
							reads++
							e.kv.set(key, "off")
						}
					}
				})
				e.ownerJoins(room)
				synctest.Wait()
				for _, n := range e.hs.notices(room, bot) {
					if strings.Contains(n, "calls are off") {
						t.Errorf("notice %q to a user whose calls were on", n)
					}
				}
				if reads != 1 {
					t.Errorf("read %d times", reads)
				}
			})
		})
	}
}
