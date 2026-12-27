package sig

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// stepSend is a Send the test steps through: each message shows up on started and its
// send returns what the test puts on release.
type stepSend struct {
	started chan Message
	release chan error
}

func newStepSend() *stepSend {
	return &stepSend{started: make(chan Message, 16), release: make(chan error)}
}

func (st *stepSend) send(ctx context.Context, m Message) error {
	st.started <- m
	select {
	case err := <-st.release:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (st *stepSend) next(t *testing.T) Message {
	t.Helper()
	select {
	case m := <-st.started:
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("no message sent")
		return Message{}
	}
}

func newTestSignaller(t *testing.T) (*signaller, *stepSend) {
	t.Helper()
	st := newStepSend()
	s := newSignaller(st.send, time.Second, zerolog.New(zerolog.NewTestWriter(t)))
	t.Cleanup(func() {
		s.close()
		for {
			select {
			case <-st.started:
				st.release <- nil
			case <-s.done:
				return
			}
		}
	})
	return s, st
}

func iceTo(dest DeviceID) Message { return Message{Kind: KindICE, CallID: 7, Destination: dest} }

// what is a message as "kind dest [candidates]", for comparing sequences.
type what struct {
	kind Kind
	dest DeviceID
	ice  string
}

func whats(ms []Message) []what {
	var w []what
	for _, m := range ms {
		var ice []byte
		for _, c := range m.ICE {
			ice = append(ice, c...)
		}
		w = append(w, what{m.Kind, m.Destination, string(ice)})
	}
	return w
}

// A caller's broadcast candidates (the parent's) and targeted ones (a child's) queued
// together go out as separate messages, each batched by destination; a non-ICE message
// ends the batching, so nothing jumps ahead of it.
func TestPushICEByDestination(t *testing.T) {
	s, st := newTestSignaller(t)
	s.push(Message{Kind: KindOffer, CallID: 7})
	first := st.next(t) // in flight: the rest queues
	for _, c := range []struct {
		dest DeviceID
		cand string
	}{{0, "a"}, {3, "b"}, {0, "c"}, {3, "d"}, {5, "e"}} {
		s.pushICE(iceTo(c.dest), []byte(c.cand))
	}
	s.push(Message{Kind: KindHangup, CallID: 7})
	s.pushICE(iceTo(0), []byte("f"))
	st.release <- nil
	var rest []Message
	for range 5 {
		rest = append(rest, st.next(t))
		st.release <- nil
	}
	want := []what{{KindOffer, 0, ""}, {KindICE, 0, "ac"}, {KindICE, 3, "bd"}, {KindICE, 5, "e"}, {KindHangup, 0, ""}, {KindICE, 0, "f"}}
	if w := whats(append([]Message{first}, rest...)); !slices.Equal(w, want) {
		t.Fatalf("sent %+v, want %+v", w, want)
	}

	// The callee's case, one destination: every candidate joins the last ICE message.
	s2, st2 := newTestSignaller(t)
	s2.push(Message{Kind: KindAnswer, CallID: 7, Destination: 1})
	first = st2.next(t)
	for _, c := range []string{"x", "y", "z"} {
		s2.pushICE(iceTo(1), []byte(c))
	}
	st2.release <- nil
	m := st2.next(t)
	st2.release <- nil
	want = []what{{KindAnswer, 1, ""}, {KindICE, 1, "xyz"}}
	if w := whats([]Message{first, m}); !slices.Equal(w, want) {
		t.Fatalf("sent %+v, want %+v", w, want)
	}
}

// pushWait reports the offer's own send result once it is sent: nil, or the error. A
// failed one has closed the signaller by then, and what was queued behind it (ICE, a
// hangup) never goes out.
func TestPushWait(t *testing.T) {
	t.Run("sent", func(t *testing.T) {
		s, st := newTestSignaller(t)
		res := s.pushWait(Message{Kind: KindOffer, CallID: 7})
		st.next(t)
		select {
		case err := <-res:
			t.Fatalf("result %v before the send returned", err)
		case <-time.After(50 * time.Millisecond):
		}
		st.release <- nil
		select {
		case err := <-res:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no result")
		}
		// The signaller goes on.
		s.pushICE(iceTo(0), []byte("a"))
		if m := st.next(t); m.Kind != KindICE {
			t.Fatalf("%s", m.Kind)
		}
		st.release <- nil
	})
	t.Run("failed", func(t *testing.T) {
		s, st := newTestSignaller(t)
		res := s.pushWait(Message{Kind: KindOffer, CallID: 7})
		st.next(t)
		s.pushICE(iceTo(0), []byte("a"))
		s.push(Message{Kind: KindHangup, CallID: 7})
		boom := errors.New("no session")
		st.release <- boom
		select {
		case err := <-res:
			if !errors.Is(err, boom) {
				t.Fatalf("result %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no result")
		}
		s.mu.Lock()
		closed, queued := s.closed, len(s.queue)
		s.mu.Unlock()
		if !closed || queued != 0 {
			t.Fatalf("after the failure: closed %v, %d queued", closed, queued)
		}
		select {
		case <-s.done:
		case <-time.After(2 * time.Second):
			t.Fatal("signaller not done")
		}
		s.push(Message{Kind: KindHangup, CallID: 7})
		s.pushICE(iceTo(0), []byte("b"))
		select {
		case m := <-st.started:
			t.Fatalf("sent a %s after the failed offer", m.Kind)
		case <-time.After(100 * time.Millisecond):
		}
		if err := <-s.pushWait(Message{Kind: KindOffer, CallID: 8}); !errors.Is(err, errSignallerClosed) {
			t.Fatalf("pushWait after close: %v", err)
		}
	})
	// A pushWait message dropped unsent still gets its one result: behind a failed one,
	// and an ICE one at close.
	t.Run("dropped", func(t *testing.T) {
		wantClosed := func(t *testing.T, res <-chan error) {
			t.Helper()
			select {
			case err := <-res:
				if !errors.Is(err, errSignallerClosed) {
					t.Fatalf("result %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("no result for a dropped message")
			}
		}
		s, st := newTestSignaller(t)
		first := s.pushWait(Message{Kind: KindOffer, CallID: 7})
		st.next(t)
		behind := s.pushWait(Message{Kind: KindHangup, CallID: 7})
		st.release <- errors.New("no session")
		<-first
		wantClosed(t, behind)

		s, st = newTestSignaller(t)
		s.push(Message{Kind: KindHangup, CallID: 9})
		st.next(t)
		ice := iceTo(0)
		ice.ICE = [][]byte{[]byte("a")}
		res := s.pushWait(ice)
		s.close()
		wantClosed(t, res)
		st.release <- nil
	})
}

// At a caller's accept every queued ICE message not for the winner is dropped, and the
// Hangup{ACCEPTED} goes out ahead of the winner's ICE that is left (SD58).
func TestAcceptedAheadOfICE(t *testing.T) {
	for _, c := range []struct {
		name   string
		winner DeviceID // its candidates' destination: 0 when the parent won
		want   []what
	}{
		{"child", 3, []what{{KindOffer, 0, ""}, {KindHangup, 0, ""}, {KindICE, 3, "cd"}}},
		{"parent", 0, []what{{KindOffer, 0, ""}, {KindHangup, 0, ""}, {KindICE, 0, "ae"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, st := newTestSignaller(t)
			s.push(Message{Kind: KindOffer, CallID: 7})
			first := st.next(t)
			s.pushICE(iceTo(0), []byte("a"))
			s.pushICE(iceTo(1), []byte("b"))
			s.pushICE(iceTo(3), []byte("c"))
			s.pushICE(iceTo(3), []byte("d"))
			s.pushICE(iceTo(0), []byte("e"))
			s.dropICE(func(d DeviceID) bool { return d == c.winner })
			s.pushAhead(Message{Kind: KindHangup, CallID: 7, Hangup: HangupAccepted, HangupDevice: 3})
			st.release <- nil
			var rest []Message
			for range len(c.want) - 1 {
				rest = append(rest, st.next(t))
				st.release <- nil
			}
			if w := whats(append([]Message{first}, rest...)); !slices.Equal(w, c.want) {
				t.Fatalf("sent %+v, want %+v", w, c.want)
			}
			if h := rest[0]; h.Hangup != HangupAccepted || h.HangupDevice != 3 {
				t.Fatalf("hangup %+v", h)
			}
			select {
			case m := <-st.started:
				t.Fatalf("also sent %+v", whats([]Message{m}))
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
	// With nothing queued, pushAhead is a push; after close it is dropped.
	s, st := newTestSignaller(t)
	s.pushAhead(Message{Kind: KindHangup, CallID: 7})
	if m := st.next(t); m.Kind != KindHangup {
		t.Fatalf("%s", m.Kind)
	}
	st.release <- nil
	s.close()
	s.pushAhead(Message{Kind: KindHangup, CallID: 7})
	select {
	case m := <-st.started:
		t.Fatalf("sent a %s after close", m.Kind)
	case <-s.done:
	case <-time.After(2 * time.Second):
		t.Fatal("not done")
	}
}
