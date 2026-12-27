package sig

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/guard"
)

// signaller is a call's way out (SD18): one goroutine sends its messages through
// Config.Send one at a time, in order. ICE candidates gathered while a send is in
// flight join a queued ICE message for the same destination, so they go out as one
// batch (rr/core/call_manager.rs:2361-2425: one message in flight per call).
type signaller struct {
	send    func(ctx context.Context, m Message) error
	timeout time.Duration
	log     zerolog.Logger

	mu     sync.Mutex
	queue  []queued
	closed bool
	wake   chan struct{} // cap 1
	done   chan struct{}
}

// queued is one message waiting to be sent; res, if set, gets its send result.
type queued struct {
	m   Message
	res chan<- error
}

// errSignallerClosed is pushWait's result after close.
var errSignallerClosed = errors.New("sig: the call's signalling is closed")

func newSignaller(send func(ctx context.Context, m Message) error, timeout time.Duration, log zerolog.Logger) *signaller {
	s := &signaller{send: send, timeout: timeout, log: log, wake: make(chan struct{}, 1), done: make(chan struct{})}
	go s.run()
	return s
}

// push queues m; after close it is dropped.
func (s *signaller) push(m Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.queue = append(s.queue, queued{m: m})
	s.poke()
}

// pushWait queues m and returns where its send result comes, exactly once: nil when it
// went out, else the error. A failed one closes the signaller before the error comes, with
// everything queued behind it dropped: a caller's offer that did not go out makes the
// rest pointless (SD57). After close, or when m itself is dropped unsent, the result is
// errSignallerClosed.
func (s *signaller) pushWait(m Message) <-chan error {
	res := make(chan error, 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		res <- errSignallerClosed
		return res
	}
	s.queue = append(s.queue, queued{m: m, res: res})
	s.poke()
	return res
}

// pushICE queues one candidate, into a queued ICE message for the same destination if
// one is behind the last other message, else as a new one: a caller's broadcast and
// targeted candidates never share a message (SD58).
func (s *signaller) pushICE(proto Message, opaque []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	for i := len(s.queue) - 1; i >= 0 && s.queue[i].m.Kind == KindICE; i-- {
		if q := &s.queue[i].m; q.Destination == proto.Destination {
			q.ICE = append(q.ICE, opaque)
			return
		}
	}
	proto.ICE = [][]byte{opaque}
	s.queue = append(s.queue, queued{m: proto})
	s.poke()
}

// dropICE drops the queued ICE messages whose destination keep refuses: at a caller's
// accept, every one that is not for the winning device (SD58).
func (s *signaller) dropICE(keep func(DeviceID) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drop(func(q queued) bool { return q.m.Kind == KindICE && !keep(q.m.Destination) })
}

// drop removes the queued messages del picks; a pushWait among them gets
// errSignallerClosed, so no result channel is left without its one value. s.mu is held.
func (s *signaller) drop(del func(queued) bool) {
	s.queue = slices.DeleteFunc(s.queue, func(q queued) bool {
		if !del(q) {
			return false
		}
		if q.res != nil {
			q.res <- errSignallerClosed
		}
		return true
	})
}

// pushAhead queues m ahead of the first queued ICE message (at the end if there is none):
// a caller's Hangup{ACCEPTED} must not wait behind candidates (SD58). After close it is
// dropped.
func (s *signaller) pushAhead(m Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	i := slices.IndexFunc(s.queue, func(q queued) bool { return q.m.Kind == KindICE })
	if i < 0 {
		i = len(s.queue)
	}
	s.queue = slices.Insert(s.queue, i, queued{m: m})
	s.poke()
}

func (s *signaller) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// close takes no more messages and drops the queued ICE (useless once the call has
// ended); what else is queued (a hangup) still goes out. done closes after it.
func (s *signaller) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	s.drop(func(q queued) bool { return q.m.Kind == KindICE })
	s.poke()
}

func (s *signaller) run() {
	defer close(s.done)
	for {
		s.mu.Lock()
		if len(s.queue) == 0 {
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return
			}
			<-s.wake
			continue
		}
		q := s.queue[0]
		s.queue = s.queue[1:]
		s.mu.Unlock()
		m := q.m

		start := time.Now()
		err := s.sendOne(m)
		if err != nil {
			s.log.Warn().Err(err).Stringer("kind", m.Kind).Msg("signal send failed")
			if q.res != nil {
				s.mu.Lock()
				s.closed = true
				s.drop(func(queued) bool { return true })
				s.mu.Unlock()
				q.res <- err
			}
			continue
		}
		took := time.Since(start).Milliseconds()
		switch m.Kind {
		case KindAnswer:
			s.log.Info().Int64("took_ms", took).Msg("signal answer sent")
		case KindICE:
			s.log.Info().Int("n", len(m.ICE)).Strs("types", ICEKinds(m.ICE)).Int64("took_ms", took).Msg("signal ICE candidates sent")
		case KindHangup:
			s.log.Info().Stringer("type", m.Hangup).Int64("took_ms", took).Msg("signal hangup sent")
		default:
			s.log.Info().Stringer("kind", m.Kind).Int64("took_ms", took).Msg("signal message sent")
		}
		if q.res != nil {
			q.res <- nil
		}
	}
}

// sendOne sends m, waiting at most timeout; a panic is a failed send.
func (s *signaller) sendOne(m Message) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	defer guard.Recover(s.log, func() { err = guard.ErrPanic })
	return s.send(ctx, m)
}
