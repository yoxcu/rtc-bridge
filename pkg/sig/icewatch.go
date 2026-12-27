package sig

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/ice/v4"
)

// pairsPoll is how often the pairs are read. pion drops them all as it fails, before it
// tells anyone (ice/agent.go:754-761), so the failure's log line shows the last reading.
const pairsPoll = time.Second

// iceWatch is what a connection keeps to explain an ICE failure in one log line: kinds
// and counts only, never an address.
type iceWatch struct {
	began     time.Time // the gathering's start
	sends     sendErrors
	connected atomic.Bool

	mu        sync.Mutex
	kinds     map[string]string // candidate ID → candidateKind; none = found by a check
	remotes   int               // the peer's candidates given to the agent
	relayTook time.Duration     // to our first relay candidate, 0 = none
	pairs     []string          // the last reading that had any

	reading sync.Mutex // held over a reading, so that none meets a closed agent
	stopped bool
}

func newICEWatch() *iceWatch { return &iceWatch{began: time.Now(), kinds: map[string]string{}} }

func (w *iceWatch) local(c ice.Candidate) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.kinds[c.ID()] = candidateKind(c)
	if c.Type() == ice.CandidateTypeRelay && w.relayTook == 0 {
		w.relayTook = time.Since(w.began)
	}
}

func (w *iceWatch) remote(c ice.Candidate) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.kinds[c.ID()] = candidateKind(c)
	w.remotes++
}

// stop ends the readings; none runs once it returns.
func (w *iceWatch) stop() {
	w.reading.Lock()
	defer w.reading.Unlock()
	w.stopped = true
}

func (w *iceWatch) read(agent *ice.Agent) {
	w.reading.Lock()
	defer w.reading.Unlock()
	if w.stopped {
		return
	}
	stats := agent.GetCandidatePairsStats()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(stats) > 0 {
		w.pairs = pairSummary(stats, w.kinds)
	}
}

// pairSummary sums the pairs up by their candidates' kinds, in order of first appearance:
// "relay udp4 > srflx udp4: 2 pairs, req out 16 in 0, resp in 0 out 0, failed 2".
func pairSummary(stats []ice.CandidatePairStats, kinds map[string]string) []string {
	type sum struct {
		n, reqOut, reqIn, respIn, respOut uint64
		states                            map[string]int
	}
	sums := map[string]*sum{}
	var order []string
	kind := func(id string) string {
		if k, ok := kinds[id]; ok {
			return k
		}
		return "prflx"
	}
	for _, s := range stats {
		key := kind(s.LocalCandidateID) + " > " + kind(s.RemoteCandidateID)
		t := sums[key]
		if t == nil {
			t = &sum{states: map[string]int{}}
			sums[key] = t
			order = append(order, key)
		}
		t.n++
		t.reqOut += s.RequestsSent
		t.reqIn += s.RequestsReceived
		t.respIn += s.ResponsesReceived
		t.respOut += s.ResponsesSent
		t.states[s.State.String()]++
	}
	out := make([]string, 0, len(order))
	for _, key := range order {
		t := sums[key]
		line := fmt.Sprintf("%s: %d pairs, req out %d in %d, resp in %d out %d", key, t.n, t.reqOut, t.reqIn, t.respIn, t.respOut)
		states := make([]string, 0, len(t.states))
		for s, n := range t.states {
			states = append(states, fmt.Sprintf(", %s %d", s, n))
		}
		slices.Sort(states)
		for _, s := range states {
			line += s
		}
		out = append(out, line)
	}
	return out
}

// watchPairs reads the pairs until close, and logs them once if ICE takes long.
func (p *pionConn) watchPairs() {
	tick := time.NewTicker(pairsPoll)
	defer tick.Stop()
	slow := time.NewTimer(p.cc.timers.icePairs)
	defer slow.Stop()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-tick.C:
			p.watch.read(p.agent)
		case <-slow.C:
			if !p.watch.connected.Load() {
				p.watch.read(p.agent)
				p.logPairs("not connected yet")
			}
		}
	}
}

// iceChanged runs on each of the agent's states, before the call hears of it.
func (p *pionConn) iceChanged(s iceState) {
	switch s {
	case iceConnected:
		p.watch.connected.Store(true)
	case iceFailed:
		p.logPairs("failed")
	}
}

func (p *pionConn) logPairs(why string) {
	w := p.watch
	w.mu.Lock()
	defer w.mu.Unlock()
	p.log.Warn().Str("why", why).Strs("pairs", w.pairs).Int("remote_candidates", w.remotes).
		Int64("relay_gather_ms", w.relayTook.Milliseconds()).Strs("send_errors", w.sends.list()).Msg("signal ICE pairs")
}
