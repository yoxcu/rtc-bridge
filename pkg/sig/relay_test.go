package sig

import (
	"bytes"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pion/logging"
	"github.com/pion/turn/v5"
)

// localTURN is a TURN server on 127.0.0.1. permit grants the permissions; drop, if set,
// loses the packets it is true for.
func localTURN(t *testing.T, permit turn.PermissionHandler, drop func([]byte) bool) []ICEServer {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s, err := turn.NewServer(turn.ServerConfig{
		Realm:         "test",
		LoggerFactory: &logging.DefaultLoggerFactory{DefaultLogLevel: logging.LogLevelDisabled},
		AuthHandler: func(ra *turn.RequestAttributes) (string, []byte, bool) {
			return ra.Username, turn.GenerateAuthKey(ra.Username, ra.Realm, "pass"), true
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn:            lossyConn{pc, drop},
			PermissionHandler:     permit,
			RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{RelayAddress: net.IPv4(127, 0, 0, 1), Address: "127.0.0.1"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return []ICEServer{{URLs: []string{"turn:" + pc.LocalAddr().String()}, Username: "user", Credential: "pass"}}
}

type lossyConn struct {
	net.PacketConn
	drop func([]byte) bool
}

func (c lossyConn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		n, from, err := c.PacketConn.ReadFrom(b)
		if err != nil || c.drop == nil || !c.drop(b[:n]) {
			return n, from, err
		}
	}
}

// logBuffer is a log the test reads while the call writes it.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// lines are the log's lines with msg.
func (l *logBuffer) lines(msg string) (out []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for line := range strings.Lines(l.b.String()) {
		if strings.Contains(line, `"message":"`+msg+`"`) {
			out = append(out, line)
		}
	}
	return out
}

func slowTimers() *timers {
	tm := loopbackTimers
	tm.iceDisconnected, tm.iceFailed, tm.icePairs = 5*time.Second, 5*time.Second, 2500*time.Millisecond
	return &tm
}

// A caller whose checks start after pion has given up ours (8 requests, 200 ms apart) still
// connects to our relay: its check brings a triggered one on the failed pair, and the
// permission our first check made is still there. The slow start is logged once.
func TestRelayOnlyLateCaller(t *testing.T) {
	log := &logBuffer{}
	l := newLoop(t, loopOpts{relayOnly: true, relays: localTURN(t, turn.DefaultPermissionHandler, nil),
		timers: slowTimers(), callerDelay: 4 * time.Second, log: log})
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	if err := c.Accept(); err != nil {
		t.Fatal(err)
	}
	within(t, c.Connected(), 8*time.Second, "callee connected")
	within(t, c.Accepted(), time.Second, "Accepted")
	// pion reports the pair on another goroutine than the connection: it may come later.
	waitFor(t, "the selected pair", func() bool { return c.Info().Local != "" })
	if i := c.Info(); !strings.HasPrefix(i.Local, "relay ") {
		t.Fatalf("selected %q, %q", i.Local, i.Remote)
	}
	lines := log.lines("signal ICE pairs")
	if len(lines) != 1 {
		t.Fatalf("%d pair lines: %q", len(lines), lines)
	}
	for _, want := range []string{`"why":"not connected yet"`, `relay udp4 > host udp4: `, "req out 8 in 0, resp in 0 out 0, failed 1", `"send_errors":[]`} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("no %q in %s", want, lines[0])
		}
	}
	endByCaller(t, l, c)
}

// A relay that refuses the permission: the failure's line names it, without an address.
func TestRelayRefusalLogged(t *testing.T) {
	log := &logBuffer{}
	tm := slowTimers()
	tm.iceDisconnected, tm.iceFailed = time.Second, time.Second
	tm.icePairs = 500 * time.Millisecond
	l := newLoop(t, loopOpts{relayOnly: true, relays: localTURN(t, func(net.Addr, net.IP) bool { return false }, nil),
		timers: tm, log: log})
	c := l.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	if e := waitDone(t, c); e.Kind != EndICEFailed {
		t.Fatalf("%+v", e)
	}
	lines := log.lines("signal ICE pairs")
	if len(lines) != 2 {
		t.Fatalf("%d pair lines: %q", len(lines), lines)
	}
	for _, want := range []string{`"why":"failed"`, `relay udp4 > host udp4: `, `TURN CreatePermission 403: `} {
		if !strings.Contains(lines[1], want) {
			t.Errorf("no %q in %s", want, lines[1])
		}
	}
	got := log.lines("signal ICE candidates received")
	if len(got) == 0 || !strings.Contains(got[0], `"types":["host udp4"]`) {
		t.Errorf("candidates received: %q", got)
	}
	for _, line := range append(lines, got...) {
		if strings.Contains(line, "127.0.0") {
			t.Errorf("an address in %s", line)
		}
	}
}
