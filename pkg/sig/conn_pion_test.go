package sig

import (
	"reflect"
	"runtime"
	"testing"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

func testConnConfig(t *testing.T, r role, local *localParams) connConfig {
	t.Helper()
	return connConfig{
		role: r, callID: 7, identity: ident(1), local: local,
		timers: loopbackTimers, clock: media.RealClock{}, log: zerolog.New(zerolog.NewTestWriter(t)),
		audioOut: media.NewRing(media.Samples(media.RingPrefill), media.Samples(media.RingMax)), play: tone(440),
		events: func(connEvent) {}, iceOpts: loopbackICE,
	}
}

func newTestPionConn(t *testing.T, r role, local *localParams) *pionConn {
	t.Helper()
	c, err := newPionConn(testConnConfig(t, r, local))
	if err != nil {
		t.Fatal(err)
	}
	return c.(*pionConn)
}

// One local for two caller connections (SD58): the first fills it, both have the same
// V4, key and ICE credentials, and closing one drops only its own pointer: the other
// still derives its keys and starts, and the call's reference stays until clear.
func TestSharedLocalParams(t *testing.T) {
	before := runtime.NumGoroutine()
	loc := &localParams{}
	parent := newTestPionConn(t, roleCaller, loc)
	if loc.key == nil || loc.key != parent.key || !reflect.DeepEqual(loc.params, parent.local()) {
		t.Fatalf("local not filled by the first connection: %+v", loc)
	}
	child := newTestPionConn(t, roleCaller, loc)
	if !reflect.DeepEqual(parent.local(), child.local()) || child.key != parent.key {
		t.Fatalf("V4s differ:\n%+v\n%+v", parent.local(), child.local())
	}
	for _, p := range []*pionConn{parent, child} {
		u, pw, err := p.agent.GetLocalUserCredentials()
		if err != nil || u != loc.params.Ufrag || pw != loc.params.Pwd {
			t.Fatalf("agent credentials %q %q %v, want the shared %q", u, pw, err, loc.params.Ufrag)
		}
	}
	own := newTestPionConn(t, roleCallee, nil)
	if reflect.DeepEqual(own.local(), parent.local()) {
		t.Fatal("a connection without local shares the caller's V4")
	}

	parent.close()
	if parent.key != nil || child.key == nil || loc.key == nil {
		t.Fatalf("after one close: parent %v, child %v, local %v", parent.key != nil, child.key != nil, loc.key != nil)
	}
	// The other still derives its keys and starts.
	if err := child.start(own.local(), ident(100)); err != nil {
		t.Fatal(err)
	}
	child.close()
	own.close()
	if own.key != nil || child.key != nil {
		t.Fatal("a connection's key pointer survived its close")
	}
	if loc.key == nil {
		t.Fatal("a connection cleared the call's reference")
	}
	loc.clear()
	if loc.key != nil {
		t.Fatal("clear left the key")
	}
	checkGoroutines(t, before)
}
