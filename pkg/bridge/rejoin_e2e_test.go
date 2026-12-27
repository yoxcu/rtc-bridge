//go:build e2e

package bridge

// A call whose LiveKit room is gone when it joins (D77), against the real Synapse, lk-jwt and
// LiveKit. /home/vscode/.cache/m0-local/tests/noroom/e2e.sh runs it.

import (
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
)

// afterToken runs then after each answer of lk-jwt, before the bridge sees it.
type afterToken struct {
	n    int
	then func(n int)
}

func (a *afterToken) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && strings.HasSuffix(r.URL.Path, "/sfu/get") {
		a.n++
		a.then(a.n)
	}
	return resp, err
}

func TestE2ENoRoom(t *testing.T) {
	url := os.Getenv("WA_RTC_E2E_LK_URL")
	if url == "" {
		t.Skip("WA_RTC_E2E_LK_URL not set: run /home/vscode/.cache/m0-local/tests/noroom/e2e.sh")
	}
	e := newE2EEnv(t, "noroom")
	rs := lksdk.NewRoomServiceClient(strings.Replace(url, "ws", "http", 1), os.Getenv("WA_RTC_E2E_LK_KEY"), os.Getenv("WA_RTC_E2E_LK_SECRET"))
	rooms := func() (names []string) {
		l, err := rs.ListRooms(t.Context(), &livekit.ListRoomsRequest{})
		if err != nil {
			t.Error(err)
			return nil
		}
		for _, r := range l.Rooms {
			names = append(names, r.Name)
		}
		return names
	}
	// call answers a call for the human, whose room is gone after the first tokens.
	call := func(t *testing.T, gone int, then func()) {
		tr := &afterToken{then: func(n int) {
			if n <= gone {
				then()
			}
		}}
		e.matrix.hc = &http.Client{Transport: tr}
		defer func() { e.matrix.hc = &http.Client{} }()
		// The human comes once the bot is in: in LiveKit before it, they would keep the room.
		c := e.start(t, time.Minute)
		e.waitRing(t, c.start)
		e2eWaitFor(t, "the bot in LiveKit", 25*time.Second, func() bool { return len(c.logs.lines("our track is bound: audio can flow")) > 0 })
		l := e.holdHuman(t, "LKHUMAN")
		c.hears(t, 20*time.Second)
		if tr.n != gone+1 {
			t.Errorf("%d tokens, want %d", tr.n, gone+1)
		}
		c.signal(t, l, os.Interrupt)
		out := c.wait(t, 20*time.Second)
		l.wait(t)
		e2eCheck(t, out, Answered, reasonEveryoneLeft)
		t.Logf("MEASURED bound %v after the call began to join", out.Bound.Sub(out.Joining).Round(time.Millisecond))
		e.checkLeft(t)
	}
	t.Run("deleted after the first three tokens", func(t *testing.T) {
		call(t, 3, func() {
			for _, name := range rooms() {
				if _, err := rs.DeleteRoom(t.Context(), &livekit.DeleteRoomRequest{Room: name}); err != nil {
					t.Error(err)
				}
			}
		})
	})
	// The last call's room is still there when the token is handed out, and LiveKit removes
	// it by itself before the join.
	t.Run("removed by LiveKit between token and join", func(t *testing.T) {
		left := time.Now()
		old := rooms()
		if len(old) != 1 {
			t.Fatalf("rooms %q, want the last call's", old)
		}
		time.Sleep(12 * time.Second)
		call(t, 1, func() {
			for end := time.Now().Add(13 * time.Second); slices.Contains(rooms(), old[0]); time.Sleep(50 * time.Millisecond) {
				if time.Now().After(end) {
					t.Error("LiveKit did not remove the empty room")
					return
				}
			}
			t.Logf("MEASURED LiveKit removed the room %v after the last call", time.Since(left).Round(100*time.Millisecond))
		})
	})
}
