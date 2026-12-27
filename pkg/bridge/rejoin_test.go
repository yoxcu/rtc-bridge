package bridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"

	"github.com/yoxcu/rtc-bridge/pkg/lk"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// noRoomServer is homeserver, lk-jwt and LiveKit in one. LiveKit refuses the n-th token
// with status(n); joins are the tokens it was asked to join with.
type noRoomServer struct {
	*httptest.Server
	mu     sync.Mutex
	tokens int
	joins  []string
}

func newNoRoomServer(t *testing.T, status func(n int) int) *noRoomServer {
	lk.SetSDKLogger(zerolog.Nop())
	s := &noRoomServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "/openid/request_token"):
			io.WriteString(w, `{"access_token":"o","token_type":"Bearer","matrix_server_name":"hs","expires_in":3600}`)
		case r.URL.Path == "/jwt/sfu/get":
			s.tokens++
			fmt.Fprintf(w, `{"url":"ws%s","jwt":"%d"}`, strings.TrimPrefix(s.URL, "http"), s.tokens)
		case strings.HasPrefix(r.URL.Path, "/rtc"):
			var n int
			fmt.Sscanf(r.Header.Get("Authorization"), "Bearer %d", &n)
			if token := fmt.Sprint(n); !slices.Contains(s.joins, token) {
				s.joins = append(s.joins, token)
			}
			w.WriteHeader(status(n))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *noRoomServer) join(t *testing.T, ctx context.Context) error {
	t.Helper()
	cli, err := mautrix.NewClient(s.URL, self, "token")
	if err != nil {
		t.Fatal(err)
	}
	cli.DeviceID, cli.Log = "BOT", zerolog.Nop()
	c := newMatrixCall(cli, "!room:hs", &rtc.RoomInfo{}, fakeMembership{&order{}}, VideoNone, zerolog.Nop())
	c.hc, c.svc = &http.Client{}, s.URL+"/jwt"
	return c.ConnectMedia(ctx, media.H264)
}

// Every join of a room that is gone gets a token of its own, and any other error is final.
func TestConnectMediaNewTokenForEachJoin(t *testing.T) {
	s := newNoRoomServer(t, func(n int) int {
		if n < 3 {
			return http.StatusNotFound
		}
		return http.StatusUnauthorized
	})
	if err := s.join(t, t.Context()); err == nil || errors.Is(err, lk.ErrNoRoom) {
		t.Errorf("ConnectMedia = %v, want the third join's error", err)
	}
	if want := []string{"1", "2", "3"}; s.tokens != 3 || !slices.Equal(s.joins, want) {
		t.Errorf("%d tokens, joined with %q; want 3 and %q", s.tokens, s.joins, want)
	}
}

func TestConnectMediaRoomStaysGone(t *testing.T) {
	s := newNoRoomServer(t, func(int) int { return http.StatusNotFound })
	start := time.Now()
	err := s.join(t, t.Context())
	if d := time.Since(start); !errors.Is(err, lk.ErrNoRoom) || d < rejoinWindow/2 || d > rejoinWindow+time.Second || len(s.joins) < 5 {
		t.Errorf("ConnectMedia = %v after %v and %d joins", err, d, len(s.joins))
	}
}

func TestConnectMediaRoomGoneCancelled(t *testing.T) {
	s := newNoRoomServer(t, func(int) int { return http.StatusNotFound })
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := s.join(t, ctx); err == nil || time.Since(start) > 2*time.Second {
		t.Errorf("ConnectMedia = %v after %v, want an error soon after the end", err, time.Since(start))
	}
}

// A join that failed slowly is not tried again: it is no missing room, whose 404 comes at
// once, and the call's events wait meanwhile.
func TestConnectMediaSlowRefusalIsFinal(t *testing.T) {
	s := newNoRoomServer(t, func(int) int {
		time.Sleep(rejoinWindow/2 + 100*time.Millisecond) // the websocket and its validation
		return http.StatusNotFound
	})
	if err := s.join(t, t.Context()); err == nil || s.tokens != 1 {
		t.Errorf("ConnectMedia = %v after %d tokens, want an error after one", err, s.tokens)
	}
}
