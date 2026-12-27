// Package mxbottest is a fake homeserver for the tests of /sync and the router, in
// internal/mxbot and in the commands that compose its router (sg3-plan SD44).
package mxbottest

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Room is the call room of Initial and Next; Bot is the user of Client.
const (
	Room = id.RoomID("!call:hs")
	Bot  = id.UserID("@bot:hs")
)

// RoomEvent is an event as the syncer dispatches it: room ID and class set.
func RoomEvent(room id.RoomID, typ event.Type, stateKey *string) *event.Event {
	return &event.Event{RoomID: room, Type: typ, StateKey: stateKey, Sender: "@alice:hs", ID: "$e"}
}

// FakeSyncHS answers the filter upload and /sync: the initial sync (no since) with
// Initial, the next with Next, later ones block until the request ends. SyncStatus,
// if set, fails every /sync with that status and SyncBody.
type FakeSyncHS struct {
	T             *testing.T
	Initial, Next string
	FilterStatus  int
	SyncStatus    int
	SyncBody      string
	mu            sync.Mutex
	filter        string
	syncs         int
	syncFilterID  string
}

func (f *FakeSyncHS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/filter"):
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.filter = string(body)
		f.mu.Unlock()
		if f.FilterStatus != 0 {
			w.WriteHeader(f.FilterStatus)
			w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"no"}`))
			return
		}
		w.Write([]byte(`{"filter_id":"f1"}`))
	case r.URL.Path == "/_matrix/client/v3/sync":
		if f.SyncStatus != 0 {
			w.WriteHeader(f.SyncStatus)
			w.Write([]byte(f.SyncBody))
			return
		}
		f.mu.Lock()
		f.syncs++
		n := f.syncs
		f.syncFilterID = r.URL.Query().Get("filter")
		f.mu.Unlock()
		switch {
		case n == 1 && r.URL.Query().Get("since") == "":
			w.Write([]byte(f.Initial))
		case n == 2 && r.URL.Query().Get("since") == "s1":
			w.Write([]byte(f.Next))
		default:
			<-r.Context().Done()
		}
	default:
		f.T.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

// Filter returns the uploaded filter and the filter ID the last /sync used.
func (f *FakeSyncHS) Filter() (filter, usedID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.filter, f.syncFilterID
}

// Client is a client of h as Bot, served until the test ends.
func Client(t *testing.T, h http.Handler) *mautrix.Client {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	cli, err := mautrix.NewClient(srv.URL, Bot, "tok")
	if err != nil {
		t.Fatal(err)
	}
	cli.Log = zerolog.Nop()
	return cli
}

// Initial is an initial sync (next_batch s1) with a decline in Room: the router must
// skip it.
const Initial = `{"next_batch":"s1","rooms":{"join":{"!call:hs":{"timeline":{"events":[
  {"type":"org.matrix.msc4310.rtc.decline","sender":"@bob:hs","event_id":"$old","origin_server_ts":1,
   "content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$ring"}}}]}}}}}`

// Next is the sync after Initial (next_batch s2): a to-device decline; in Room a
// call.member in the state section ($gap), then in the timeline a join ($join), a
// message ($msg "hi"), a legacy invite ($invite) and a decline ($decline); a decline in
// another room ($elsewhere). The router forwards $gap, $join and $decline, in that
// order, rejects $invite and hands $msg to OnMessage.
const Next = `{"next_batch":"s2","to_device":{"events":[
  {"type":"org.matrix.msc4310.rtc.decline","sender":"@x:hs","content":{}}]},
 "rooms":{"join":{
  "!call:hs":{
   "state":{"events":[{"type":"org.matrix.msc3401.call.member","state_key":"_@alice:hs_A_m.call","sender":"@alice:hs",
     "event_id":"$gap","origin_server_ts":1,"content":{}}]},
   "timeline":{"events":[
    {"type":"org.matrix.msc3401.call.member","state_key":"_@bob:hs_B_m.call","sender":"@bob:hs","event_id":"$join",
     "origin_server_ts":2,"content":{"application":"m.call","call_id":""}},
    {"type":"m.room.message","sender":"@bob:hs","event_id":"$msg","origin_server_ts":3,"content":{"msgtype":"m.text","body":"hi"}},
    {"type":"m.call.invite","sender":"@bob:hs","event_id":"$invite","origin_server_ts":4,
     "content":{"call_id":"c1","version":"1","lifetime":60000,"party_id":"B","offer":{"type":"offer","sdp":"v=0"}}},
    {"type":"org.matrix.msc4310.rtc.decline","sender":"@bob:hs","event_id":"$decline","origin_server_ts":5,
     "content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$ring"}}}]}},
  "!other:hs":{"timeline":{"events":[
    {"type":"org.matrix.msc4310.rtc.decline","sender":"@bob:hs","event_id":"$elsewhere","origin_server_ts":6,
     "content":{"m.relates_to":{"rel_type":"m.reference","event_id":"$ring"}}}]}}}}}`
