package mxbot

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/internal/mxbot/mxbottest"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

const testRoom = mxbottest.Room

// routerOut is what a test router hands out: rejects and the other messages.
type routerOut struct {
	rejects  chan *event.Event
	messages chan *event.Event
}

// testRouter is a router for testRoom whose output goes to f.
func testRouter() (r *Router, f routerOut) {
	f = routerOut{rejects: make(chan *event.Event, 4), messages: make(chan *event.Event, 8)}
	r = &Router{Room: testRoom, Log: zerolog.Nop(),
		Reject: func(evt *event.Event) { f.rejects <- evt }, OnMessage: func(evt *event.Event) { f.messages <- evt }}
	return r, f
}

func roomEvent(room id.RoomID, typ event.Type, stateKey *string) *event.Event {
	return mxbottest.RoomEvent(room, typ, stateKey)
}

func ptr(s string) *string { return &s }

func TestRouterForwards(t *testing.T) {
	r, f := testRouter()
	ch := make(chan *event.Event, 8)
	r.SetActive(ch)

	member := roomEvent(testRoom, rtc.CallMemberEventType, ptr("_@alice:hs_DEV_m.call"))
	roomMember := roomEvent(testRoom, event.StateMember, ptr("@alice:hs"))
	ring := roomEvent(testRoom, rtc.NotificationEventType, nil)
	decline := roomEvent(testRoom, rtc.DeclineEventType, nil)
	message := roomEvent(testRoom, event.EventMessage, nil)
	for _, evt := range []*event.Event{
		member,
		roomMember,
		message,
		ring,
		// a call.member without a state key is a timeline event (message class): not a membership
		roomEvent(testRoom, event.Type{Type: rtc.CallMemberType, Class: event.MessageEventType}, nil),
		roomEvent("!other:hs", rtc.CallMemberEventType, ptr("_@alice:hs_DEV_m.call")),
		roomEvent("!other:hs", event.EventMessage, nil),
		roomEvent("", rtc.DeclineEventType, nil), // to-device or global: no room ID
		decline,
	} {
		r.Handle(context.Background(), evt)
	}
	close(ch)
	var got []*event.Event
	for evt := range ch {
		got = append(got, evt)
	}
	if !slices.Equal(got, []*event.Event{member, roomMember, ring, decline}) {
		t.Fatalf("forwarded %v", got)
	}
	select {
	case evt := <-f.rejects:
		t.Fatalf("rejected %v", evt)
	default:
	}
	// The room's message goes to the hook, the other room's does not.
	if len(f.messages) != 1 || <-f.messages != message {
		t.Fatal("OnMessage did not get exactly the room's message")
	}
	// Without a hook, messages are ignored.
	r.OnMessage = nil
	r.Handle(context.Background(), message)
}

func TestRouterRejectsLegacyInvites(t *testing.T) {
	r, f := testRouter()
	rejects := f.rejects
	ch := make(chan *event.Event, 1)
	r.SetActive(ch)
	invite := roomEvent(testRoom, event.CallInvite, nil)
	r.Handle(context.Background(), roomEvent("!other:hs", event.CallInvite, nil))
	r.Handle(context.Background(), invite)
	select {
	case evt := <-rejects:
		if evt != invite {
			t.Fatalf("rejected %v", evt)
		}
	case <-time.After(time.Second):
		t.Fatal("invite not rejected")
	}
	select {
	case evt := <-rejects:
		t.Fatalf("rejected the other room's invite %v", evt)
	case <-time.After(20 * time.Millisecond):
	}
	if len(ch) != 0 {
		t.Fatal("invite forwarded to the call")
	}
}

func TestRouterIdleAndFull(t *testing.T) {
	r, _ := testRouter()
	member := roomEvent(testRoom, rtc.CallMemberEventType, ptr("k"))
	r.Handle(context.Background(), member) // no active call: dropped

	ch := make(chan *event.Event, 1)
	r.SetActive(ch)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 3 { // the buffer holds one; the rest is dropped, not waited for
			r.Handle(context.Background(), member)
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("router blocked on a full call channel")
	}
	if len(ch) != 1 {
		t.Fatalf("%d events buffered", len(ch))
	}
	<-ch
	r.SetActive(nil)
	r.Handle(context.Background(), member)
	if len(ch) != 0 {
		t.Fatal("forwarded after the call ended")
	}
}
