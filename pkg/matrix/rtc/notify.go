package rtc

import (
	"context"
	"fmt"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	// NotificationType is the MatrixRTC ring (MSC4075); Synapse ≥ 1.163 with
	// msc4075_enabled pushes it to every mentioned user with sound "ring".
	NotificationType = "org.matrix.msc4075.rtc.notification"
	// DeclineType is a callee declining a ring (MSC4310).
	DeclineType = "org.matrix.msc4310.rtc.decline"
)

// NotificationEventType and DeclineEventType carry the message class, so they compare
// equal to the types the syncer hands out.
var (
	NotificationEventType = event.Type{Type: NotificationType, Class: event.MessageEventType}
	DeclineEventType      = event.Type{Type: DeclineType, Class: event.MessageEventType}
)

// NotificationContent is the ring exactly as design §4.3: Element Call 0.26.1's shape
// (no slot_id, no sticky key) except m.mentions, where EC sends {user_ids:[],room:true}
// and we name the users with room:false (D4: room:true needs power level
// notifications.room). It relates to member, our own call.member event. It must stay
// ruma-parseable (integer ms sender_ts and lifetime, notification_type), or Element X
// fails to send its decline; 90 s is the longest lifetime any client honours. intent is the
// call's, the same as in member (Element X shows a voice or a video ring by it).
func NotificationContent(member id.EventID, users []id.UserID, lifetime time.Duration, now time.Time, intent Intent) map[string]any {
	return map[string]any{
		"m.mentions":        map[string]any{"user_ids": append([]id.UserID{}, users...), "room": false},
		"notification_type": "ring",
		"m.relates_to":      map[string]any{"rel_type": "m.reference", "event_id": member},
		"sender_ts":         now.UnixMilli(),
		"lifetime":          lifetime.Milliseconds(),
		"m.call.intent":     string(intent),
	}
}

// Ring sends the ring notification for the call joined with the call.member event
// member to users and returns its event ID, which a decline refers to. member must
// already be sent: Element X rings only if the room has a call within 3-5 s of the
// notification. With no users nobody is pushed, so there is nothing to ring.
func Ring(ctx context.Context, cli *mautrix.Client, room id.RoomID, member id.EventID, users []id.UserID, lifetime time.Duration,
	intent Intent) (id.EventID, error) {
	resp, err := cli.SendMessageEvent(ctx, room, NotificationEventType, NotificationContent(member, users, lifetime, time.Now(), intent))
	if err != nil {
		return "", fmt.Errorf("send %s: %w", NotificationType, err)
	}
	return resp.EventID, nil
}

// DeclinedNotification returns the notification event a decline refers to, or "" if evt
// is not a decline. It reads only m.relates_to, so both shapes in use match: rust-sdk's
// (Element X) and js-sdk's, which adds msc4354_sticky_key.
func DeclinedNotification(evt *event.Event) id.EventID {
	if evt.Type.Type != DeclineType {
		return ""
	}
	return referenced(evt)
}

// NotifiedMember returns the call.member event a ring notification relates to (its
// sender's own membership, in every client's shape), or "" if evt is not a
// notification.
func NotifiedMember(evt *event.Event) id.EventID {
	if evt.Type.Type != NotificationType {
		return ""
	}
	return referenced(evt)
}

// referenced is the event evt's m.reference relation names, or "".
func referenced(evt *event.Event) id.EventID {
	var content struct {
		RelatesTo *event.RelatesTo `json:"m.relates_to"`
	}
	if err := decodeContent(evt, &content); err != nil || content.RelatesTo == nil ||
		content.RelatesTo.Type != event.RelReference {
		return ""
	}
	return content.RelatesTo.EventID
}

// DeclineContent is a decline of the ring notification, in rust-sdk's shape (ruma
// rtc/decline.rs; js-sdk adds msc4354_sticky_key). Element Call 0.26.1 ends its ringing
// on a decline whose reference relation names its notification and whose sender is the
// user it rings; it reads nothing else.
func DeclineContent(notification id.EventID) map[string]any {
	return map[string]any{
		"m.relates_to": map[string]any{"rel_type": event.RelReference, "event_id": notification},
	}
}

// Decline declines the ring notification in room as cli's user.
func Decline(ctx context.Context, cli *mautrix.Client, room id.RoomID, notification id.EventID) error {
	if _, err := cli.SendMessageEvent(ctx, room, DeclineEventType, DeclineContent(notification)); err != nil {
		return fmt.Errorf("send %s: %w", DeclineType, err)
	}
	return nil
}
