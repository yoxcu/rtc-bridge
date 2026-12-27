package rtc

import (
	"context"
	"fmt"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// ReadMember reads a call.member state event, active as ActiveMember says at now: also not
// checking that the sender is joined to the room.
func ReadMember(evt *event.Event, now time.Time) CallMember {
	m := CallMember{Sender: evt.Sender, Timestamp: evt.Timestamp, Active: ActiveMember(evt, now)}
	var content struct {
		Device string `json:"device_id"`
	}
	if err := decodeContent(evt, &content); err == nil && content.Device != "" {
		m.Identity = string(evt.Sender) + ":" + content.Device
	}
	return m
}

// ActiveMember reports whether a call.member state event is a live membership in the
// room's call: non-empty content with application "m.call" and call_id "" (the room
// slot) that has not expired. Expiry is (created_ts or origin_server_ts) + (expires or
// 4 h), as js-sdk computes it with DEFAULT_EXPIRE_DURATION (Element Call's view); ruma
// would treat a missing expires as inactive, which no client sends. Like js-sdk it does
// not check scope. Nor does it check that the sender is joined to the room, which
// js-sdk does (isValidMembership): CallMembers and RunInbound do that from the room's
// m.room.member state.
func ActiveMember(evt *event.Event, now time.Time) bool {
	if evt.Type.Type != CallMemberType {
		return false
	}
	var content struct {
		Application string  `json:"application"`
		CallID      *string `json:"call_id"` // js-sdk requires a string
		CreatedTS   *int64  `json:"created_ts"`
		Expires     *int64  `json:"expires"`
	}
	if err := decodeContent(evt, &content); err != nil ||
		content.Application != "m.call" || content.CallID == nil || *content.CallID != "" {
		return false
	}
	since, expires := evt.Timestamp, memberExpires.Milliseconds()
	if content.CreatedTS != nil {
		since = *content.CreatedTS
	}
	if content.Expires != nil {
		expires = *content.Expires
	}
	return now.UnixMilli() < since+expires
}

// ResentMember reports whether a call.member event only renews a membership that its client
// already had: js-sdk writes created_ts then, and leaves it out when it joins.
func ResentMember(evt *event.Event) bool {
	var content struct {
		CreatedTS *int64 `json:"created_ts"`
	}
	return evt.Type.Type == CallMemberType && decodeContent(evt, &content) == nil && content.CreatedTS != nil
}

// MemberIntent is a call.member event's m.call.intent, "" if it has none (or is no
// call.member): Element Call's call buttons send "video" or "audio" (m7-plan D32).
func MemberIntent(evt *event.Event) Intent {
	if evt.Type.Type != CallMemberType {
		return ""
	}
	var content struct {
		Intent Intent `json:"m.call.intent"`
	}
	if err := decodeContent(evt, &content); err != nil {
		return ""
	}
	return content.Intent
}

// CallMember is one call.member state event.
type CallMember struct {
	Sender id.UserID
	// Timestamp is the event's origin_server_ts (ms). It orders the event against
	// others for the same state key, which all come from the sender's homeserver.
	Timestamp int64
	// Active: ActiveMember, and (from CallMembers) the sender is joined to the room.
	Active bool
	// Identity is who the member is in LiveKit: lk-jwt names a participant after the
	// membership's sender and device, "@user:hs:DEVICE". "" if the event names no device,
	// as one that ends a membership ({}).
	Identity string
}

// CallMembers reads the room state and returns every call.member state event in it
// (left and expired ones too, ours included): state key → CallMember, active as of now.
func CallMembers(ctx context.Context, cli *mautrix.Client, room id.RoomID, now time.Time) (map[string]CallMember, error) {
	state, err := cli.State(ctx, room)
	if err != nil {
		return nil, fmt.Errorf("room state: %w", err)
	}
	members := map[string]CallMember{}
	for key, evt := range state[CallMemberEventType] {
		m, member := ReadMember(evt, now), state[event.StateMember][evt.Sender.String()]
		m.Active = m.Active && member != nil && member.Content.AsMember().Membership == event.MembershipJoin
		members[key] = m
	}
	return members, nil
}
