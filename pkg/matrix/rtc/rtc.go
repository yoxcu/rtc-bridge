// Package rtc is the MatrixRTC side of a call: room checks, the call.member state
// event Element Call reads (design §4.1), its delayed-leave dead-man switch (§4.2),
// the lk-jwt token exchange, ringing and declines (§4.3), reading who is in the call
// and rejecting legacy VoIP invites. It takes a logged-in *mautrix.Client and knows
// nothing about how that client was set up, so it ports unchanged into mautrix-whatsapp.
package rtc

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// CallMemberType is the MatrixRTC membership state event; mautrix has no constant.
const CallMemberType = "org.matrix.msc3401.call.member"

// CallMemberEventType carries the state class: without it power-level lookups fall back
// to events_default instead of state_default (a false "allowed").
var CallMemberEventType = event.Type{Type: CallMemberType, Class: event.StateEventType}

const (
	// DelayedLeave and RestartEvery are Element Call's own timers (config delayed_leave),
	// so our call identity vanishes from a call exactly as fast as a crashed EC client does.
	DelayedLeave = 18 * time.Second
	RestartEvery = 4 * time.Second

	// memberExpires is js-sdk's DEFAULT_EXPIRE_DURATION: what our membership declares
	// (calls are capped well below it, so it is never refreshed) and what ActiveMember
	// assumes for one that declares none.
	memberExpires = 4 * time.Hour

	// featureDelayedEvents gates Join: without it the delayed leave cannot be scheduled
	// (and a 403 on scheduling is ambiguous, see m2-verify matrix gotcha 2).
	featureDelayedEvents = "org.matrix.msc4140"
)

// Intent is a call's m.call.intent, in our membership and our ring (m6-plan D12): Element
// Call turns the answerer's own camera on for anything but "audio", and the ring's icon and
// text and Element X's audio route (earpiece for "audio", speaker otherwise) follow it. It
// never decides whether the far side's camera shows: Element Call renders a remote camera
// with any intent.
type Intent string

const (
	IntentAudio Intent = "audio"
	IntentVideo Intent = "video"
)

// legacyFreeVersion matches the room versions whose state-key auth rules allow a key
// starting with the user ID; everywhere else it needs a leading "_" (js-sdk
// makeMembershipStateKey, same regexp).
var legacyFreeVersion = regexp.MustCompile(`^org\.matrix\.msc(3757|3779)\b`)

// StateKey is the call.member state key for one device in the room's single call.
func StateKey(user id.UserID, device id.DeviceID, roomVersion string) string {
	key := fmt.Sprintf("%s_%s_m.call", user, device)
	if legacyFreeVersion.MatchString(roomVersion) {
		return key
	}
	return "_" + key
}

// MemberContent is the join content exactly as Element Call sends it for a call of intent;
// serviceURL must be byte-identical to the one in rtc/transports (EC compares strings).
func MemberContent(user id.UserID, device id.DeviceID, serviceURL string, room id.RoomID, intent Intent) map[string]any {
	return map[string]any{
		"application":   "m.call",
		"call_id":       "",
		"scope":         "m.room",
		"device_id":     string(device),
		"membershipID":  fmt.Sprintf("%s:%s", user, device),
		"expires":       memberExpires.Milliseconds(),
		"m.call.intent": string(intent),
		"focus_active":  map[string]any{"type": "livekit", "focus_selection": "multi_sfu"},
		"foci_preferred": []any{map[string]any{
			"type":                "livekit",
			"livekit_service_url": serviceURL,
			"livekit_alias":       string(room),
		}},
	}
}

// ServiceURL returns the lk-jwt base URL the room's clients use, verbatim (EC takes the
// first livekit transport the same way).
func ServiceURL(ctx context.Context, cli *mautrix.Client) (string, error) {
	if cli.SpecVersions == nil { // RTCTransports picks its path from these; Prepare got them
		if _, err := cli.Versions(ctx); err != nil {
			return "", fmt.Errorf("versions: %w", err)
		}
	}
	resp, err := cli.RTCTransports(ctx)
	if err != nil {
		return "", fmt.Errorf("rtc transports (Synapse: experimental_features.msc4143_enabled and matrix_rtc.transports): %w", err)
	}
	for _, t := range resp.RTCTransports {
		if t != nil && t.Type == mautrix.RTCTransportTypeLivekit && t.LivekitServiceURL != "" {
			return t.LivekitServiceURL, nil
		}
	}
	return "", errors.New("rtc/transports lists no livekit transport with a livekit_service_url (Synapse: matrix_rtc.transports)")
}

// RoomInfo is what Prepare found out about a room usable for a call.
type RoomInfo struct {
	Version string // room version, defaulted to "1" as the spec does
	// Members are the joined members other than us and the service members, sorted:
	// whom a ring mentions.
	Members []id.UserID
	// Blocked are the Members who cannot send call.member: they would see the call but
	// not be able to join it.
	Blocked []id.UserID
	// Service are the room's service members (io.element.functional_members, e.g. a
	// bridge bot) other than us, sorted, joined or not: never rung, never a participant.
	Service []id.UserID
}

// Problem is the kind of a PrepareError, so a caller can tell its users its own fix.
type Problem int

const (
	ProblemNoDelayedEvents Problem = iota + 1 // the homeserver lacks MSC4140
	ProblemNotJoined                          // our call identity cannot join the room
	ProblemEncrypted                          // the room is encrypted
	ProblemPowerLevel                         // our call identity cannot send call.member
)

// PrepareError is a room or homeserver problem Prepare found that someone has to fix.
// Hint says how in the standalone setup (Element, homeserver.yaml); a caller whose users
// fix it differently replaces it (errors.As, then set Hint).
type PrepareError struct {
	Problem Problem
	Msg     string // what is wrong
	Hint    string // how to fix it; "" = no hint
	Err     error  // the failed request, if any
}

func (e *PrepareError) Error() string {
	s := e.Msg
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	if e.Hint != "" {
		s += "; " + e.Hint
	}
	return s
}

func (e *PrepareError) Unwrap() error { return e.Err }

// Prepare joins the room unless we already are a member (accepting a pending invite)
// and checks everything that would otherwise fail silently later in the call; a
// *PrepareError names what to fix. It joins only when needed: a join while joined
// writes a new m.room.member event, which drops the keys a bridge put into ours.
func Prepare(ctx context.Context, cli *mautrix.Client, room id.RoomID, log zerolog.Logger) (*RoomInfo, error) {
	vers, err := cli.Versions(ctx)
	if err != nil {
		return nil, fmt.Errorf("versions: %w", err)
	}
	if !vers.UnstableFeatures[featureDelayedEvents] {
		return nil, &PrepareError{Problem: ProblemNoDelayedEvents,
			Msg: fmt.Sprintf("homeserver does not advertise %s (delayed events), which keeps our call identity "+
				"from staying in the call after a crash", featureDelayedEvents),
			Hint: "Synapse: set max_event_delay_duration (e.g. 24h) in homeserver.yaml"}
	}
	// Before joining, the server answers 403 for every state read; after leaving, it
	// serves the state as it was then.
	state, err := cli.State(ctx, room)
	if err != nil && !isStatus(err, http.StatusForbidden) {
		return nil, fmt.Errorf("room state: %w", err)
	}
	if err != nil || !joined(state, cli.UserID) {
		if _, err := cli.JoinRoomByID(ctx, room); err != nil {
			return nil, &PrepareError{Problem: ProblemNotJoined, Msg: fmt.Sprintf("join %s", room), Err: err,
				Hint: "invite our call identity first"}
		}
		if state, err = cli.State(ctx, room); err != nil {
			return nil, fmt.Errorf("room state: %w", err)
		}
	}
	info := &RoomInfo{Version: "1"}
	if create := state[event.StateCreate][""]; create == nil {
		return nil, fmt.Errorf("room %s has no m.room.create state", room)
	} else if v := create.Content.AsCreate().RoomVersion; v != "" {
		info.Version = string(v)
	}
	if state[event.StateEncryption][""] != nil {
		return nil, &PrepareError{Problem: ProblemEncrypted,
			Msg:  fmt.Sprintf("room %s is encrypted: Element Call would use E2EE media our call identity cannot decrypt", room),
			Hint: "use an unencrypted room"}
	}
	pl := &event.PowerLevelsEventContent{}
	if evt := state[event.StatePowerLevels][""]; evt != nil {
		pl = evt.Content.AsPowerLevels() // State() already set CreateEvent, so v12 creators count
	}
	need := pl.GetEventLevel(CallMemberEventType)
	if pl.GetUserLevel(cli.UserID) < need {
		return nil, &PrepareError{Problem: ProblemPowerLevel,
			Msg: fmt.Sprintf("our call identity (power level %d) cannot send %s (needs %d)",
				pl.GetUserLevel(cli.UserID), CallMemberType, need),
			Hint: "in Element, Room settings → Roles & Permissions → \"Join Element Call calls\" = Default"}
	}
	if evt := state[event.StateElementFunctionalMembers][""]; evt != nil {
		for _, user := range evt.Content.AsElementFunctionalMembers().ServiceMembers {
			if user != cli.UserID && !slices.Contains(info.Service, user) {
				info.Service = append(info.Service, user)
			}
		}
	}
	for key, evt := range state[event.StateMember] {
		user := id.UserID(key)
		if user == cli.UserID || evt.Content.AsMember().Membership != event.MembershipJoin ||
			slices.Contains(info.Service, user) {
			continue
		}
		info.Members = append(info.Members, user)
		if pl.GetUserLevel(user) < need {
			info.Blocked = append(info.Blocked, user)
		}
	}
	slices.Sort(info.Members)
	slices.Sort(info.Blocked)
	slices.Sort(info.Service)
	for _, user := range info.Blocked {
		log.Warn().Str("user", logid.Mask(string(user))).Int("power_level", pl.GetUserLevel(user)).Int("needs", need).
			Msg("member cannot join Element Call calls in this room")
	}
	return info, nil
}

// joined reports whether user's m.room.member in state is a join.
func joined(state mautrix.RoomStateMap, user id.UserID) bool {
	evt := state[event.StateMember][user.String()]
	return evt != nil && evt.Content.AsMember().Membership == event.MembershipJoin
}

// isStatus reports whether err is a homeserver answer with that HTTP status.
func isStatus(err error, status int) bool {
	var he mautrix.HTTPError
	return errors.As(err, &he) && he.IsStatus(status)
}

// decodeContent unmarshals an event's content into v, whether it came from /sync,
// /state or bridgev2 (raw bytes, raw map or parsed struct).
func decodeContent(evt *event.Event, v any) error {
	raw, err := jsonv2.Marshal(&evt.Content)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, v)
}
