package portal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// CallCommandName, Network.CallCommandArgs and Network.CallCommandHelp are the bot command
// `call`'s (bridgev2's commands.FullHandler Name and HelpMeta Args, Description, section
// "Calls"), registered by the glue next to `calls`, so only when calls are enabled (m7-plan
// D42). It is the voice call Element Web has no button for in a DM portal (the bot counts as
// a third member there), and in a group portal, whose button makes a video call where it may
// (D83), the voice call to the group, or with the argument video a video call (m8b-plan 4.1):
// the help says all three, where the network has Groups.
const (
	CallCommandName = "call"

	callVideoArg = "video"
)

func (n Network) CallCommandArgs() string {
	if !n.Groups {
		return ""
	}
	return "[" + callVideoArg + "]"
}

func (n Network) CallCommandHelp() string {
	members, video := "", ""
	if n.Groups {
		members = ", or in a group chat its members (where group calls are switched on for you)"
		video = "`" + callVideoArg + "` calls a group with your camera (where group video is switched on). "
	}
	return "Call this chat on " + n.Name + " as a voice call: you get a voice ring here; answer it and " +
		n.Name + " rings the contact" + members + ". " + video + "For a video call to a contact, use the video call button."
}

// The command's own replies; its other refusals are the bot's notices (outboundRefusal).

func (n Network) replyNotOwner() notice {
	return notice{"not_owner", "Only the " + n.Name + " account of this chat can call from it"}
}

func (n Network) replyInCall() notice {
	return notice{"in_call", "A " + n.Name + " call is already ringing or running in this chat: answer or join it"}
}

// replyUsage, replyNotPortal and replyNoLogin name the command with prefix, as
// noticeCallsOff does; the last two are RingCommand's too.
func (n Network) replyUsage(prefix string) notice {
	return notice{"usage", "Usage: `" + strings.TrimSpace(prefix+" "+CallCommandName+" "+n.CallCommandArgs()) + "`"}
}

// replyVideoNoGroup refuses `call video` in a DM portal, whose room has Element's button.
func (n Network) replyVideoNoGroup(prefix string) notice {
	return notice{"video_no_group", "`" + prefix + " " + CallCommandName + " " + callVideoArg +
		"` works only in a " + n.Name + " group's room. For a video call to this contact, use the video call button."}
}

func (n Network) replyNotPortal(prefix, command string) notice {
	chat := "a contact's"
	switch {
	case command == RingCommandName:
		chat = "a group's"
	case n.Groups:
		chat = "a contact's or a group's"
	}
	return notice{"not_portal", "`" + prefix + " " + command +
		"` works only in a " + n.Name + " chat's room (" + chat + ")"}
}

// The command's refusals in a group portal before the ring (m8-plan D47, D51, D65).
var (
	replyShared = notice{"shared",
		"Group calls are not bridged in a group that other Matrix users share through this bridge."}
	replyGroupsOff = notice{"group_calls_off", "Group calls are not switched on for your account on this bridge."}
	replyMultiOff  = notice{"multi_off",
		"Calls to groups with more than one other member are not switched on yet on this bridge."}
	// replyCallState: D50's check could not read the room's call memberships.
	replyCallState = notice{"call_state_unreadable",
		"Could not read this room's Element call: try again in a few seconds"}
)

// replyGroupVideoOff refuses `call video` while calls.group_calls.video is off.
func replyGroupVideoOff(prefix string) notice {
	return notice{"group_video_off", "Group video calls are not switched on yet on this bridge, so nobody was called. " +
		"For a voice call, send `" + prefix + " " + CallCommandName + "`."}
}

func (n Network) replyNoMembers() notice {
	return notice{"no_members", "This " + n.Name + " group has no other members to call."}
}

func (n Network) replyRoster() notice {
	return notice{"roster_unreadable", "Could not read this group's members from " + n.Name + "; try again."}
}

// replyGroupRing and replyGroupVideoRing are the replies to an admitted `!wa call` and
// `!wa call video` in a group portal (D50): the bot's ring alone does not say that your
// answer rings every member, unless their call runs already (D90).
func (n Network) replyGroupRing() string {
	return "Answer the ring here to call this group on " + n.Name + ". " + everyoneRings
}

const everyoneRings = "Every member's phone rings, unless a call is already running in the group: then you join it."

func (n Network) replyGroupVideoRing() string {
	return "Answer the ring here to call this group on " + n.Name + " as a video call. " + everyoneRings
}

// replyGroupVoiceRing is the reply to `!wa call video` when the owner's setting allows no
// video: the call goes out as a voice call.
func (n Network) replyGroupVoiceRing(prefix string) string {
	return n.replyGroupRing() + " It is a voice call and nobody sees your camera: video is off for you (`" + prefix + " " +
		CommandName + " " + settingVoice.String() + "`)."
}

func (n Network) replyNoLogin(prefix, command string) notice {
	return notice{"no_login", "`" + prefix + " " + command + "` works only in a " + n.Name + " chat your account is in"}
}

// replyTooLarge names the network's limit and the group's size (a count, no member).
func (n Network) replyTooLarge(size, limit int) notice {
	return notice{"too_large", fmt.Sprintf("A %s group call rings at most %d other members; this group has %d.",
		n.Name, limit, size)}
}

// groupCommandHow is how to call the group from its portal once you are in the room's
// Element call, which Element Call never leaves by itself there and which refuses the
// command (D50). It names the command with prefix, as noticeCallsOff does.
func (n Network) groupCommandHow(prefix string) string {
	return "To call this " + n.Name + " group, leave the Element call, then send `" + prefix + " " + CallCommandName + "`."
}

// groupCallHow is groupCommandHow where the call button works as well: the one instruction of
// noticeGroupCallEnded, D50's refusal and noticeRejoined. The command comes first, as a client
// that rings nobody has no button that works (D83).
func (n Network) groupCallHow(prefix string) string {
	return n.groupCommandHow(prefix) + " With Element the call button works too."
}

// replyInElementCall is D50's refusal.
func (n Network) replyInElementCall(prefix string) notice {
	return notice{"in_element_call", "You are in this room's Element call. " + n.groupCallHow(prefix)}
}

// noticeJoinedOthers refuses the call button in a group portal when it joined the Element call
// of somebody else (D83), which `!wa call` does not mind (D50).
func (n Network) noticeJoinedOthers(prefix string) notice {
	return notice{"joined_others", "Someone else is in this room's Element call, so you joined that one and nobody was " +
		"called on " + n.Name + ". " + n.groupCommandHow(prefix)}
}

// CallCommand runs the bot command `call` that sender sent in room with its arguments,
// and returns the reply for bridgev2's commands.Event.Reply, "" when the ring went out:
// the ring is the answer, as the call button has no start notice. The contact's ghost
// joins the portal's call and rings the room with a voice ring; the first human to join
// (your answer) dials the contact as a voice call, with the ringback until the
// accept: bridge.RunOutbound with its ring, the trigger's admission and mode
// (OutgoingVideo of the "audio" intent). It takes the room ID, not bridgev2's portal: the
// lookup is the trigger's Resolver.Outbound, which also refuses a room that is no portal
// (and a group portal shared or without your login, m8-plan D47, D60), and only the
// portal's owner may call. bridgev2 runs it on its own goroutine; it meets the room's
// events under h.mu only.
//
// In a group portal (D50, D51) the bot rings you, and the reply says so; your answer
// dials the members it read before the ring, as one call (one member: a 1:1 call
// to them), a voice call without your camera, or with the argument video a video call with
// it (m8b-plan 4.1): only where the config allows it (GroupCalls.Video), and as a voice
// call if the owner's setting is voice, which the reply says. Where GroupCalls.Video allows
// it and that setting too, the members' tiles show their cameras in either call (4.2). Group calls are for the users
// D65 lists: anyone else gets replyGroupsOff before any other group reply. The refusals that
// need no I/O come before groupTargets, in a DM portal's order, so no roster is read for a
// call refused anyway.
func (h *Hub) CallCommand(ctx context.Context, room id.RoomID, sender id.UserID, args []string) string {
	if h == nil {
		return ""
	}
	log := h.log.With().Str("direction", "outbound").Str("start", "command").Stringer("room_id", room).
		Str("sender", logid.Mask(string(sender))).Logger()
	refuse := func(n notice) string {
		log.Info().Str("why", n.kind).Msg("call command refused")
		return n.text
	}
	intent := rtc.IntentAudio
	switch {
	case len(args) == 0:
	case h.net.Groups && len(args) == 1 && strings.EqualFold(args[0], callVideoArg):
		intent = rtc.IntentVideo
	default:
		return refuse(h.net.replyUsage(h.d.CommandPrefix))
	}
	portal, login, refused := h.commandRoom(ctx, room, sender, CallCommandName, log)
	switch {
	case refused.kind != "":
		return refuse(refused)
	case intent == rtc.IntentVideo && !portal.Group:
		return refuse(h.net.replyVideoNoGroup(h.d.CommandPrefix))
	case intent == rtc.IntentVideo && !h.cfg.GroupCalls.Video:
		return refuse(replyGroupVideoOff(h.d.CommandPrefix))
	}
	s, settingErr := h.setting(ctx, portal.Owner)
	if settingErr != nil {
		log.Warn().Err(settingErr).Msg("reading the call setting failed")
	}
	mode, people := h.videoModes(*portal, s.limit(bridge.OutgoingVideo(intent)))
	var targets []string
	var readAt time.Time // when D50's state read began; zero in a DM portal
	reply := ""          // a DM portal's: the ring is the answer
	if portal.Group {
		h.mu.Lock()
		l := h.current[login]
		refusal := h.commandRefusal(*portal, l, s, settingErr, time.Time{}, false)
		h.mu.Unlock()
		if refusal.kind == "" {
			targets, readAt, refusal = h.groupTargets(ctx, *portal, l, "", log)
		}
		if refusal.kind != "" {
			return refuse(refusal)
		}
		switch {
		case mode == bridge.VideoCall:
			reply = h.net.replyGroupVideoRing()
		case intent == rtc.IntentVideo:
			reply = h.net.replyGroupVoiceRing(h.d.CommandPrefix)
		default:
			reply = h.net.replyGroupRing()
		}
		log = log.With().Int("members", len(targets)).Logger()
	}
	h.mu.Lock()
	l := h.current[login]
	refusal := h.commandRefusal(*portal, l, s, settingErr, readAt, true)
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	if refusal.kind == "" {
		h.room(room).call = c
		l.wg.Add(1)
	}
	h.mu.Unlock()
	if l != nil {
		log = log.With().Str("peer_jid", l.sess.LogPeer(ctx, portal.Peer)).Logger()
	}
	if refusal.kind != "" {
		return refuse(refusal)
	}
	msg := "call command: ringing you, then calling the contact on " + h.net.Name
	if portal.Group {
		log = log.With().Stringer("people_video_mode", people).Logger()
		msg = "call command: ringing you, then calling the group on " + h.net.Name
	}
	log.Info().Stringer("setting", s).Stringer("video_mode", mode).Msg(msg)
	go h.runOutbound(l, *portal, c, nil, targets, mode, people, log)
	return reply
}

// commandRoom is room as a portal and its login for command, which sender sent there, or why
// they may not use it there.
func (h *Hub) commandRoom(ctx context.Context, room id.RoomID, sender id.UserID, command string, log zerolog.Logger) (
	*Room, LoginKey, notice) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	portal, login, err := h.d.Resolver.Outbound(ctx, room, sender)
	// D65 first, once, for every group portal: an unlisted user is not told that the portal
	// is shared or has no login of theirs. In a group portal the Resolver's Owner is the
	// sender (D60), so the check is keyed by the sender.
	group := errors.Is(err, ErrSharedPortal) || errors.Is(err, ErrNoLogin) ||
		(err == nil && portal != nil && portal.Group)
	refused := notice{}
	switch {
	case group && !h.cfg.groupCalls(sender):
		refused = replyGroupsOff
	case errors.Is(err, ErrSharedPortal):
		refused = replyShared
	case errors.Is(err, ErrNoLogin):
		refused = h.net.replyNoLogin(h.d.CommandPrefix, command)
	case err != nil:
		log.Warn().Err(err).Msg("looking up the portal failed")
		refused = h.net.replyNotPortal(h.d.CommandPrefix, command)
	case portal == nil:
		refused = h.net.replyNotPortal(h.d.CommandPrefix, command)
	case sender != portal.Owner:
		refused = h.net.replyNotOwner()
	}
	return portal, login, refused
}

// commandRefusal is why `!wa call` in room on l is refused: a call already in the room
// (replyInCall, checked before outboundRefusal, which takes the gate when it admits); in
// a group portal a membership of one of the room's callers that the hub got since
// (D50's check again at the admission: one that came during or after groupTargets' state
// read; zero since: none); then callRefusal's reasons, and with admit the gate
// (outboundRefusal). h.mu must be held.
func (h *Hub) commandRefusal(room Room, l *login, s callSetting, settingErr error, since time.Time,
	admit bool) notice {
	switch rs := h.rooms[room.ID]; {
	case rs != nil && rs.call != nil:
		return h.net.replyInCall()
	case !since.IsZero() && h.callerJoined(room, since):
		return h.net.replyInElementCall(h.d.CommandPrefix)
	case admit:
		return h.outboundRefusal(room, l, s, settingErr, false)
	}
	return h.callRefusal(room, l, s, settingErr, false)
}

// callerJoined reports whether the hub got an active membership of one of room's callers
// at or after since that is still the newest for its state key. h.mu must be held.
func (h *Hub) callerJoined(room Room, since time.Time) bool {
	callers := room.callers()
	if callers == nil {
		return false
	}
	for _, m := range h.members[room.ID] {
		if m.active && callers(m.sender) && !m.at.Before(since) {
			return true
		}
	}
	return false
}

// callerLeft reports whether a membership of one of the group portal room's callers ended
// after since, while no call of ours ran there. h.mu must be held.
func (h *Hub) callerLeft(room Room, since time.Time) bool {
	callers := room.callers()
	for _, m := range h.members[room.ID] {
		if m.left.After(since) && callers(m.sender) {
			return true
		}
	}
	return false
}

// groupTargets are the checks of a call from Matrix in the group portal room that ask the network or the
// homeserver, after the local ones (D65's list, then commandRefusal's or the trigger's: the room's
// call, a late answer, the setting, the login on l connected, the sweep); none of them
// may ring: the members a call would ring (one roster read; D51's bounds, and D65's
// multi for a group call, GroupSession.IsGroupCall), then D50: none of the room's callers in its Element call
// (one state read), whose membership would answer the ring at once; own is the state key of
// the membership that started the call instead, "" for the command: another device of yours
// or another user there means that this one only joins it. It returns the
// members and when the state read began (the admission refuses a caller's membership the
// hub got since), or the refusal.
func (h *Hub) groupTargets(ctx context.Context, room Room, l *login, own string, log zerolog.Logger) ([]string, time.Time,
	notice) {
	sess, ok := l.sess.(GroupSession)
	if !ok { // the glue gave a group portal for a network without group calls
		return nil, time.Time{}, h.net.replyNotPortal(h.d.CommandPrefix, CallCommandName)
	}
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	targets, err := sess.GroupCallTargets(rctx, room.Peer)
	cancel()
	if err != nil {
		log.Warn().Err(err).Msg("reading the group's members failed") // masked by the session
		return nil, time.Time{}, h.net.replyRoster()
	}
	switch n := len(targets); {
	case n == 0:
		return nil, time.Time{}, h.net.replyNoMembers()
	case n > sess.MaxGroupTargets():
		return nil, time.Time{}, h.net.replyTooLarge(n, sess.MaxGroupTargets())
	case sess.IsGroupCall(targets) && !h.cfg.GroupCalls.Multi: // DialGroup's split (D51)
		return nil, time.Time{}, replyMultiOff
	}
	switch in, others, readAt, err := h.usersInCall(ctx, room, own, log); {
	case err != nil:
		return nil, time.Time{}, replyCallState
	case in:
		return nil, time.Time{}, h.net.replyInElementCall(h.d.CommandPrefix)
	case others && own != "":
		return nil, time.Time{}, h.net.noticeJoinedOthers(h.d.CommandPrefix)
	default:
		return targets, readAt, notice{}
	}
}

// usersInCall reports whether one of the group portal room's callers is in its Element call
// other than with the membership own (D50; one state read, begun at readAt): before a ring of
// ours, which their membership would answer at once; and whether others are, the bridge's
// bot and ghosts left out. It logs a failed read.
func (h *Hub) usersInCall(ctx context.Context, room Room, own string, log zerolog.Logger) (caller, others bool,
	readAt time.Time, err error) {
	readAt = time.Now()
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	present, err := rtc.CallMembers(ctx, h.d.NewClient(h.d.Bot), room.ID, readAt)
	if err != nil {
		log.Warn().Err(logid.MaskError(err)).Msg("reading the room's call memberships failed")
		return false, false, readAt, err
	}
	callers := room.callers()
	for key, m := range present {
		switch {
		case key == own || !m.Active:
		case callers(m.Sender):
			caller = true
		case m.Sender != h.d.Bot && m.Identity != string(m.Sender)+":"+string(h.net.GhostDevice):
			others = true
		}
	}
	return caller, others, readAt, nil
}
