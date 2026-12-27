package portal

import (
	"context"
	"regexp"
	"slices"
	"strings"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// RingCommandName, RingCommandArgs and Network.RingCommandHelp are the bot command `ring`'s,
// registered as `call`'s are, but only for a network with Groups (D78).
const (
	RingCommandName = "ring"
	RingCommandArgs = "[_name_]"
)

func (n Network) RingCommandHelp() string {
	return "During a " + n.Name + " group call: ring someone again who is not in it. Without a name: the only one, or a list."
}

// MemberRinger is a group call's leg that can ring one of its people again.
type MemberRinger interface {
	// Members are the people of the running call, us left out, as Resolver.Member takes them:
	// who is in it and who is not. Nobody unless the call runs, with us and someone else in it.
	Members() (in, out []string)
	// RingMember rings person, one of those who are out, once. Its error names nobody.
	RingMember(ctx context.Context, person string) error
}

// setRinger keeps leg, call c's, for RingCommand.
func (h *Hub) setRinger(c *activeCall, leg any) {
	r, _ := leg.(MemberRinger)
	h.mu.Lock()
	defer h.mu.Unlock()
	c.ringer = r
}

// RingCommand's replies. Those with names are Markdown, as Command's, with the names escaped.

func (n Network) replyNoGroupCall() notice {
	return notice{"no_group_call", "No " + n.Name + " group call is running here that you are in and someone has answered."}
}

func (n Network) replyAllIn() notice {
	return notice{"all_in", "Everyone in this " + n.Name + " call is connected: there is nobody to ring."}
}

func (n Network) replyWhom(prefix string, names []string) notice {
	return notice{"whom", "Ring whom? " + n.ringHow(prefix, names)}
}

func (n Network) replyUnknownName(prefix string, names []string) notice {
	if len(names) == 0 {
		return notice{"unknown_name", "Nobody in this call has that name. " + n.replyAllIn().text}
	}
	return notice{"unknown_name", "Nobody in this call has that name. " + n.ringHow(prefix, names)}
}

func (n Network) replyAmbiguousName(names []string) notice {
	return notice{"ambiguous_name", "That name fits more than one person in this call: " + listNames(names) + "."}
}

func (n Network) replyConnected(name string) notice {
	return notice{"connected", escapeMarkdown(name) + " is in the call already."}
}

func (n Network) replyRingFailed(name string) notice {
	return notice{"ring_failed", "Ringing " + escapeMarkdown(name) + " on " + n.Name + " failed."}
}

func (n Network) replyRinging(name string) string {
	return "Ringing " + escapeMarkdown(name) + " on " + n.Name + " again."
}

func (n Network) ringHow(prefix string, names []string) string {
	return "Send `" + prefix + " " + RingCommandName + "` and a name: " + listNames(names) + "."
}

func listNames(names []string) string {
	list := make([]string, len(names))
	for i, name := range names {
		list[i] = escapeMarkdown(name)
	}
	return strings.Join(list, ", ")
}

var punctuation = regexp.MustCompile("[!-/:-@[-`{-~]")

// escapeMarkdown makes Markdown show s as it is: a person chooses their own name.
func escapeMarkdown(s string) string { return punctuation.ReplaceAllString(s, `\$0`) }

// callMember is someone in a group call, by the name the room shows.
type callMember struct {
	person, name string
	in           bool
}

// RingCommand runs the bot command `ring` that sender sent in room and returns the reply: it
// rings one person again who is in the roster of the room's running group call and not
// connected. args are their name, or a part of it that fits nobody else in the call. Who may
// is `call`'s rule (commandRoom). One command sends one ring.
func (h *Hub) RingCommand(ctx context.Context, room id.RoomID, sender id.UserID, args []string) string {
	if h == nil {
		return ""
	}
	log := h.log.With().Stringer("room_id", room).Str("sender", logid.Mask(string(sender))).Logger()
	refuse := func(n notice) string {
		log.Info().Str("why", n.kind).Msg("ring command refused")
		return n.text
	}
	portal, login, refused := h.commandRoom(ctx, room, sender, RingCommandName, log)
	switch {
	case refused.kind != "":
		return refuse(refused)
	case !portal.Group:
		return refuse(h.net.replyNotPortal(h.d.CommandPrefix, RingCommandName))
	}
	h.mu.Lock()
	l := h.current[login]
	var ringer MemberRinger
	if rs := h.rooms[room]; rs != nil && rs.call != nil {
		ringer = rs.call.ringer
	}
	h.mu.Unlock()
	if l == nil || ringer == nil {
		return refuse(h.net.replyNoGroupCall())
	}
	in, out := ringer.Members()
	if len(in) == 0 {
		return refuse(h.net.replyNoGroupCall())
	}
	members := func(people []string, in bool) (list []callMember) {
		for _, p := range people {
			list = append(list, callMember{p, h.memberName(ctx, l, room, p), in})
		}
		return list
	}
	away := members(out, false)
	found := away
	if len(args) > 0 {
		found = named(append(members(in, true), away...), strings.Join(args, " "))
	}
	switch {
	case len(found) == 1 && found[0].in:
		return refuse(h.net.replyConnected(found[0].name))
	case len(found) == 1:
	case len(args) > 0 && len(found) == 0:
		return refuse(h.net.replyUnknownName(h.d.CommandPrefix, names(away)))
	case len(args) > 0:
		return refuse(h.net.replyAmbiguousName(names(found)))
	case len(found) == 0:
		return refuse(h.net.replyAllIn())
	default:
		return refuse(h.net.replyWhom(h.d.CommandPrefix, names(found)))
	}
	log = log.With().Int("in_call", len(in)).Int("not_in_call", len(out)).Logger()
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if err := ringer.RingMember(rctx, found[0].person); err != nil {
		log.Warn().Err(err).Msg("ringing a member of the group call failed")
		return refuse(h.net.replyRingFailed(found[0].name))
	}
	log.Info().Msg("ring command: ringing a member of the group call again")
	return h.net.replyRinging(found[0].name)
}

// memberName is person's name as room shows it: their ghost's there, else the network's label.
func (h *Hub) memberName(ctx context.Context, l *login, room id.RoomID, person string) string {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if ghost, err := h.d.Resolver.Member(ctx, l.login, room, person); err == nil {
		var member event.MemberEventContent
		if err = h.d.NewClient(h.d.Bot).StateEvent(ctx, room, event.StateMember, string(ghost), &member); err == nil &&
			member.Displayname != "" {
			return member.Displayname
		}
	}
	return l.sess.Label(ctx, person)
}

// named are those of members whom name names, in upper or lower case: by the whole name, or
// else by a part of it.
func named(members []callMember, name string) []callMember {
	fold := func(s string) string { return strings.ToLower(strings.Join(strings.Fields(s), " ")) }
	name = fold(name)
	var whole, part []callMember
	for _, m := range members {
		switch have := fold(m.name); {
		case have == name:
			whole = append(whole, m)
		case strings.Contains(have, name):
			part = append(part, m)
		}
	}
	if len(whole) > 0 {
		return whole
	}
	return part
}

// names are members' names, sorted.
func names(members []callMember) []string {
	list := make([]string, len(members))
	for i, m := range members {
		list[i] = m.name
	}
	slices.Sort(list)
	return list
}
