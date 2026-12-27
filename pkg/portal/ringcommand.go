package portal

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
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
	return "During a " + n.Name + " group call: ring again who is not in it. Without a name: everyone. " +
		"With one: that person; a part of the name is enough, and a small typing error does no harm."
}

// MemberRinger is a group call's leg that can ring one of its people again.
type MemberRinger interface {
	// Members are the people of the running call, us left out, as Resolver.Member takes them:
	// who is in it, who is not but whose phone rings right now, and who else is not. Nobody
	// unless the call runs, with us and someone else in it.
	Members() (in, ringing, out []string)
	// RingMember rings person, one of those who are not in it, once. Its error names nobody.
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

// replyAllRinging refuses to ring everyone while everybody who is not in the call is being rung.
func (n Network) replyAllRinging(prefix string, names []string) notice {
	return notice{"all_ringing", "Everyone who is not in this " + n.Name + " call is being rung right now. " +
		n.ringHow(prefix, names)}
}

func (n Network) replyUnknownName(prefix string, names []string) notice {
	if len(names) == 0 {
		return notice{"unknown_name", "Nobody in this call has that name. " + n.replyAllIn().text}
	}
	return notice{"unknown_name", "Nobody in this call has that name. " + n.ringHow(prefix, names)}
}

func (n Network) replyAmbiguousName(names []string) notice {
	return notice{"ambiguous_name", "That name fits more than one person in this call, so nobody was rung: " + listNames(names) + "."}
}

func (n Network) replyConnected(name string) notice {
	return notice{"connected", escapeMarkdown(name) + " is in the call already."}
}

// replyRung is who is rung, whose ring failed, and who was left out because their phone rings
// already; at least one of the first two.
func (n Network) replyRung(rung, failed, ringing []string) string {
	var parts []string
	if len(rung) > 0 {
		parts = append(parts, "Ringing "+listNames(rung)+" on "+n.Name+" again.")
	}
	if len(failed) > 0 {
		parts = append(parts, "Ringing "+listNames(failed)+" on "+n.Name+" failed.")
	}
	if len(ringing) > 0 {
		parts = append(parts, "Being rung already: "+listNames(ringing)+".")
	}
	return strings.Join(parts, " ")
}

func (n Network) ringHow(prefix string, names []string) string {
	return "To ring one person, send `" + prefix + " " + RingCommandName + "` and a name: " + listNames(names) + "."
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
// rings people again who are in the roster of the room's running group call and not
// connected. args are the name of one, which named finds among everyone in the roster; without
// it all are rung whose phone does not ring at the moment. Who may is `call`'s rule
// (commandRoom). One command rings each person at most once.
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
	in, ringing, out := ringer.Members()
	if len(in) == 0 {
		return refuse(h.net.replyNoGroupCall())
	}
	members := func(people []string, in bool) (list []callMember) {
		for _, p := range people {
			list = append(list, callMember{p, h.memberName(ctx, l, room, p), in})
		}
		return list
	}
	all := slices.Concat(members(in, true), members(ringing, false), members(out, false))
	away := all[len(in):]
	rung, left := all[len(in)+len(ringing):], all[len(in):len(in)+len(ringing)]
	if len(args) > 0 {
		rung, left = named(all, strings.Join(args, " ")), nil
	}
	switch {
	case len(args) > 0 && len(rung) == 0:
		return refuse(h.net.replyUnknownName(h.d.CommandPrefix, names(away)))
	case len(args) > 0 && len(rung) > 1:
		return refuse(h.net.replyAmbiguousName(names(rung)))
	case len(args) > 0 && rung[0].in:
		return refuse(h.net.replyConnected(rung[0].name))
	case len(away) == 0:
		return refuse(h.net.replyAllIn())
	case len(rung) == 0:
		return refuse(h.net.replyAllRinging(h.d.CommandPrefix, names(away)))
	}
	// One after the other, and all within one request's time: whoever is not reached by then
	// counts as failed.
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	var done, failed []callMember
	for _, m := range rung {
		if err := ringer.RingMember(rctx, m.person); err != nil {
			log.Warn().Err(err).Msg("ringing a member of the group call failed")
			failed = append(failed, m)
			continue
		}
		done = append(done, m)
	}
	log.Info().Bool("everyone", len(args) == 0).Int("rung", len(done)).Int("failed", len(failed)).Int("in_call", len(in)).
		Int("ringing", len(ringing)).Int("not_in_call", len(out)).Msg("ring command: ringing members of the group call again")
	return h.net.replyRung(names(done), names(failed), names(left))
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

// named are those of members whom name names. Names are compared without case, accents,
// punctuation and what stands in brackets at their end (nameKey, bracketed). The first of these
// rules that anyone meets decides, for everyone who meets it:
//
//  1. the same name, what stands in brackets included ("ann wa" is "Ann (WA)");
//  2. the same name;
//  3. a part: each word of name is part of a word of theirs;
//  4. a typing error: each word of name is, or is close to (typo), a word of theirs or a part.
func named(members []callMember, name string) []callMember {
	whole, short := nameKey(name), nameKey(bracketed.ReplaceAllString(name, ""))
	each := func(have string, is func(word, have string) bool) bool {
		words := strings.Fields(short)
		return len(words) > 0 && !slices.ContainsFunc(words, func(w string) bool {
			return !slices.ContainsFunc(strings.Fields(have), func(h string) bool { return is(w, h) })
		})
	}
	part := func(word, have string) bool { return strings.Contains(have, word) }
	for _, fits := range []func(whole, short string) bool{
		func(w, _ string) bool { return w == whole },
		func(_, s string) bool { return s == short && s != "" },
		func(_, s string) bool { return each(s, part) },
		func(_, s string) bool {
			return each(s, func(word, have string) bool { return part(word, have) || typo(word, have) })
		},
	} {
		var found []callMember
		for _, m := range members {
			if fits(nameKey(m.name), nameKey(bracketed.ReplaceAllString(m.name, ""))) {
				found = append(found, m)
			}
		}
		if len(found) > 0 {
			return found
		}
	}
	return nil
}

// bracketed is what a bridge appends to a name, "(WA)", or the number that Session.Label does.
var bracketed = regexp.MustCompile(`\s*\([^()]*\)\s*$`)

// letters are those that Unicode does not take apart into a plain one and an accent.
var letters = strings.NewReplacer("ß", "ss", "æ", "ae", "œ", "oe", "ø", "o", "ł", "l", "đ", "d", "ı", "i")

// nameKey is s in lower case without accents, its words separated by one space each;
// punctuation separates words too. Symbols such as emojis stay.
func nameKey(s string) string {
	s = strings.Map(func(r rune) rune {
		switch {
		case unicode.In(r, unicode.Mn, unicode.Cf):
			return -1
		case unicode.IsPunct(r), r < unicode.MaxASCII && !unicode.IsLetter(r) && !unicode.IsDigit(r):
			return ' '
		}
		return r
	}, norm.NFKD.String(strings.ToLower(s)))
	return letters.Replace(strings.Join(strings.Fields(s), " "))
}

// typo reports whether word is have but for a typing error: one letter missing, too many,
// wrong, or two swapped; in a word of 8 letters and more two such errors, in one of less than
// 4 none.
func typo(word, have string) bool {
	a, b := []rune(word), []rune(have)
	most := 0
	switch {
	case len(a) >= 8:
		most = 2
	case len(a) >= 4:
		most = 1
	}
	return edits(a, b) <= most
}

// edits is how many such errors turn a into b (the optimal string alignment distance).
func edits(a, b []rune) int {
	d := make([][]int, len(a)+1)
	for i := range d {
		d[i] = make([]int, len(b)+1)
		for j := range d[i] {
			switch {
			case i == 0:
				d[i][j] = j
				continue
			case j == 0:
				d[i][j] = i
				continue
			}
			wrong := 1
			if a[i-1] == b[j-1] {
				wrong = 0
			}
			d[i][j] = min(d[i-1][j]+1, d[i][j-1]+1, d[i-1][j-1]+wrong)
			if i > 1 && j > 1 && a[i-1] == b[j-2] && a[i-2] == b[j-1] {
				d[i][j] = min(d[i][j], d[i-2][j-2]+1)
			}
		}
	}
	return d[len(a)][len(b)]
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
