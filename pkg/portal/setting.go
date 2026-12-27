package portal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
)

// callSetting is a user's choice for their calls (m6-plan D21), one value per Matrix
// account, changed with the bot command `calls` and stored in the bridge DB. It is read
// once per call, at its admission, and a running call keeps the value it was admitted with.
type callSetting int

const (
	// settingOff is upstream behaviour for the user's calls: an incoming call is left to
	// the phones (the bridge posts its own notice), a call started in a portal is not
	// dialled.
	settingOff callSetting = iota
	// settingVoice bridges every call as a voice call, in neither direction any video: no
	// camera track, no camera of ours to the contact, a video call rings as a voice
	// call (m7-plan D33).
	settingVoice
	// settingVideo is the whole of M6 and M7: a video call rings as one (D12), the
	// contact's camera shows, and the contact sees yours while it is on.
	settingVideo
)

// defaultSetting is the setting of a user who never chose one, on every network (SD73).
const defaultSetting = settingVideo

// turnOnSetting is the setting the texts name to turn calls on.
const turnOnSetting = settingVideo

// settingNames are the settings' names: the stored form, the command's arguments, and
// every text that lists them (built from it, as the default's mark is from
// defaultSetting).
var settingNames = [...]string{settingOff: "off", settingVoice: "voice", settingVideo: "video"}

// settingTexts say what each setting does, in the command's replies.
var settingTexts = [...]string{
	settingOff: "Calls are not bridged: they ring only on your phone, and you cannot call from Matrix.",
	settingVoice: "Calls ring in Matrix as voice calls, video calls included (you don't see the contact's camera, " +
		"and they don't see yours).",
	settingVideo: "Calls ring in Matrix; a video call rings as one, shows the contact's camera, and the contact " +
		"sees yours while it is on.",
}

// CommandName, CommandArgs and Network.CommandHelp are the bot command's (bridgev2's
// commands.FullHandler Name and HelpMeta Args, Description), registered by the glue. The
// last two are built from settingNames and defaultSetting.
const CommandName = "calls"

var CommandArgs = "[" + strings.Join(settingNames[:], "/") + "]"

func (n Network) CommandHelp() string {
	return "Show or change how your " + n.Name + " calls are bridged: " + listSettings(func(s callSetting) string {
		if s == defaultSetting {
			return s.String() + " (the default)"
		}
		return s.String()
	}) + "."
}

// errUnknownSetting is a stored value this version does not know (only a newer one could
// have written it). Not the value itself: it is ours, but the log rule keeps stored data out.
var errUnknownSetting = errors.New("the stored call setting is none of " + listSettings(callSetting.String))

// listSettings lists every setting, in order, as name shows it: "a, b or c".
func listSettings(name func(callSetting) string) string {
	var b strings.Builder
	for v := range settingNames {
		switch {
		case v == len(settingNames)-1:
			b.WriteString(" or ")
		case v > 0:
			b.WriteString(", ")
		}
		b.WriteString(name(callSetting(v)))
	}
	return b.String()
}

// parseSetting is the callSetting named s ("off", "voice" or "video").
func parseSetting(s string) (callSetting, bool) {
	for v, name := range settingNames {
		if s == name {
			return callSetting(v), true
		}
	}
	return 0, false
}

func (s callSetting) String() string {
	if s >= 0 && int(s) < len(settingNames) {
		return settingNames[s]
	}
	return fmt.Sprintf("callSetting(%d)", int(s))
}

// limit is m, the mode a call has with full video, as s allows it: m for video,
// bridge.VideoNone for voice (and for off, which bridges nothing). The mode itself is the
// core's to map: an incoming call passes bridge.IncomingVideo of its offer (D12), an
// outgoing one bridge.OutgoingVideo of its trigger's intent (m7-plan D32).
func (s callSetting) limit(m bridge.VideoMode) bridge.VideoMode {
	if s == settingVideo {
		return m
	}
	return bridge.VideoNone
}

// setting is user's setting: the one reader of the key. No key is defaultSetting; an
// unknown value is an error. It bounds the read itself, so callers pass a live context:
// a lookup's context is cancelled once the lookup returned, and the read would fail.
func (h *Hub) setting(ctx context.Context, user id.UserID) (callSetting, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	raw, err := h.d.KV.Get(ctx, h.net.settingKey(user))
	switch {
	case err != nil:
		return 0, err
	case raw == "":
		return defaultSetting, nil
	}
	s, ok := parseSetting(raw)
	if !ok {
		return 0, errUnknownSetting
	}
	return s, nil
}

// tellSwitched tells l's session whether its owner's calls are on: now, after every
// `calls` command (l.changed) and again after a failed read or a panic, until which the
// session keeps what it was told last. One goroutine per login, so the newest setting is told
// last.
func (h *Hub) tellSwitched(l *login, sess Switched) {
	tell := func() (again bool) {
		defer guard.Recover(l.log, func() { again = true })
		s, err := h.setting(l.ctx, l.owner)
		switch {
		case l.ctx.Err() != nil:
		case err == nil:
			sess.SetCallsOn(l, s != settingOff)
		default:
			l.log.Warn().Err(err).Msg("reading the call setting failed: the login's calls stay as they are")
			return !errors.Is(err, errUnknownSetting) // only a new `calls` helps against that
		}
		return false
	}
	for {
		var retry <-chan time.Time
		if tell() {
			retry = time.After(h.t.settingRetry)
		}
		select {
		case <-l.changed:
		case <-retry:
		case <-l.ctx.Done():
			return
		}
	}
}

// setSetting stores user's setting, also the default one: what was chosen stays chosen if
// the default ever changes.
func (h *Hub) setSetting(ctx context.Context, user id.UserID, s callSetting) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return h.d.KV.Set(ctx, h.net.settingKey(user), s.String())
}

// Command runs the bot command `calls` for user with its arguments and returns the reply
// (Markdown, for bridgev2's commands.Event.Reply): no argument shows the setting, one
// setting name (any case) changes it from the next call on, for all of their logins. The glue registers the command
// only when calls are enabled, so a nil Hub never gets it.
func (h *Hub) Command(ctx context.Context, user id.UserID, args []string) string {
	if h == nil {
		return ""
	}
	cmd := func(arg string) string { return "`" + h.d.CommandPrefix + " " + CommandName + arg + "`" }
	if len(args) == 0 {
		s, err := h.setting(ctx, user)
		if err != nil {
			h.log.Warn().Err(err).Str("user", logid.Mask(string(user))).Msg("reading the call setting failed")
			return "Failed to read your call setting: " + err.Error()
		}
		return fmt.Sprintf("Your %s calls: **%s**. %s Change it with %s.", h.net.Name, s, settingTexts[s],
			listSettings(func(v callSetting) string { return cmd(" " + v.String()) }))
	}
	s, ok := parseSetting(strings.ToLower(args[0]))
	if !ok || len(args) > 1 {
		return "Usage: " + cmd(" "+CommandArgs)
	}
	log := h.log.With().Str("user", logid.Mask(string(user))).Logger()
	was, readErr := h.setting(ctx, user) // for the log only: a broken value is overwritten
	if err := h.setSetting(ctx, user, s); err != nil {
		log.Warn().Err(err).Msg("saving the call setting failed")
		return "Failed to save your call setting: " + err.Error()
	}
	h.mu.Lock()
	for _, l := range h.current {
		if l.owner == user {
			select {
			case l.changed <- struct{}{}:
			default: // told already: the read is still to come
			}
		}
	}
	h.mu.Unlock()
	changed := log.Info().Stringer("setting", s)
	if readErr == nil {
		changed = changed.Stringer("was", was)
	}
	changed.Msg("call setting changed")
	return fmt.Sprintf("Your %s calls: **%s**, from the next call on. %s", h.net.Name, s, settingTexts[s])
}
