package portal

import (
	"slices"
	"time"

	up "go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/id"
)

// Config is the network.calls section of the bridge's config (m5-plan §2, m8-plan D65). A
// network's example config shows the keys that do something there.
type Config struct {
	// Enabled bridges 1:1 voice and video calls; false is upstream behaviour (New returns nil).
	Enabled bool `yaml:"enabled"`
	// RingRecipientWorkaround switches on both halves of the Element Call ring-recipient
	// workaround: (b) the bot's pulse at the accept, (a) the bot's decline when the
	// contact does not answer (m5-plan §4.5).
	RingRecipientWorkaround bool `yaml:"ring_recipient_workaround"`
	// RingRecipientPulse is how long the bot stays in the call, from Synapse's answer to
	// its join; 0 = DefaultRingRecipientPulse.
	RingRecipientPulse time.Duration `yaml:"ring_recipient_pulse"`
	// HoldPauseMedia pauses what the contact gets while your connection is lost in an
	// answered call (D75), so that their phone shows a lost connection; false = they hear
	// silence. The call goes on, and is held for you, either way.
	HoldPauseMedia bool `yaml:"hold_pause_media"`
	// GroupCalls switches on group calls in group portals (m8-plan D65).
	GroupCalls GroupCalls `yaml:"group_calls"`
}

// GroupCalls is who has group calls in their group portals, and how far (m8-plan
// D65): the call button and `call` there (D83), the ring of a call that someone else starts
// (D76) and the call power levels.
type GroupCalls struct {
	// Users are the Matrix users whose logins may; empty = none, and group portals behave
	// as without calls.
	Users []id.UserID `yaml:"users"`
	// Multi allows groups with 2 to 31 other members too (a group call), and the
	// calls others start in a group; false = only groups with one other member, called 1:1
	// (D51), whose calls ring in the contact's chat.
	Multi bool `yaml:"multi"`
	// Video allows video to the groups Users and Multi allow: the call button's call and
	// `call video` are video calls with your camera (m8b-plan 4.1), as are those that others
	// start as one (D84), and the members' cameras on their tiles in every group
	// call (4.2); false = group calls are voice calls.
	Video bool `yaml:"video"`
}

// DefaultRingRecipientPulse is ExampleRingRecipient's ring_recipient_pulse (a test keeps the two
// equal): probe 3 held 3 s, 1.5 s is the start of the tuning (m5-plan §8 O1).
const DefaultRingRecipientPulse = 1500 * time.Millisecond

// ExampleRingRecipient are the ring-recipient keys of a bridge's example calls block, which
// is its network's (waportal.ExampleConfig): the two keys every network has.
const ExampleRingRecipient = `    # Element Call (all versions up to main 6793a4b) may treat the bridge bot as the person being called and hang up
    # an outgoing call after 90 s. With this on, the bot joins the call briefly when the contact answers, and
    # declines for you when the contact does not. Turn it off once your Element X / Element Web embed an Element Call
    # that respects io.element.functional_members.
    ring_recipient_workaround: true
    # How long the bot stays in the call, as a duration (1.5s, 2s). Measured from Synapse's answer to its join, so its
    # join and leave never reach Element X in the same sync (EC would then never see the bot and hang up at 90 s again).
    ring_recipient_pulse: 1.5s
`

// UpgradeConfig copies the calls block from an existing config into the new one; the
// fork's upgradeConfig calls it with the network section's helper. A key the example config
// lacks is not copied.
func UpgradeConfig(h up.Helper) {
	h.Copy(up.Bool, "calls", "enabled")
	h.Copy(up.Bool, "calls", "ring_recipient_workaround")
	// A duration string only: yaml.v3 refuses an integer for a time.Duration, so one is
	// dropped (the base's value stays) instead of stopping the bridge at startup.
	h.Copy(up.Str, "calls", "ring_recipient_pulse")
	h.Copy(up.Bool, "calls", "hold_pause_media")
	h.Copy(up.List, "calls", "group_calls", "users")
	h.Copy(up.Bool, "calls", "group_calls", "multi")
	h.Copy(up.Bool, "calls", "group_calls", "video")
	if h.GetBaseNode("calls") != nil { // the blank line above the block; yaml drops it otherwise
		h.AddSpaceBeforeComment("calls")
	}
}

// groupCalls reports whether user's logins may use group calls (D65).
func (c Config) groupCalls(user id.UserID) bool { return slices.Contains(c.GroupCalls.Users, user) }

// pulse is the configured pulse, defaulted.
func (c Config) pulse() time.Duration {
	if c.RingRecipientPulse <= 0 {
		return DefaultRingRecipientPulse
	}
	return c.RingRecipientPulse
}
