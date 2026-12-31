package waportal

import "github.com/yoxcu/rtc-bridge/pkg/portal"

// ExampleConfig is the calls block of the network section, which the fork appends to
// mautrix-whatsapp's example config: the upgrader (portal.UpgradeConfig) keeps only the
// keys present there. A Go constant, not a .yaml file: mautrix-whatsapp's .gitignore
// ignores *.yaml.
const ExampleConfig = `
# Bridge 1:1 WhatsApp voice and video calls to Element Call (MatrixRTC) in DM portals. Needs unencrypted portals,
# Synapse with MSC4140 (max_event_delay_duration) and MSC4143 rtc/transports, and a LiveKit + lk-jwt focus.
# false = upstream behaviour: no call handling on the WhatsApp connection, no power-level changes.
calls:
    enabled: false
` + portal.ExampleRingRecipient + `    # When your connection is lost during a call, the call is held until you are back, at most until 30 s after Matrix
    # noticed (about 45 s after the loss). true = from 2 s after the loss the contact gets no audio and video, their
    # phone shows "Reconnecting" and hangs up by itself about 33 s after the loss; false = they hear silence.
    hold_pause_media: true
    # WhatsApp group calls from group portals: Element's call button in a group portal calls the group on WhatsApp;
    # "!wa call" rings you there first, and your answer calls the group as a voice call. With multi, a call that
    # someone else starts in the group rings you there too; while it rings (up to 90 s), another incoming call rings on
    # your phone only. If you hang up and the others go on, the room keeps showing the call: joining it there takes you
    # back in and rings nobody. Not in group portals shared with another Matrix user's login or with a relay.
    group_calls:
        # The Matrix users whose logins have group calls, e.g. ["@you:example.com"]. Empty = nobody: group
        # portals stay as they are. The bridge allows call memberships and call declines in their group portals for
        # good (power levels), which enables Element's call buttons: in a new portal at once, in an older one at its
        # next sync ("!wa sync group" in it does it now) or first call.
        users: []
        # false = only groups with one other member, called 1:1. true = groups with up to 31 other members too:
        # the call button and "!wa call" ring every member's phone, and calls that others start ring here.
        multi: false
        # true = the call button and "!wa call video" call a group as a WhatsApp video call, with your camera, one
        # that others start as a video call is one here too, and every group call shows the members' cameras on their
        # tiles, at most 6 at once. false = all of them are voice calls, nobody's camera is shown, and
        # "!wa call video" is refused. "!wa call" never sends your camera.
        video: false
`
