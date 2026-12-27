package portal

import (
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
)

// Network is the network a Hub bridges: a constant of its code (pkg/waportal has
// WhatsApp's). The hub's texts and log lines take its Name (SD77).
type Network struct {
	bridge.Network
	// GhostDevice is the MSC4190 device of every contact ghost: its call identity is
	// (ghost, GhostDevice), so its call.member state key is the same on every call.
	GhostDevice id.DeviceID
	// BotDevice is the bridge bot's device, for the ring-recipient pulse and as a group
	// portal's call identity.
	BotDevice id.DeviceID
	// KVPrefix starts the hub's keys in the bridge DB (markersKey, settingKey). Never
	// change it: the settings and the memberships to sweep would be lost.
	KVPrefix string
	// Groups: group portals can be called too, so the texts mention them; every Session is
	// a GroupSession then.
	Groups bool
}

// deviceName is both devices' display name in the users' session lists.
func (n Network) deviceName() string { return n.Name + " calls" }

// markersKey is the KV key of a login's membership markers.
func (n Network) markersKey(login LoginKey) string { return n.KVPrefix + ":" + string(login) }

// settingKey is the KV key of a user's call setting; it never meets a markersKey.
func (n Network) settingKey(user id.UserID) string { return n.KVPrefix + "_setting:" + string(user) }
