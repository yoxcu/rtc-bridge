package portal

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/guard"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/matrix/rtc"
)

// errUnknownDevice is Synapse's answer to a request as a device that does not exist
// (someone deleted it): the device is created again.
var errUnknownDevice = mautrix.RespError{ErrCode: "M_UNKNOWN_DEVICE"}

// callClient is a fresh client for user acting as its call device. The device is created
// once per process (each creation notifies the user's device list), and again after it
// went missing (forgetDevice).
func (h *Hub) callClient(ctx context.Context, user id.UserID, device id.DeviceID) (*mautrix.Client, error) {
	cli := h.d.NewClient(user)
	h.mu.Lock()
	exists := h.devices[user]
	h.mu.Unlock()
	if exists {
		cli.DeviceID, cli.SetAppServiceDeviceID = device, true
		return cli, nil
	}
	dctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if err := cli.CreateDeviceMSC4190(dctx, device, h.net.deviceName()); err != nil {
		return nil, fmt.Errorf("create the call device %s: %w", device, err)
	}
	h.mu.Lock()
	h.devices[user] = true
	h.mu.Unlock()
	h.log.Info().Str("user", logid.Mask(string(user))).Str("device_id", string(device)).Msg("call device ready")
	return cli, nil
}

// forgetDevice makes the next callClient for user create its device again.
func (h *Hub) forgetDevice(user id.UserID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.devices, user)
}

// joinCall joins room's call as user's call device, marked for the startup sweep from
// before the join; the caller unmarks it once the call is hung up.
// The call is the core's own, so its optional interfaces (bridge.VideoSource,
// bridge.VideoTarget) stay visible to bridge.Connect (m7-plan D37). A join refused for
// an unknown device creates the device and joins once more.
func (h *Hub) joinCall(ctx context.Context, l *login, room id.RoomID, user id.UserID, device id.DeviceID,
	o joinOptions, log zerolog.Logger) (call bridge.MatrixCall, unmark func(), err error) {
	unmark = h.mark(l, marker{Room: room, User: user, Device: device})
	for retried := false; ; retried = true {
		cli, err := h.callClient(ctx, user, device)
		if err != nil {
			unmark()
			return nil, nil, err
		}
		call, err := h.join(ctx, cli, room, o, log)
		if err == nil {
			return call, unmark, nil
		}
		if retried || !errors.Is(err, errUnknownDevice) {
			// A membership that went out nevertheless is taken back by rtc.Join, or cleared by
			// its delayed leave.
			unmark()
			return nil, nil, err
		}
		log.Warn().Str("user", logid.Mask(string(user))).Msg("the call device is gone; creating it again")
		h.forgetDevice(user)
	}
}

// ensurePowerLevels gives the portal room its levels (Room.levels), as the bot, if it has
// stricter ones: in a DM portal callLevels, the same entries PowerLevels adds to new
// portals (a portal from before the fork, never resynced), and only if you or the ghost
// are below what the portal asks (SD75: a bridge that gives both enough leaves the event
// alone); in a group portal groupLevels, which stay there for good (m8-plan D57). It
// keeps every other key of the event.
func (h *Hub) ensurePowerLevels(ctx context.Context, room Room, log zerolog.Logger) error {
	cli := h.d.NewClient(h.d.Bot)
	var content map[string]any
	if err := cli.StateEvent(ctx, room.ID, event.StatePowerLevels, "", &content); err != nil {
		return fmt.Errorf("read the power levels: %w", err)
	}
	raw, err := json.Marshal(content)
	if err != nil {
		return err
	}
	pl := &event.PowerLevelsEventContent{}
	if err := json.Unmarshal(raw, pl); err != nil {
		return fmt.Errorf("parse the power levels: %w", err)
	}
	events, _ := content["events"].(map[string]any)
	if events == nil {
		events = map[string]any{}
	}
	var fixed []string
	for t, level := range room.levels() {
		enough := level
		if !room.Group {
			enough = max(level, min(pl.GetUserLevel(room.Owner), pl.GetUserLevel(room.Ghost)))
		}
		if pl.GetEventLevel(t) > enough {
			events[t.Type] = level
			fixed = append(fixed, t.Type)
		}
	}
	if len(fixed) == 0 {
		return nil
	}
	content["events"] = events
	if _, err := cli.SendStateEvent(ctx, room.ID, event.StatePowerLevels, "", content); err != nil {
		return fmt.Errorf("send the power levels: %w", err)
	}
	slices.Sort(fixed)
	log.Info().Strs("events", fixed).Msg("allowed calls in the portal (power levels)")
	return nil
}

// botNotice posts n in room as the bot, best effort.
func (h *Hub) botNotice(ctx context.Context, room id.RoomID, n notice, log zerolog.Logger) {
	defer guard.Recover(log, nil)
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if err := bridge.SendNotice(ctx, h.d.NewClient(h.d.Bot), room, n.text); err != nil {
		log.Warn().Err(err).Str("notice", n.kind).Msg("posting the bot's notice failed")
	}
}

// marker is one membership a call identity holds, in the login's KV list, so that the
// next run's sweep can clear it if this run dies before the leave. ID tells apart
// entries with the same room, user and device (an old generation's late teardown and a
// new call), so each removal takes exactly its own.
type marker struct {
	Room   id.RoomID   `json:"room"`
	User   id.UserID   `json:"user"`
	Device id.DeviceID `json:"device"`
	ID     string      `json:"id"`
}

// mark adds m to l's markers and returns its removal. A failing KV store only costs the
// sweep: the delayed leave still clears the membership within rtc.DelayedLeave.
func (h *Hub) mark(l *login, m marker) (unmark func()) {
	var b [8]byte
	_, _ = rand.Read(b[:])
	m.ID = hex.EncodeToString(b[:])
	if err := h.updateMarkers(l.login, func(ms []marker) []marker { return append(ms, m) }); err != nil {
		l.log.Warn().Err(err).Msg("recording the call membership for the startup sweep failed")
	}
	return func() { h.unmark(l, m.ID) }
}

func (h *Hub) unmark(l *login, markerID string) {
	err := h.updateMarkers(l.login, func(ms []marker) []marker {
		return slices.DeleteFunc(ms, func(m marker) bool { return m.ID == markerID })
	})
	if err != nil {
		l.log.Warn().Err(err).Msg("removing the call membership's sweep record failed; the next start clears it")
	}
}

// markers reads login's markers.
func (h *Hub) markers(ctx context.Context, login LoginKey) ([]marker, error) {
	raw, err := h.d.KV.Get(ctx, h.net.markersKey(login))
	if err != nil || raw == "" {
		return nil, err
	}
	var ms []marker
	if err := json.Unmarshal([]byte(raw), &ms); err != nil {
		return nil, fmt.Errorf("parse the sweep record: %w", err) // not its key: that holds the login ID
	}
	return ms, nil
}

// updateMarkers replaces login's markers with f of them, under kvMu: the ghost's call
// and the bot's pulse share the key.
func (h *Hub) updateMarkers(login LoginKey, f func([]marker) []marker) error {
	h.kvMu.Lock()
	defer h.kvMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	ms, err := h.markers(ctx, login)
	if err != nil {
		return err
	}
	ms = f(ms)
	key := h.net.markersKey(login)
	if len(ms) == 0 {
		return h.d.KV.Delete(ctx, key)
	}
	raw, err := json.Marshal(ms)
	if err != nil {
		return err
	}
	return h.d.KV.Set(ctx, key, string(raw))
}

// clearMembership empties m's call.member as its user if it is not empty yet.
func (h *Hub) clearMembership(ctx context.Context, m marker) (cleared bool, err error) {
	cli := h.d.NewClient(m.User)
	var create event.CreateEventContent
	if err := cli.StateEvent(ctx, m.Room, event.StateCreate, "", &create); err != nil {
		return false, fmt.Errorf("read the room version: %w", err)
	}
	version := string(create.RoomVersion)
	if version == "" {
		version = "1"
	}
	key := rtc.StateKey(m.User, m.Device, version)
	var content map[string]any
	err = cli.StateEvent(ctx, m.Room, rtc.CallMemberEventType, key, &content)
	switch {
	case errors.Is(err, mautrix.MNotFound):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("read the call membership: %w", err)
	case len(content) == 0:
		return false, nil
	}
	if _, err := cli.SendStateEvent(ctx, m.Room, rtc.CallMemberEventType, key, map[string]any{}); err != nil {
		return false, fmt.Errorf("leave the call: %w", err)
	}
	return true, nil
}
