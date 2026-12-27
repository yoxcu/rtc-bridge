package rtc

import (
	"context"
	"errors"
	"fmt"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
)

// RejectLegacyInvite answers a legacy VoIP m.call.invite from someone else with
// m.call.reject (spec VoIP v1), so the caller's Legacy Call ends at once instead of
// ringing into nothing (D4: Element Web offers Legacy Call in 2-member rooms). Our own
// invites and other events are ignored.
func RejectLegacyInvite(ctx context.Context, cli *mautrix.Client, evt *event.Event) error {
	if evt.Type.Type != event.CallInvite.Type || evt.Sender == cli.UserID {
		return nil
	}
	var invite struct {
		CallID string `json:"call_id"`
	}
	if err := decodeContent(evt, &invite); err != nil {
		return fmt.Errorf("parse %s: %w", event.CallInvite.Type, err)
	}
	if invite.CallID == "" {
		return errors.New("m.call.invite without call_id")
	}
	// A map, not event.CallRejectEventContent: that marshals "version":1 as a number
	// (CallVersion.MarshalJSON on the pointer), and v1 wants the string "1".
	content := map[string]any{"call_id": invite.CallID, "party_id": string(cli.DeviceID), "version": "1"}
	if _, err := cli.SendMessageEvent(ctx, evt.RoomID, event.CallReject, content); err != nil {
		return fmt.Errorf("send %s: %w", event.CallReject.Type, err)
	}
	return nil
}
