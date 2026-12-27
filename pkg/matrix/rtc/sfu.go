package rtc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/id"
)

// SFU is the LiveKit server and access token lk-jwt hands out for the room.
type SFU struct{ URL, JWT string }

// GetSFU trades a fresh OpenID token for a LiveKit token (lk-jwt POST /sfu/get, the
// legacy endpoint EC 0.26 uses). hc must be a plain client, never the mautrix one: that
// one adds the Matrix access token to every request and would hand it to lk-jwt. A nil
// hc means http.DefaultClient.
func GetSFU(ctx context.Context, hc *http.Client, cli *mautrix.Client, serviceURL string, room id.RoomID) (SFU, error) {
	if cli.DeviceID == "" { // lk-jwt accepts it and silently makes the identity "@u:hs:"
		return SFU{}, errors.New("client has no device ID")
	}
	if hc == nil {
		hc = http.DefaultClient
	}
	tok, err := cli.RequestOpenIDToken(ctx)
	if err != nil {
		return SFU{}, fmt.Errorf("openid token: %w", err)
	}
	body, err := json.Marshal(struct {
		Room        id.RoomID                `json:"room"`
		OpenIDToken *mautrix.RespOpenIDToken `json:"openid_token"`
		DeviceID    id.DeviceID              `json:"device_id"`
	}{room, tok, cli.DeviceID})
	if err != nil {
		return SFU{}, err
	}
	// Plain concatenation, as EC does: the service URL is used exactly as served.
	url := serviceURL + "/sfu/get"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return SFU{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return SFU{}, fmt.Errorf("sfu/get: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return SFU{}, fmt.Errorf("sfu/get: read: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			ErrCode string `json:"errcode"`
			Error   string `json:"error"`
		}
		_ = json.Unmarshal(raw, &e)
		if e.ErrCode == "" {
			return SFU{}, fmt.Errorf("POST %s: HTTP %d: %.200s", url, resp.StatusCode, raw)
		}
		return SFU{}, fmt.Errorf("POST %s: HTTP %d %s: %s", url, resp.StatusCode, e.ErrCode, e.Error)
	}
	var out struct {
		URL string `json:"url"`
		JWT string `json:"jwt"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return SFU{}, fmt.Errorf("sfu/get: decode: %w", err)
	}
	if out.URL == "" || out.JWT == "" {
		return SFU{}, fmt.Errorf("sfu/get: response lacks url or jwt: %.200s", raw)
	}
	return SFU{URL: out.URL, JWT: out.JWT}, nil
}
