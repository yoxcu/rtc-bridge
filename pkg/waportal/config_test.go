package waportal

import (
	"reflect"
	"strings"
	"testing"
	"time"

	up "go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/portal"
)

// mawExample stands in for mautrix-whatsapp's network example config.
const mawExample = `# Device name
os_name: Mautrix-WhatsApp bridge
call_start_notices: true
`

func TestConfig(t *testing.T) {
	var cfg struct {
		Calls portal.Config `yaml:"calls"`
	}
	if err := yaml.Unmarshal([]byte(mawExample+ExampleConfig), &cfg); err != nil {
		t.Fatal(err)
	}
	want := portal.Config{RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true,
		GroupCalls: portal.GroupCalls{Users: []id.UserID{}}} // the example's users: []
	if !reflect.DeepEqual(cfg.Calls, want) {
		t.Errorf("example config = %+v, want %+v", cfg.Calls, want)
	}

	upgrader := &up.StructUpgrader{
		SimpleUpgrader: func(h up.Helper) {
			h.Copy(up.Str, "os_name")
			h.Copy(up.Bool, "call_start_notices")
			portal.UpgradeConfig(h)
		},
		Base: mawExample + ExampleConfig,
	}
	for _, tc := range []struct {
		name, old string
		want      portal.Config
	}{
		{"before the fork", "os_name: mine\ncall_start_notices: false\n",
			portal.Config{RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true}},
		{"set", "os_name: mine\ncalls:\n    enabled: true\n    ring_recipient_pulse: 3s\n",
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: 3 * time.Second, HoldPauseMedia: true}},
		{"workaround off", "calls:\n    enabled: true\n    ring_recipient_workaround: false\n",
			portal.Config{Enabled: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true}},
		// A time.Duration does not decode from an integer: the example's value replaces it,
		// so a typo in a tuning key cannot stop the bridge.
		{"integer pulse", "calls:\n    enabled: true\n    ring_recipient_pulse: 2\n",
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true}},
		{"no pause during a hold", "calls:\n    enabled: true\n    hold_pause_media: false\n",
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse}},
		// m8-plan D65: the group switch is kept; a lone list item is one user.
		{"group calls", "calls:\n    enabled: true\n    group_calls:\n        users: [\"@alice:hs\"]\n        multi: true\n        video: true\n",
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true,
				GroupCalls: portal.GroupCalls{Users: []id.UserID{"@alice:hs"}, Multi: true, Video: true}}},
		{"group calls from before group video", "calls:\n    enabled: true\n    group_calls:\n        users: [\"@alice:hs\"]\n        multi: true\n",
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true,
				GroupCalls: portal.GroupCalls{Users: []id.UserID{"@alice:hs"}, Multi: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := up.DoBytes([]byte(tc.old), upgrader)
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				OSName string        `yaml:"os_name"`
				Calls  portal.Config `yaml:"calls"`
			}
			if err := yaml.Unmarshal(out, &got); err != nil {
				t.Fatal(err)
			}
			if len(tc.want.GroupCalls.Users) == 0 {
				tc.want.GroupCalls.Users = []id.UserID{} // the example's users: []
			}
			if !reflect.DeepEqual(got.Calls, tc.want) || (strings.Contains(tc.old, "os_name") && got.OSName != "mine") {
				t.Errorf("upgraded = %+v (os_name %q), want %+v\n%s", got.Calls, got.OSName, tc.want, out)
			}
			if !strings.Contains(string(out), "\n\n# Bridge 1:1 WhatsApp voice and video calls") {
				t.Errorf("the calls block lost its blank line:\n%s", out)
			}
		})
	}
}
