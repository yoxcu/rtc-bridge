package sigtest

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/sig"
)

// A script whose step is due when its call has ended (another device was busy, say) may
// still take the step: sleep picks either. That is no failure of the script.
func TestScriptOnEndedCall(t *testing.T) {
	n, err := NewNet(NetOptions{Devices: map[sig.DeviceID]Script{1: {Do: Ignore}}, Log: zerolog.Nop()})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	out, err := n.Dial(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	out.Hangup("over")
	ended := n.Device(1)
	if _, err := ended.WaitEnd(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	for _, do := range []Action{Ring, Accept, Decline} {
		d := &Device{ID: 1, script: Script{Do: do}, net: n}
		for range 200 {
			d.run(ended.Call())
		}
		if errs := d.Errors(); len(errs) != 0 {
			t.Errorf("action %d: %d of 200 runs noted a failure: %q", do, len(errs), errs[0])
		}
	}
}
