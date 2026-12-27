package logid

import (
	"errors"
	"fmt"
	"testing"
)

func TestHash(t *testing.T) {
	// sha256("4917312345678") = 4f3bafed…; stable across runs and builds.
	if got := Hash("4917312345678"); got != "4f3bafed" {
		t.Errorf("Hash = %q", got)
	}
	if Hash("4917312345678") == Hash("4917312345679") {
		t.Error("two numbers share a pseudonym")
	}
}

func TestMask(t *testing.T) {
	pn := "pn-" + Hash("4917312345678")
	for _, c := range []struct{ in, want string }{
		{"@whatsapp_4917312345678:example.com", "@whatsapp_" + pn + ":example.com"},
		{"_@whatsapp_4917312345678:example.com_WAVOICE_m.call", "_@whatsapp_" + pn + ":example.com_WAVOICE_m.call"},
		{"@whatsapp_4917312345678:example.com:WAVOICE", "@whatsapp_" + pn + ":example.com:WAVOICE"},
		{"@whatsapp_lid-123456789012345:example.com", "@whatsapp_lid-123456789012345:example.com"},
		{"4917312345678", pn},
		{"@bob2:example.com_DEVICE123456_m.call", "@bob2:example.com_DEVICE123456_m.call"}, // 6 digits stay
		{"@a1234567:x", "@a" + "pn-" + Hash("1234567") + ":x"},
		{"", ""},
	} {
		if got := Mask(c.in); got != c.want {
			t.Errorf("Mask(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestMaskError(t *testing.T) {
	cause := errors.New("no answer")
	err := MaskError(fmt.Errorf("Put state/@whatsapp_4917312345678:hs: %w", cause))
	if want := "Put state/@whatsapp_pn-" + Hash("4917312345678") + ":hs: no answer"; err.Error() != want || !errors.Is(err, cause) {
		t.Errorf("MaskError = %v, want %s, which is still its cause", err, want)
	}
	if MaskError(nil) != nil {
		t.Error("MaskError(nil) is not nil")
	}
}

func TestShortID(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"1a2b3c4d-0000-4000-8000-00000000abcd", "1a2b3c4d"},
		{"1A2B3C4D-0000-4000-8000-00000000ABCD", "1a2b3c4d"},
		{"PNI:1a2b3c4d-0000-4000-8000-00000000abcd", "PNI:1a2b3c4d"},
		{"not-a-uuid", "not-a-uuid"},
		{"1a2b3c4d-0000-4000-8000-00000000abc", "1a2b3c4d-0000-4000-8000-00000000abc"},
		{"", ""},
	} {
		if got := ShortID(c.in); got != c.want {
			t.Errorf("ShortID(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestMaskUUID(t *testing.T) {
	pn := "pn-" + Hash("4900000000000")
	for _, c := range []struct{ in, want string }{
		// signalmeow's authed websocket logger: username = <ACI>.<device>.
		{`{"username":"1a2b3c4d-0000-4000-8000-00000000abcd.2","message":"connected"}`,
			`{"username":"1a2b3c4d.2","message":"connected"}`},
		{"to PNI:1a2b3c4d-0000-4000-8000-00000000abcd and +4900000000000",
			"to PNI:1a2b3c4d and +" + pn},
		{"+4900000000000 called", "+" + pn + " called"},
		// An all-digit short ID is masked like a number.
		{"12345678-0000-4000-8000-00000000abcd", "pn-" + Hash("12345678")},
		// A Signal contact's ghost: its user ID, call identity, state key and a request's URL.
		{"@signal_1a2b3c4d-0000-4000-8000-00000000abcd:hs", "@signal_1a2b3c4d:hs"},
		{"@signal_1a2b3c4d-0000-4000-8000-00000000abcd:hs:SIGVOICE", "@signal_1a2b3c4d:hs:SIGVOICE"},
		{"_@signal_1A2B3C4D-0000-4000-8000-00000000ABCD:hs_SIGVOICE_m.call", "_@signal_1a2b3c4d:hs_SIGVOICE_m.call"},
		{`Put "https://hs/state/m/_%40signal_1a2b3c4d-0000-4000-8000-00000000abcd%3Ahs_X?user_id=%40signal_1a2b3c4d-0000-4000-8000-00000000abcd%3Ahs": EOF`,
			`Put "https://hs/state/m/_%40signal_1a2b3c4d%3Ahs_X?user_id=%40signal_1a2b3c4d%3Ahs": EOF`},
		{"PNI%3A1a2b3c4d-0000-4000-8000-00000000abcd", "PNI%3A1a2b3c4d"},
		// Longer hex runs are not a UUID.
		{"a1a2b3c4d-0000-4000-8000-0000abcdabcd", "a1a2b3c4d-0000-4000-8000-0000abcdabcd"},
		{"plain line, call 0x5f1e, device 2", "plain line, call 0x5f1e, device 2"},
	} {
		if got := Mask(c.in); got != c.want {
			t.Errorf("Mask(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
