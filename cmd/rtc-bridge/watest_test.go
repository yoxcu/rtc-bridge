package main

import (
	"testing"

	"go.mau.fi/whatsmeow/types"

	"github.com/yoxcu/rtc-bridge/pkg/probe"
)

func TestWATestDialUsage(t *testing.T) {
	for _, args := range [][]string{
		{"-dial", "+491731234567", "-answer-delay", "8s"},
		{"-dial", "0173 1234567"},
	} {
		if code := runWATest(args); code != 2 {
			t.Errorf("wa-test %q exited %d, want 2", args, code)
		}
	}
}

// Answering needs -from (the account may be the user's main one); with -dial it is
// refused. All of these exit before opening the session.
func TestWATestFromUsage(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-answer-delay", "8s"},
		{"-from", "0173 1234567"},
		{"-from", "120363000000000000@g.us"},
		{"-from", "@lid"},
		{"-dial", "+491731234567", "-from", "+491731234568"},
	} {
		if code := runWATest(args); code != 2 {
			t.Errorf("wa-test %q exited %d, want 2", args, code)
		}
	}
}

func TestParseCaller(t *testing.T) {
	for _, c := range []struct {
		in     string
		number string
		jid    types.JID
		ok     bool
	}{
		{"+49 173 1234567", "+491731234567", types.EmptyJID, true},
		{"0049-173-1234567", "+491731234567", types.EmptyJID, true},
		{"123456789012345@lid", "", types.NewJID("123456789012345", types.HiddenUserServer), true},
		{"123456789012345:7@lid", "", types.NewJID("123456789012345", types.HiddenUserServer), true},
		{"491731234567@s.whatsapp.net", "", types.NewJID("491731234567", types.DefaultUserServer), true},
		{"0173 1234567", "", types.EmptyJID, false},
		{"120363000000000000@g.us", "", types.EmptyJID, false},
		{"@s.whatsapp.net", "", types.EmptyJID, false},
	} {
		number, jid, err := parseCaller(c.in)
		if number != c.number || jid != c.jid || (err == nil) != c.ok {
			t.Errorf("%q: got %q, %v, %v", c.in, number, jid, err)
		}
	}
}

// Only a voice call from -from's account is answered, whichever JID either side names it
// by; everyone else's calls and video calls are left alone.
func TestLeftAlone(t *testing.T) {
	lidA, pnA := types.NewJID("100000000000001", types.HiddenUserServer), types.NewJID("491731111111", types.DefaultUserServer)
	lidB, pnB := types.NewJID("100000000000002", types.HiddenUserServer), types.NewJID("491732222222", types.DefaultUserServer)
	pnC := types.NewJID("491733333333", types.DefaultUserServer) // no LID known
	store := map[types.JID]types.JID{pnA: lidA, pnB: lidB}
	lid := func(j types.JID) types.JID {
		if j.Server == types.HiddenUserServer {
			return j
		}
		return store[j]
	}
	dev := func(j types.JID, d uint16) types.JID { j.Device = d; return j }
	for _, c := range []struct {
		name         string
		peer, caller types.JID
		video        bool
		answer       bool
	}{
		{"caller by LID", dev(lidA, 3), lidA, false, true},
		{"caller by number, offer by LID", dev(lidA, 3), pnA, false, true},
		{"caller by LID, offer by number", dev(pnA, 2), lidA, false, true},
		{"caller by number, LID unknown", pnC, pnC, false, true},
		{"video from the caller", dev(lidA, 3), pnA, true, false},
		{"someone else", dev(lidB, 3), pnA, false, false},
		{"someone else by number", pnB, lidA, false, false},
		{"someone else, LID unknown", pnC, pnA, false, false},
		{"unknown LIDs on both sides", pnC, types.NewJID("491734444444", types.DefaultUserServer), false, false},
		{"someone else's video", dev(lidB, 3), lidA, true, false},
	} {
		why := leftAlone(false, c.peer, c.caller, c.video, false, lid)
		if (why == "") != c.answer {
			t.Errorf("%s: answer %v (%q), want %v", c.name, why == "", why, c.answer)
		}
		// -video: video calls too, still only from the caller.
		answer := c.answer || (c.video && sameAccount(c.peer, c.caller, lid))
		if leftAlone(true, c.peer, c.caller, c.video, true, lid) == "" {
			t.Errorf("%s in a group call: answered", c.name)
		}
		if why := leftAlone(false, c.peer, c.caller, c.video, true, lid); (why == "") != answer {
			t.Errorf("%s with -video: answer %v (%q), want %v", c.name, why == "", why, answer)
		}
	}
}

func find(v probe.Verdict, name string) probe.Check {
	for _, c := range v {
		if c.Name == name {
			return c
		}
	}
	panic("no check " + name)
}
