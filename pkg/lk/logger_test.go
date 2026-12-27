package lk

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func logLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("bad log line %q: %v", l, err)
		}
		out = append(out, m)
	}
	return out
}

func TestSDKLoggerLevels(t *testing.T) {
	var buf bytes.Buffer
	l := newSDKLogger(zerolog.New(&buf).Level(zerolog.InfoLevel))
	l.Debugw("hidden", "k", 1)
	l.Infow("info", "k", 1)
	l.Warnw("warn", errors.New("boom"), "k", "v")
	l.Errorw("error", nil)
	got := logLines(t, &buf)
	want := []struct{ level, msg string }{{"info", "info"}, {"warn", "warn"}, {"error", "error"}}
	if len(got) != len(want) {
		t.Fatalf("got %d lines: %v", len(got), got)
	}
	for i, w := range want {
		if got[i]["level"] != w.level || got[i]["message"] != w.msg {
			t.Errorf("line %d = %v, want level %s msg %s", i, got[i], w.level, w.msg)
		}
	}
	if got[0]["k"] != 1.0 || got[1]["k"] != "v" || got[1]["error"] != "boom" {
		t.Errorf("fields lost: %v", got)
	}

	buf.Reset()
	newSDKLogger(zerolog.New(&buf).Level(zerolog.WarnLevel)).Infow("hidden")
	if buf.Len() != 0 {
		t.Errorf("info logged at warn level: %s", buf.String())
	}
}

func TestSDKLoggerDerived(t *testing.T) {
	var buf bytes.Buffer
	base := newSDKLogger(zerolog.New(&buf))
	l := base.WithName("engine").WithComponent("pc").WithValues("room", "r1").WithCallDepth(2).WithItemSampler().WithoutSampler()
	l.Infow("odd", "a", 1, "dangling")
	base.WithUnlikelyValues("u", 7).Warnw("unlikely", nil)
	d, res := base.WithDeferredValues()
	res.Resolve("x", 1) // no-op, must not panic
	d.Debugw("deferred")

	got := logLines(t, &buf)
	if len(got) != 3 {
		t.Fatalf("got %d lines: %v", len(got), got)
	}
	if got[0]["lk"] != "engine.pc" || got[0]["room"] != "r1" || got[0]["a"] != 1.0 || got[0]["dangling"] != "(missing)" {
		t.Errorf("derived line = %v", got[0])
	}
	if got[1]["level"] != "warn" || got[1]["u"] != 7.0 {
		t.Errorf("unlikely line = %v", got[1])
	}
	if _, ok := got[2]["lk"]; ok || got[2]["level"] != "debug" {
		t.Errorf("base logger picked up derived state: %v", got[2])
	}
}

func TestSDKLoggerMasks(t *testing.T) {
	const ghost, aci = "@signal_0b0b0b0b-0000-4000-8000-00000000000b:example.org:SIGVOICE", "0b0b0b0b-0000-4000-8000-00000000000b"
	var buf bytes.Buffer
	l := newSDKLogger(zerolog.New(&buf))
	l.WithValues("participant", ghost).Warnw("gone", errors.New("no "+ghost), "who", ghost)
	if s := buf.String(); strings.Contains(s, aci) || strings.Count(s, "0b0b0b0b") != 3 {
		t.Errorf("not masked: %s", s)
	}
}
