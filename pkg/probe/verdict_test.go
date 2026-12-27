package probe

import (
	"strings"
	"testing"
	"time"
)

// TestVerdictPrint pins the block the test scripts (docs/m*.md) quote.
func TestVerdictPrint(t *testing.T) {
	v := Verdict{
		{Pass: true, Name: "a", What: "fine"},
		{Info: true, Name: "b", What: "note"},
	}
	var b strings.Builder
	v.Print(&b, "T", "Listen.")
	want := "\n===== T =====\n" +
		"[PASS] a                                    fine\n" +
		"[INFO] b                                    note\n" +
		"OVERALL: PASS (machine checks). Listen.\n" +
		strings.Repeat("=", 48) + "\n"
	if b.String() != want {
		t.Fatalf("got\n%q\nwant\n%q", b.String(), want)
	}

	b.Reset()
	append(v, Check{Name: "c", What: "broken"}).Print(&b, "T", "Listen.")
	if !strings.Contains(b.String(), "[FAIL] c ") || !strings.Contains(b.String(), "OVERALL: FAIL — see the failed checks") {
		t.Fatal(b.String())
	}
}

func TestDBFS(t *testing.T) {
	for _, c := range []struct {
		in   float32
		want float64
	}{{0, -99}, {1, 0}, {0.5, -6}, {1e-9, -99}} {
		if got := DBFS(c.in); got != c.want {
			t.Errorf("DBFS(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestChecks(t *testing.T) {
	if c := GapCheck("g", 2*time.Second); !c.Pass || c.What != "longest gap 2 s (need ≤ 2 s)" {
		t.Errorf("%+v", c)
	}
	if c := GapCheck("g", 3*time.Second); c.Pass {
		t.Errorf("%+v", c)
	}
	if c := PeakCheck("p", 0.5, "talk"); !c.Pass || c.What != "peak -6.0 dBFS (need > -40; talk)" {
		t.Errorf("%+v", c)
	}
	if c := PeakCheck("p", 0.001, "talk"); c.Pass {
		t.Errorf("%+v", c)
	}
	v := Verdict{{Name: "x", Pass: true}}
	if c, ok := v.Find("x"); !ok || !c.Pass {
		t.Error("Find x")
	}
	if _, ok := v.Find("y"); ok {
		t.Error("Find y")
	}
}

func TestWriteQR(t *testing.T) {
	var b strings.Builder
	writeQR(&b, "sgnl://linkdevice?uuid=x&pub_key=y")
	lines := strings.Split(strings.TrimRight(b.String(), "\n"), "\n")
	if len(lines) < 10 || strings.Contains(b.String(), "sgnl") {
		t.Fatalf("QR of %d lines:\n%s", len(lines), b.String())
	}
}
