package guard

import (
	"bytes"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func TestRecover(t *testing.T) {
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	then := 0
	run := func(f func()) {
		defer Recover(log, func() { then++; panic("secret in then") })
		f()
	}
	run(func() {})
	if then != 0 || logs.Len() != 0 {
		t.Fatalf("without a panic: then ran %d times, log %q", then, logs.String())
	}
	run(func() { panic("secret") })
	if s := logs.String(); then != 1 || strings.Count(s, "panic in call code") != 2 || strings.Contains(s, "secret") ||
		!strings.Contains(s, `"type":"string"`) || !strings.Contains(s, "TestRecover") {
		t.Errorf("then ran %d times, log:\n%s", then, s)
	}
	func() { defer Recover(log, nil); panic("secret") }()
}
