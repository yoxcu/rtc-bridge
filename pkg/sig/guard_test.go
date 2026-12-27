package sig

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// goListDeps runs "go list -deps" on args from wrb's root and returns its output lines,
// one per package. It skips under -short and in a fork's synced copy (../../SYNCED.md,
// written by scripts/sync-fork.sh): there go list would load wrb as its own main
// module, and the fork's graph is P4's job (sg2-plan SD34). On failure it reports go
// list's stderr.
func goListDeps(t *testing.T, args ...string) []string {
	t.Helper()
	if testing.Short() {
		t.Skip("runs go list")
	}
	if _, err := os.Stat("../../SYNCED.md"); err == nil {
		t.Skip("synced copy in a fork (../../SYNCED.md): the guard runs in wrb only")
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat ../../SYNCED.md: %v", err)
	}
	cmd := exec.Command("go", append([]string{"list", "-deps"}, args...)...)
	cmd.Dir = "../.."
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -deps %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return strings.FieldsFunc(string(out), func(r rune) bool { return r == '\n' })
}

// TestNoSignalmeow keeps signalmeow and libsignalgo (and with them libsignal_ffi.a) out
// of wrb's root module (sg-plan SP2): only the separate sig-test module links them.
func TestNoSignalmeow(t *testing.T) {
	for _, p := range goListDeps(t, "./...") {
		if strings.HasPrefix(p, "go.mau.fi/mautrix-signal") {
			t.Errorf("wrb's root module depends on %s", p)
		}
	}
}

// whatsAppCode is what the core a Signal fork imports must not reach: each entry and
// every package below it (sg2-plan SD34). Update it if
// meowcaller's module path changes (SR25).
var whatsAppCode = []string{
	"go.mau.fi/whatsmeow",
	"github.com/purpshell/meowcaller",
	"go.mau.fi/libsignal",
	"github.com/yoxcu/rtc-bridge/pkg/wa",
	"github.com/yoxcu/rtc-bridge/pkg/waportal",
}

// pkgPath strips the " [root.test]" suffix go list -test prints for a test variant.
func pkgPath(p string) string {
	path, _, _ := strings.Cut(p, " [")
	return path
}

func isWhatsAppCode(p string) bool {
	for _, w := range whatsAppCode {
		if p == w || strings.HasPrefix(p, w+"/") {
			return true
		}
	}
	return false
}

// TestCoreHasNoWhatsApp keeps WhatsApp code out of what a Signal fork imports. The
// roots cover their dependencies; pkg/sigleg is the Signal leg (sg3-plan SD46),
// pkg/portal the call hub every fork uses (sg5: WhatsApp's half is pkg/waportal), and
// internal/mxbot is one because sig-test -bridge imports it (SD44). A pkg/bridge import
// of pkg/wa is already an import cycle, so this guard catches the other roots reaching
// it and any core package importing whatsmeow, meowcaller or libsignal. The core is the roots and the wrb packages they depend on,
// none of them WhatsApp code, so every WhatsApp package in their dependencies is
// reached through an edge from a package that is not; the guard names those edges.
// -test adds the test imports of every core package, not only the roots': a fork may
// test the packages it builds (SD35), so a test-only WhatsApp import
// would need whatsmeow's source in a Signal fork too. Test variants print as "pkg
// [root.test]"; pkgPath strips that, so each edge is named once.
func TestCoreHasNoWhatsApp(t *testing.T) {
	var core []string
	for _, p := range goListDeps(t, "github.com/yoxcu/rtc-bridge/pkg/bridge", "github.com/yoxcu/rtc-bridge/pkg/sig", "github.com/yoxcu/rtc-bridge/pkg/sigleg",
		"github.com/yoxcu/rtc-bridge/pkg/portal", "github.com/yoxcu/rtc-bridge/internal/mxbot") {
		if strings.HasPrefix(p, "github.com/yoxcu/rtc-bridge/") && !isWhatsAppCode(p) {
			core = append(core, p)
		}
	}
	if len(core) < 5 {
		t.Fatalf("go list found %d core packages, want the five roots and more", len(core))
	}
	lines := goListDeps(t, append([]string{"-test", "-f",
		"{{.ImportPath}}{{range .Imports}}\t{{.}}{{end}}"}, core...)...)
	if len(lines) == 0 {
		t.Fatal("go list listed no packages")
	}
	seen := map[string]bool{}
	for _, l := range lines {
		f := strings.Split(l, "\t")
		from := pkgPath(f[0])
		if isWhatsAppCode(from) {
			continue
		}
		for _, imp := range f[1:] {
			imp = pkgPath(imp)
			if edge := from + " imports " + imp; isWhatsAppCode(imp) && !seen[edge] {
				seen[edge] = true
				t.Errorf("the core imports WhatsApp code: %s", edge)
			}
		}
	}
}
