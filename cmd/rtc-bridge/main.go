// Command rtc-bridge bridges 1:1 WhatsApp voice and video calls into MatrixRTC.
package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"
)

const usage = `usage: rtc-bridge <command> [flags]

commands:
  wa-test   M1: pair, auto-answer one incoming WhatsApp voice call from -from +<number>, record it,
            play audio back (calls from anyone else ring on, unanswered);
            M4a: with -dial +<number>, call out instead and test the call once it is accepted
            -video: the video probe (record the peer's video, send a test pattern; docs/video-probe.md)
            -watch (M8): log the call stanzas and call-log records this device gets, masked, on stdout; answers nothing
  lk-test   M2: join a room's MatrixRTC call as the bot, publish a tone, record everyone's audio
            -camera (M7): also receive the first remote camera as the bridge will, and log it
  run       M3: ring a Matrix room for incoming WhatsApp voice and video calls; the first to join is connected
            M4: "!call +<number>" in the room dials WhatsApp once someone joins the room's call

run "rtc-bridge <command> -h" for flags.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var code int
	switch os.Args[1] {
	case "wa-test":
		code = runWATest(os.Args[2:])
	case "lk-test":
		code = runLKTest(os.Args[2:])
	case "run":
		code = runRun(os.Args[2:])
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		code = 2
	}
	os.Exit(code)
}

func newLogger(level string) (zerolog.Logger, error) {
	lvl, err := zerolog.ParseLevel(level)
	if err != nil {
		return zerolog.Logger{}, fmt.Errorf("log level %q: %w", level, err)
	}
	return zerolog.New(consoleWriter(os.Stderr)).Level(lvl).With().Timestamp().Logger(), nil
}

// consoleWriter is the logs' format on out: stderr, and stdout for wa-test -watch's lines.
func consoleWriter(out io.Writer) zerolog.ConsoleWriter {
	return zerolog.ConsoleWriter{Out: out, TimeFormat: "15:04:05.000", NoColor: os.Getenv("NO_COLOR") != ""}
}

func init() {
	zerolog.TimeFieldFormat = time.RFC3339Nano // ms in the console output
	zerolog.DurationFieldUnit = time.Second
}
