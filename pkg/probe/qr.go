package probe

import (
	"io"
	"os"
	"time"

	"github.com/mdp/qrterminal/v3"
	"github.com/rs/zerolog"
)

// ShowQR prints a pairing code as a QR code on stdout. The code itself is never logged.
func ShowQR(code string, valid time.Duration, log zerolog.Logger) {
	writeQR(os.Stdout, code)
	log.Info().Dur("valid_s", valid).Msg("scan the QR code above (a new one follows when it expires)")
}

func writeQR(w io.Writer, code string) {
	qrterminal.GenerateWithConfig(code, qrterminal.Config{
		Level: qrterminal.L, Writer: w, HalfBlocks: true,
		BlackChar: qrterminal.BLACK_BLACK, WhiteChar: qrterminal.WHITE_WHITE,
		BlackWhiteChar: qrterminal.BLACK_WHITE, WhiteBlackChar: qrterminal.WHITE_BLACK, QuietZone: 2,
	})
}
