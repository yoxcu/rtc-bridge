package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/wa"
)

// watchFlags are the wa-test flags -watch takes; the rest are for calls it never makes.
var watchFlags = map[string]bool{"watch": true, "db": true, "log-level": true, "wa-log-level": true, "presence": true}

// strayWatchFlags is -watch's refusal of the flags set in fs that it does not take; nil
// if there are none.
func strayWatchFlags(fs *flag.FlagSet) error {
	var stray []string
	fs.Visit(func(f *flag.Flag) {
		if !watchFlags[f.Name] {
			stray = append(stray, "-"+f.Name)
		}
	})
	if len(stray) == 0 {
		return nil
	}
	var takes []string
	for name := range watchFlags {
		if name != "watch" {
			takes = append(takes, "-"+name)
		}
	}
	slices.Sort(takes)
	return fmt.Errorf("%s do not apply to -watch (it takes %s)", strings.Join(stray, ", "), strings.Join(takes, ", "))
}

// watchCalls is wa-test -watch (m8-plan S0c): it connects the paired session at db with
// whatsmeow only (wa.Observe, no meowcaller: no preaccept, nothing sent for a call but
// whatsmeow's acks) and logs one line per call stanza and per app-state call-log record
// to stdout, masked (m8-plan D56), until ctx ends or the connection is gone for good.
// Its lines can be pasted as they are, while log (stderr) carries the rest, whatsmeow's
// own lines and the connect line with the account's number included. It never pairs: an
// unpaired session (a wrong -db) is refused, exit 2, before WhatsApp is touched.
func watchCalls(ctx context.Context, db string, presence types.Presence, log zerolog.Logger, waLevel zerolog.Level) int {
	cli, err := openClient(ctx, db, log, waLevel)
	if err != nil {
		log.Error().Err(err).Msg("whatsapp login failed")
		return 1
	}
	if cli.Store.ID == nil {
		log.Error().Str("db", db).Msg("-watch needs a paired session: pair it with a normal wa-test run first")
		return 2
	}
	out := log.Output(consoleWriter(os.Stdout))
	w := &watcher{sess: wa.Observe(cli, out), out: out, end: make(chan string, 1)}
	cli.AddEventHandler(w.handle)
	if err := connectWhatsApp(ctx, cli, presence, log); err != nil {
		cli.Disconnect()
		log.Error().Err(err).Msg("whatsapp login failed")
		return 1
	}
	defer cli.Disconnect()
	out.Info().Str("lid", cli.Store.GetLID().ToNonAD().String()).
		Msg("watching: one line per call stanza and call-log record; this device answers nothing; Ctrl+C to stop")
	select {
	case <-ctx.Done():
		out.Info().Msg("watch stopped")
		return 0
	case why := <-w.end:
		out.Error().Msg(why)
		return 1
	}
}

// watcher is -watch's handler next to wa.Observe's: the app-state call log, which no
// stanza carries, and the end of the connection.
type watcher struct {
	sess *wa.Session
	out  zerolog.Logger
	end  chan string // why the connection ended for good; the first reason wins
}

func (w *watcher) handle(evt any) {
	switch e := evt.(type) {
	case *events.AppState: // only for patches after connecting (whatsmeow emits none on a full sync)
		if a := e.GetCallLogAction(); a != nil {
			w.callLog(a.GetCallLogRecord())
		}
	// The ends whatsmeow does not reconnect after (connectionevents.go's connect failures):
	// the reasons name no ID.
	case *events.StreamReplaced:
		w.stop("another connection of this device replaced ours: run one wa-test at a time")
	case *events.LoggedOut:
		w.stop(fmt.Sprintf("logged out by WhatsApp (reason %v)", e.Reason))
	case *events.TemporaryBan:
		w.stop("WhatsApp refused the reconnect: " + e.String())
	case *events.ClientOutdated:
		w.stop("WhatsApp refused the reconnect: client outdated (405)")
	case *events.ConnectFailure:
		w.stop(fmt.Sprintf("WhatsApp refused the reconnect: connect failure %v", e.Reason))
	}
}

func (w *watcher) stop(why string) {
	select {
	case w.end <- why:
	default:
	}
}

// callLog logs a call-log record the phone wrote: the call, its result and kind, the
// creator and the group masked, and how many took part (never who).
func (w *watcher) callLog(r *waSyncAction.CallLogRecord) {
	w.out.Info().Str("call_id", r.GetCallID()).Str("result", r.GetCallResult().String()).
		Str("creator", w.logJID(r.GetCallCreatorJID())).Str("group", w.logJID(r.GetGroupJID())).
		Int("participants", len(r.GetParticipants())).Str("type", r.GetCallType().String()).
		Bool("video", r.GetIsVideo()).Bool("incoming", r.GetIsIncoming()).Bool("call_link", r.GetIsCallLink()).
		Int64("duration", r.GetDuration()).Msg("whatsapp call log record")
}

// logJID is a record's JID as wa.Session.LogJID names it; a text that is no JID is
// masked as a text.
func (w *watcher) logJID(s string) string {
	jid, err := types.ParseJID(s)
	if err != nil {
		return logid.Mask(s)
	}
	return w.sess.LogJID(w.sess.WA.BackgroundEventCtx, jid)
}
