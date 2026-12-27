package sig

import (
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

func TestReceiverReportStats(t *testing.T) {
	var r rrState
	if _, ok := r.report(1002, time.Now()); ok {
		t.Fatal("a report before any packet")
	}
	t0 := time.Unix(1000, 0)
	seq, ts := uint16(65500), uint32(1<<32-2880*10)
	// 100 packets of 60 ms across the 16-bit wrap, every 10th lost, arriving on time.
	for i := range 100 {
		if i%10 != 9 {
			r.update(rtp.Header{SequenceNumber: seq, Timestamp: ts}, t0.Add(time.Duration(i)*AudioFrame))
		}
		seq++
		ts += audioTicks48
	}
	r.senderReport(&rtcp.SenderReport{SSRC: 1002, NTPTime: 0x1122334455667788}, t0)
	now := t0.Add(6 * time.Second)
	rep, ok := r.report(1002, now)
	if !ok {
		t.Fatal("no report")
	}
	// 100 expected (the last one, #99, was lost: the highest seen is #98).
	if rep.SSRC != 1002 || rep.TotalLost != 9 || rep.LastSequenceNumber != 1<<16+(65500+98-1<<16) {
		t.Fatalf("%+v", rep)
	}
	if rep.FractionLost != uint8(9*256/99) {
		t.Fatalf("fraction %d", rep.FractionLost)
	}
	if rep.Jitter != 0 || rep.LastSenderReport != 0x33445566 || rep.Delay != 6*65536 {
		t.Fatalf("%+v", rep)
	}
	// The next interval: nothing new, nothing lost.
	if rep, _ := r.report(1002, now); rep.FractionLost != 0 || rep.TotalLost != 9 {
		t.Fatalf("%+v", rep)
	}
	// Arrival jitter of ±10 ms shows up (48 kHz ticks, smoothed by 1/16).
	for i := range 50 {
		d := 10 * time.Millisecond
		if i%2 == 0 {
			d = -d
		}
		r.update(rtp.Header{SequenceNumber: seq, Timestamp: ts}, t0.Add(time.Duration(100+i)*AudioFrame+d))
		seq++
		ts += audioTicks48
	}
	if rep, _ := r.report(1002, now); rep.Jitter < 500 || rep.Jitter > 1000 {
		t.Fatalf("jitter %d ticks for ±10 ms", rep.Jitter)
	}
}

func TestRTCPType(t *testing.T) {
	for _, c := range []struct {
		p    rtcp.Packet
		want uint8
	}{{&rtcp.SenderReport{}, 200}, {&rtcp.ReceiverReport{}, 201}, {&rtcp.Goodbye{}, 203}, {&rtcp.PictureLossIndication{}, 206}} {
		if got := rtcpType(c.p); got != c.want {
			t.Errorf("%T: %d, want %d", c.p, got, c.want)
		}
	}
}

func TestSenderReportState(t *testing.T) {
	var s srState
	t0 := time.Unix(1_800_000_000, 250_000_000)
	if _, ok := s.report(2002, t0); ok {
		t.Fatal("a report before any frame")
	}
	s.sent(1<<32-480, t0, 1, 80)
	s.sent(1<<32-240, t0.Add(5*time.Millisecond), 2, 100)
	for _, c := range []struct {
		after time.Duration // the last frame
		rtp   uint32
	}{{0, 1<<32 - 240}, {5 * time.Millisecond, 0}, {time.Second, 48000 - 240}, {-5 * time.Millisecond, 1<<32 - 480}} {
		now := t0.Add(5*time.Millisecond + c.after)
		r, ok := s.report(2002, now)
		if !ok || r.SSRC != 2002 || r.RTPTime != c.rtp || r.PacketCount != 3 || r.OctetCount != 180 {
			t.Errorf("%v after the last frame: %+v, want RTP time %d", c.after, r, c.rtp)
		}
	}
	// 2208988800 s from 1900 to 1970; a quarter second is 1<<30.
	if r, _ := s.report(2002, t0); r.NTPTime != (1_800_000_000+2_208_988_800)<<32|1<<30 {
		t.Errorf("NTP time %x", r.NTPTime)
	}
}

// srConn is a connection with video, its audio sender and a fake clock.
func srConn(t *testing.T) (*pionConn, *audioSender, *media.FakeClock) {
	t.Helper()
	p, _, clk, _, _ := dataConn(t)
	p.video = newConnVideo(p, &videoHooks{})
	clk.Advance(time.Hour) // from the zero time.Time, which is "not set"
	snd, err := newAudioSender(p)
	if err != nil {
		t.Fatal(err)
	}
	return p, snd, clk
}

// senderReport is p's report for ssrc now; nil = none.
func senderReport(p *pionConn, clk media.Clock, ssrc uint32) *rtcp.SenderReport {
	for _, r := range p.reports(clk.Now()) {
		if sr, ok := r.(*rtcp.SenderReport); ok && sr.SSRC == ssrc {
			return sr
		}
	}
	return nil
}

// reachedAt is when the media of RTP time ts reached us by sr, as the peer computes it,
// relative to at.
func reachedAt(sr *rtcp.SenderReport, ts uint32, hz int64, at time.Time) time.Duration {
	ntp := int64(sr.NTPTime - ntpTime(at)) // 2^-32 s
	return time.Duration(float64(ntp)/(1<<32)*float64(time.Second)) +
		time.Duration(int32(ts-sr.RTPTime))*time.Second/time.Duration(hz)
}

// Audio and video that reached the bridge together have RTP times that the sender reports
// map to one time, although the audio waited in the Matrix mixer's ring: for every phase
// between the ring's 20 ms writes and our 60 ms pulls, and before the first frames.
func TestSenderReportsAlign(t *testing.T) {
	const step = 5 * time.Millisecond
	for writes := time.Duration(0); writes < 20*time.Millisecond; writes += step {
		for pulls := time.Duration(0); pulls < AudioFrame; pulls += step {
			p, snd, clk := srConn(t)
			ring := media.NewRing(media.Samples(media.RingPrefill), media.Samples(media.RingMax))
			if out := p.reports(clk.Now()); len(out) != 1 || rtcpType(out[0]) != 201 {
				t.Fatalf("before the first frame: %+v", out)
			}
			chunk, frame := make([]float32, media.FrameSamples), make([]float32, media.Samples(AudioFrame))
			arrived := map[int]time.Time{} // by the chunk's number, which is its samples' value
			var video struct {
				ts uint32
				at time.Time
			}
			checked := 0
			for now := time.Duration(0); now < 1500*time.Millisecond; now += step {
				if now%(20*time.Millisecond) == writes {
					n := len(arrived) + 1
					for i := range chunk {
						chunk[i] = float32(n) / 1000
					}
					arrived[n] = clk.Now()
					ring.WritePCM(chunk)
					video.ts, video.at = uint32(7000+n*1800), clk.Now()
					if err := p.sendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(n == 1, 300, 2), RTPTime: video.ts, At: video.at}); err != nil {
						t.Fatal(err)
					}
				}
				if now%AudioFrame == pulls {
					ts, ok := snd.ts, ring.ReadPCM(frame)
					snd.WritePCM(frame)
					if ok {
						at := arrived[int(frame[0]*1000+0.5)]
						audio := reachedAt(senderReport(p, clk, calleeAudioSSRC), ts, 48000, at)
						picture := reachedAt(senderReport(p, clk, calleeVideoSSRC), video.ts, 90000, video.at)
						if d := audio - picture; d.Abs() > 50*time.Millisecond {
							t.Fatalf("writes at %v, pulls at %v: the sound is %v from the picture that came with it", writes, pulls, d)
						}
						checked++
					}
				}
				clk.Advance(step)
			}
			if checked < 20 {
				t.Fatalf("%d frames checked", checked)
			}
		}
	}
}

// A video frame's report counts from when the frame reached the bridge (VideoFrame.At), or
// from its sending if that is not known.
func TestSenderReportFrameAt(t *testing.T) {
	p, _, clk := srConn(t)
	for _, c := range []struct {
		at   time.Time
		want uint32 // the report's RTP time
	}{{clk.Now().Add(-50 * time.Millisecond), 1000 + 50*90}, {time.Time{}, 1000}} {
		if err := p.sendVideo(media.VideoFrame{Codec: media.VP8, AU: vp8Frame(true, 300, 2), RTPTime: 1000, At: c.at}); err != nil {
			t.Fatal(err)
		}
		if sr := senderReport(p, clk, calleeVideoSSRC); sr == nil || sr.RTPTime != c.want {
			t.Errorf("a frame at %v, sent at %v: %+v, want RTP time %d", c.at, clk.Now(), sr, c.want)
		}
	}
}

// The audio's sender report carries the blocks about the peer's streams, as the receiver
// report before it does.
func TestSenderReportBlocks(t *testing.T) {
	p, snd, clk := srConn(t)
	p.cc.rtcp = RTCPReceiverReports
	p.rr.update(rtp.Header{SSRC: callerAudioSSRC, SequenceNumber: 1}, clk.Now())
	p.video.rr.update(rtp.Header{SSRC: callerVideoSSRC, SequenceNumber: 1}, clk.Now())
	check := func(blocks []rtcp.ReceptionReport) {
		t.Helper()
		if len(blocks) != 2 || blocks[0].SSRC != callerAudioSSRC || blocks[1].SSRC != callerVideoSSRC {
			t.Errorf("blocks %+v", blocks)
		}
	}
	check(p.reports(clk.Now())[0].(*rtcp.ReceiverReport).Reports)
	snd.WritePCM(make([]float32, media.Samples(AudioFrame)))
	check(senderReport(p, clk, calleeAudioSSRC).Reports)
}

// A camera that was off for 7 minutes comes back with a clock of its own: the reports of
// the time between, which keep coming, are right for its first frame already.
func TestSenderReportsCameraOff(t *testing.T) {
	p, _, clk := srConn(t)
	var c media.VideoClock
	send := func(rtp uint32) uint32 {
		f := media.VideoFrame{Codec: media.VP8, AU: vp8Frame(true, 300, 2), RTPTime: rtp, At: clk.Now()}
		f.RTPTime = c.Next(f) // as pkg/sigleg's cameraSink
		if err := p.sendVideo(f); err != nil {
			t.Fatal(err)
		}
		return f.RTPTime
	}
	for i := range 30 {
		send(uint32(1000 + 4500*i))
		clk.Advance(50 * time.Millisecond)
	}
	var sr *rtcp.SenderReport
	for range 7 * 60 {
		clk.Advance(time.Second)
		last := sr
		if sr = senderReport(p, clk, calleeVideoSSRC); sr == nil {
			t.Fatal("no report while the camera is off")
		}
		if last != nil && sr.RTPTime-last.RTPTime != 90000 {
			t.Fatalf("a second is %d ticks", sr.RTPTime-last.RTPTime)
		}
	}
	for i := range 30 {
		ts := send(uint32(3_000_000_000 + 4500*i))
		if d := reachedAt(sr, ts, 90000, clk.Now()); d.Abs() > time.Millisecond {
			t.Fatalf("frame %d is %v off by the last report", i, d)
		}
		clk.Advance(50 * time.Millisecond)
		sr = senderReport(p, clk, calleeVideoSSRC)
	}
}
