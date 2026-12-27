#!/bin/sh
# Regenerates the test clips, ffmpeg's moving test pattern: raw Annex-B H.264 (one SPS+PPS
# before every IDR, one slice per frame, no SEI) and, with vp8, VP8 in IVF.
#
#   scripts/make-test-video.sh [baseline|main|m7|edges|vp8]
#
# baseline (the default): cmd/rtc-bridge/testvideo.h264, wa-test -video's built-in clip,
#   2 s, looped by wa-test. The format is the one meowcaller's browser example sends
#   (WebCodecs avc1.42E01F: constrained baseline, level 3.1, 15 fps); an IDR every 15
#   frames. If you change the frame rate, change testVideoFPS in
#   cmd/rtc-bridge/videoprobe.go too.
# main: pkg/media/testdata/wa-main-320x212.h264, what a WhatsApp phone sends (m6-plan
#   §4.2; run A's recording: Main, level 1.2, 320x212, no B frames): 8 s at 15 fps, an IDR
#   every 60 frames (WhatsApp's 4 s). The pkg/media tests count on 120 frames with IDRs at
#   0 and 60.
# m7: cmd/rtc-bridge/testdata/{w360p20,w480p30,portrait,sizes}.h264, the M7 phone
#   probes (docs/m7.md block 1a, m7-plan S0a): what the VP8 stage will send. The encoder
#   arguments are D26's, taken from scripts/check-parity.sh's line (one source): CB L3.1,
#   veryfast, CRF 23 capped at 400k, x264 told fps=30 (so a slower clip gets less, as the
#   stage's output does), -g 120, so one IDR per clip or segment. w360p20: 640x360 20 fps;
#   w480p30: 640x480 30 fps; portrait: 360x640 15 fps; 4 s each. sizes: 640x360, then
#   640x480, then 360x640, 2 s each at 15 fps, each from an IDR with its own SPS. wa-test
#   loops them with -play-video FILE -video-fps N (the clip's rate). Only here,
#   -x264opts vbv-init=0.1 starts each encode with a nearly empty VBV: x264's default
#   (0.9) lets a short clip open with a burst, and the loop brings it back every 4 s, so
#   w480p30 averaged 482 kbit/s; with it the clips average what a 40 s encode does
#   (266, 401, 200 kbit/s), as the steady stage sends.
# edges: cmd/rtc-bridge/testdata/edges-w.h264 (640x360) and edges-p.h264 (360x640), 15 fps,
#   4 s, for docs/m7.md 1a's crop and turn questions: a coloured border (top red, right
#   yellow, bottom blue, left green), each side's name inside it, "UP" with an arrow in the
#   middle and a running frame number, so a phone's screenshot shows which edges are cut off
#   and which way the picture is turned. D26's encoder words, as m7. Needs ffmpeg with
#   drawtext and the DejaVu font.
# vp8: pkg/media/testdata/ec-vp8-640x360.ivf and vp8-parity.ivf (needs libvpx and Go):
#   VP8 like Element Call's simulcast layers (libvpx realtime, no lag, no alt-ref, error
#   resilient), 150 frames 320x180 then 150 frames 640x360 from a key frame, 20 fps.
#   ec-vp8-640x360.ivf has frame-count pts (1/20); vp8-parity.ivf the same frames with
#   parity pts at R = 30 (1/60) and flags at frames 37, 101 and 222 (scripts/ivfpar), the
#   clip scripts/check-parity.sh reads.
set -eu
cd "$(dirname "$0")/.."
mode=${1:-baseline}
case $mode in
baseline)
	ffmpeg -hide_banner -loglevel error -y -f lavfi -i testsrc2=size=640x480:rate=15 -t 2 \
		-c:v libx264 -profile:v baseline -level 3.1 -pix_fmt yuv420p -preset veryfast -tune zerolatency \
		-threads 1 -g 15 -keyint_min 15 -sc_threshold 0 -b:v 400k -maxrate 400k -bufsize 400k \
		-x264-params repeat-headers=1 -bsf:v filter_units=remove_types=6 \
		-f h264 cmd/rtc-bridge/testvideo.h264
	;;
main)
	mkdir -p pkg/media/testdata
	ffmpeg -hide_banner -loglevel error -y -f lavfi -i testsrc2=size=320x212:rate=15 -t 8 \
		-c:v libx264 -profile:v main -level 1.2 -pix_fmt yuv420p -preset veryfast \
		-threads 1 -bf 0 -g 60 -keyint_min 60 -sc_threshold 0 -b:v 120k -maxrate 120k -bufsize 120k \
		-x264-params repeat-headers=1 -bsf:v filter_units=remove_types=6 \
		-f h264 pkg/media/testdata/wa-main-320x212.h264
	;;
m7)
	# D26's encoder words: from -c:v to the SEI filter (check-parity.sh's line).
	enc=$(sed -n "s/^line='.* \(-c:v libx264 .* -bsf:v [^ ]*\) .*'\$/\1/p" scripts/check-parity.sh)
	[ -n "$enc" ] || { echo "no encoder arguments in scripts/check-parity.sh" >&2; exit 1; }
	d=cmd/rtc-bridge/testdata
	mkdir -p "$d"
	clip() { # out size rate seconds
		# shellcheck disable=SC2086 # $enc is split into words on purpose
		ffmpeg -hide_banner -loglevel error -y -f lavfi -i "testsrc2=size=$2:rate=$3" -t "$4" -pix_fmt yuv420p \
			$enc -x264opts vbv-init=0.1 -f h264 "$1"
	}
	set -f
	clip "$d/w360p20.h264" 640x360 20 4
	clip "$d/w480p30.h264" 640x480 30 4
	clip "$d/portrait.h264" 360x640 15 4
	t=$(mktemp -d)
	clip "$t/a.h264" 640x360 15 2
	clip "$t/b.h264" 640x480 15 2
	clip "$t/c.h264" 360x640 15 2
	cat "$t/a.h264" "$t/b.h264" "$t/c.h264" > "$d/sizes.h264"
	rm -r "$t"
	;;
edges)
	enc=$(sed -n "s/^line='.* \(-c:v libx264 .* -bsf:v [^ ]*\) .*'\$/\1/p" scripts/check-parity.sh)
	[ -n "$enc" ] || { echo "no encoder arguments in scripts/check-parity.sh" >&2; exit 1; }
	font=/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf
	d=cmd/rtc-bridge/testdata
	edges() { # out size
		b=24 # border width
		label="fontfile=$font:fontcolor=white:fontsize=28:box=1:boxcolor=black@0.6"
		vf="drawbox=x=0:y=0:w=iw:h=$b:color=red:t=fill,drawbox=x=iw-$b:y=0:w=$b:h=ih:color=yellow:t=fill"
		vf="$vf,drawbox=x=0:y=ih-$b:w=iw:h=$b:color=blue:t=fill,drawbox=x=0:y=0:w=$b:h=ih:color=green:t=fill"
		vf="$vf,drawtext=$label:text=TOP:x=(w-tw)/2:y=$b+6,drawtext=$label:text=BOTTOM:x=(w-tw)/2:y=h-$b-th-6"
		vf="$vf,drawtext=$label:text=LEFT:x=$b+6:y=(h-th)/2,drawtext=$label:text=RIGHT:x=w-$b-tw-6:y=(h-th)/2"
		vf="$vf,drawtext=$label:fontsize=44:text=^ UP ^:x=(w-tw)/2:y=(h-th)/2-30"
		vf="$vf,drawtext=$label:text=%{n}:x=(w-tw)/2:y=(h-th)/2+30"
		# shellcheck disable=SC2086 # $enc is split into words on purpose
		ffmpeg -hide_banner -loglevel error -y -f lavfi -i "color=c=gray:size=$2:rate=15" -t 4 -vf "$vf" \
			-pix_fmt yuv420p $enc -x264opts vbv-init=0.1 -f h264 "$1"
	}
	set -f
	edges "$d/edges-w.h264" 640x360
	edges "$d/edges-p.h264" 360x640
	;;
vp8)
	t=$(mktemp -d)
	vp8() { # out size bitrate seconds; a key frame every 150 frames
		ffmpeg -hide_banner -loglevel error -y -f lavfi -i "testsrc2=size=$2:rate=20" -t "$4" \
			-c:v libvpx -deadline realtime -cpu-used 8 -lag-in-frames 0 -error-resilient 1 -auto-alt-ref 0 \
			-b:v "$3" -maxrate "$3" -bufsize "$3" -g 150 -keyint_min 150 -threads 1 -f ivf "$1"
	}
	vp8 "$t/q.ivf" 320x180 100k 7.5
	vp8 "$t/h.ivf" 640x360 250k 15
	go run ./scripts/ivfpar -o pkg/media/testdata/ec-vp8-640x360.ivf -rate 20 "$t/q.ivf:0:150" "$t/h.ivf:150:300"
	go run ./scripts/ivfpar -o pkg/media/testdata/vp8-parity.ivf -parity 30 -flags 37,101,222 \
		"$t/q.ivf:0:150" "$t/h.ivf:150:300"
	rm -r "$t"
	;;
*)
	echo "usage: $0 [baseline|main|m7|edges|vp8]" >&2
	exit 2
	;;
esac
