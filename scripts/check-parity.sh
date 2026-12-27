#!/bin/sh
# Runs the M7 VP8 stage's ffmpeg line (docs/research/m7-plan.md D25/D26) in an image, on
# a VP8 IVF clip with parity pts read from stdin, and prints what the plan's keyframe
# scheme rests on: which frames came out as IDRs, no SEI, the profile and size, the
# bitrate and the CPU time.
#
#   scripts/check-parity.sh IMAGE [FPS] < pkg/media/testdata/vp8-parity.ivf
#   scripts/check-parity.sh --local [FPS] < pkg/media/testdata/vp8-parity.ivf
#
# IMAGE needs sh, ffmpeg, ffprobe, awk and mktemp (both bridge images have them);
# --local runs the same commands with this machine's ffmpeg. FPS is the clip's real
# frame rate, for the bitrate and the CPU share (default 20: the parity clip is 20 fps,
# while its pts say R = 30). Read-only: nothing is written outside a temp directory in
# the container (or here, with --local), which is removed.
#
# Expected for the parity clip (flags at frames 37, 101, 222; a VP8 key frame at 150) on
# ffmpeg 8.0.1: IDR frames 0 37 101 221 222. 221 is x264's -g 120 counted from the IDR at
# 101, one frame before the request at 222; the VP8 key frame at 150 is no IDR.
set -euf

# The line: ffmpeg's arguments for a 640x360 box (D28) at R = 30 (D26), one word per
# space, no quoting (set -f keeps the * from globbing). pkg/transcode's command builder
# must give exactly these words for that box and R; its test reads this line (S5).
line='-hide_banner -loglevel error -threads 1 -probesize 32 -analyzeduration 0 -f ivf -i pipe:0 -vf scale=640:360 -fps_mode passthrough -force_key_frames expr:eq(mod(round(t*60),2),1) -c:v libx264 -threads 1 -profile:v baseline -level:v 3.1 -preset veryfast -tune zerolatency -g 120 -bf 0 -crf 23 -maxrate 400k -bufsize 400k -forced-idr 1 -x264-params repeat-headers=1:fps=30:scenecut=0 -bsf:v filter_units=remove_types=6 -flush_packets 1 -f avi pipe:1'

# The check, run by sh in the image: $1 is the frame rate, the rest is the line.
# -benchmark would print nothing under the line's -loglevel error, so the CPU time is
# the shell's `times` (the children's user time) right after ffmpeg.
inner=$(cat <<'EOF'
set -eu
fps=$1; shift
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT
cat > "$t/in.ivf"
ffmpeg -version | head -1
ffmpeg "$@" < "$t/in.ivf" > "$t/out.avi"
times > "$t/times" # in this shell: a subshell would count its own children
cpu=$(awk 'NR == 2 { sub(/s$/, "", $1); split($1, m, "m"); print m[1] * 60 + m[2] }' "$t/times")
frames=$(ffprobe -v error -show_entries packet=size -of csv=p=0 "$t/in.ivf" | wc -l)
ffprobe -v error -show_entries packet=size,flags -of csv=p=0 "$t/out.avi" |
	awk -F, -v fps="$fps" -v frames="$frames" -v cpu="$cpu" '
	$1 > 0 { if ($2 ~ /K/) idr = idr " " (n + 0); n++; bytes += $1 }
	END {
		printf "frames in %d, out %d\n", frames, n
		printf "IDR frames:%s\n", idr
		printf "bitrate %.0f kbit/s at %d fps\n", bytes * 8 / (n / fps) / 1000, fps
		printf "cpu %.2f s for %.1f s of video (%.1f %% of one core)\n", cpu, n / fps, 100 * cpu / (n / fps)
	}'
ffmpeg -v error -i "$t/out.avi" -c copy -f h264 "$t/out.h264"
ffmpeg -v error -i "$t/out.h264" -c copy -bsf:v filter_units=pass_types=6 -f h264 "$t/sei.h264"
echo "SEI bytes $(wc -c < "$t/sei.h264")"
ffprobe -v error -show_entries stream=profile,level,width,height -of csv=p=0 "$t/out.h264" | sed 's/^/stream /'
EOF
)

fps=20
case ${1:-} in
"")
	echo "usage: $0 IMAGE [FPS] < clip.ivf   (or --local instead of IMAGE)" >&2
	exit 2
	;;
--local)
	# shellcheck disable=SC2086 # $line is split into words on purpose
	exec sh -c "$inner" sh "${2:-$fps}" $line
	;;
*)
	# shellcheck disable=SC2086
	exec docker run --rm -i --entrypoint sh "$1" -c "$inner" sh "${2:-$fps}" $line
	;;
esac
