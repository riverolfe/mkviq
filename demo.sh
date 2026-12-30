#!/bin/bash
# Live demo: relay + ffmpeg publisher + viewer (joins mid-stream).
# usage: ./demo.sh [--mpv|--vlc] [video-file ...]
# Files play one after another; each movie gets its own relay, publisher,
# viewer and player (movies with different Tracks cannot share one stream).
# mpv is the default player; --vlc selects VLC (forced to --demux avformat:
# VLC's native mkv demuxer needs a seekable input and fails on stdin pipes).
# Default playlist: up to three .mkv files from $DEMO_DIR (default ~/Movies),
# remuxed with -c copy (no transcode) and paced to realtime with -re.
# Needs ffmpeg/ffprobe and mpv (or vlc) in PATH; VLC_BIN overrides the VLC path.
set -eo pipefail
set -m # job control: each background pipeline gets its own process group
cd "$(dirname "$0")"
BIN=./target/release/mkviq
[ -x "$BIN" ] || cargo build --release
command -v ffmpeg >/dev/null || { echo "ffmpeg not found" >&2; exit 1; }

PLAYER=mpv
POS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --mpv) PLAYER=mpv ;;
    --vlc) PLAYER=vlc ;;
    -*) echo "unknown flag: $1" >&2; exit 1 ;;
    *) POS+=("$1") ;;
  esac
  shift
done
if [ ${#POS[@]} -eq 0 ]; then
  shopt -s nullglob
  POS=("${DEMO_DIR:-$HOME/Movies}"/*.mkv)
  shopt -u nullglob
  POS=("${POS[@]:0:3}")
fi
if [ ${#POS[@]} -eq 0 ]; then
  echo "usage: ./demo.sh [--mpv|--vlc] [video-file ...]   (or set DEMO_DIR, default ~/Movies)" >&2
  exit 1
fi
for f in "${POS[@]}"; do
  [ -f "$f" ] || { echo "missing file: $f" >&2; exit 1; }
done
if [ "$PLAYER" = vlc ]; then
  if [ -z "${VLC_BIN:-}" ]; then
    if command -v vlc >/dev/null; then VLC_BIN=$(command -v vlc)
    elif [ -x /Applications/VLC.app/Contents/MacOS/VLC ]; then VLC_BIN=/Applications/VLC.app/Contents/MacOS/VLC
    fi
  fi
  [ -n "${VLC_BIN:-}" ] && [ -x "$VLC_BIN" ] || { echo "VLC not found (install vlc in PATH or set VLC_BIN)" >&2; exit 1; }
  echo "Note: VLC's native mkv demuxer needs a seekable input, so stdin pipes use its bundled libavformat demuxer (--demux avformat); it can still glitch ~1s when joining live. Use --mpv (or play a --record file in VLC) if you see it."
  PLAYER_CMD=("$VLC_BIN" --demux avformat - --no-video-title-show)
else
  command -v mpv >/dev/null || { echo "mpv not found (use --vlc)" >&2; exit 1; }
  PLAYER_CMD=(mpv -)
fi

PUB= SRV= VIEW_PG= PUB_PG=
cleanup() {
  [ -n "$PUB_PG" ] && kill -- -$PUB_PG 2>/dev/null || true
  [ -n "$SRV" ] && kill $SRV 2>/dev/null || true
  [ -n "$VIEW_PG" ] && kill -- -$VIEW_PG 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

REC_ARGS=()
[ -n "$RECORD" ] && REC_ARGS=(--record "$RECORD")
echo "$PLAYER demo running. Jump back to live after pausing: kill -USR1 \$(pgrep -f 'mkviq view')"

n=0
for FILE in "${POS[@]}"; do
  n=$((n + 1))
  echo "=== playing $n/${#POS[@]}: $(basename "$FILE") ==="
  # Header-only scan: list every track before streaming (~20 ms).
  echo "found tracks:"
  ffprobe -v error -show_entries stream=index,codec_type,codec_name:stream_tags=language \
    -of compact "$FILE" 2>/dev/null | sed 's/^stream|//; s/|/  /g' | sed 's/^/  /' || true

  # 64 MB relay ring + 128 MB view-side spool: player can pause for ~2+ minutes at 9.4 Mbps.
  # Fresh relay per file so the next viewer never gets the previous movie's snapshot.
  "$BIN" serve 4433 demo --buffer-mb "${BUFFER_MB:-64}" > /tmp/mkviq-demo-serve.log 2>&1 &
  SRV=$!
  sleep 0.5
  kill -0 "$SRV" 2>/dev/null || { echo "relay failed to start (port 4433 in use?) — see /tmp/mkviq-demo-serve.log" >&2; exit 1; }

  # -re paces to realtime; -c copy keeps the original H.264 + audio + all
  # embedded subtitle tracks. -max_interleave_delta 1s stops the muxer holding the
  # first Cluster for ~10s while waiting for a sparse subtitle stream.
  # ffmpeg 9.1 ignores -re when a subtitle stream is mapped from the same input,
  # so subtitles come from a second (unpaced) input of the same file.
  ffmpeg -nostdin -hide_banner -loglevel error -re -i "$FILE" -i "$FILE" \
    -map 0:v:0 -map 0:a? -map 1:s? -max_interleave_delta 1000000 \
    -c copy -f matroska - 2>/dev/null | "$BIN" publish localhost:4433 live demo &
  PUB=$!
  PUB_PG=$(ps -o pgid= -p "$PUB" | tr -d ' ')
  sleep 2 # viewer joins mid-broadcast

  # Viewer | player in its own process group so killing the group closes both.
  "$BIN" view localhost:4433 live demo --spool-mb "${SPOOL_MB:-128}" "${REC_ARGS[@]}" 2>/dev/null | "${PLAYER_CMD[@]}" &
  PLAYER_PID=$!
  VIEW_PG=$(ps -o pgid= -p "$PLAYER_PID" | tr -d ' ')

  # Move on when the movie ends (publisher exits), the player exits, or the
  # viewer dies (player closed its stdin, e.g. VLC window closed while the
  # VLC process itself stays alive). Then stop this movie's viewer/player/relay.
  while kill -0 $PUB 2>/dev/null && kill -0 $PLAYER_PID 2>/dev/null && kill -0 $VIEW_PG 2>/dev/null; do
    sleep 0.2
  done
  kill -- -$VIEW_PG 2>/dev/null || kill $PLAYER_PID 2>/dev/null || true
  kill -- -$PUB_PG 2>/dev/null || kill $PUB 2>/dev/null || true
  kill $SRV 2>/dev/null || true
  wait 2>/dev/null || true
  PUB= SRV= VIEW_PG= PUB_PG=
  sleep 0.3
done
