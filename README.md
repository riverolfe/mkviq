# mkviq

Live Matroska over QUIC. A relay takes a live `.mkv` byte stream from a publisher and fans it out to viewers per room. Viewers joining mid-broadcast get a cached EBML/Tracks init header plus every Cluster since the last video keyframe, then live bytes — no grey screen, no gap. Viewer connections outlive publishers; a publisher can reconnect later.

Rust, `quinn` (QUIC) + `rustls` + `rcgen` (self-signed cert) + `tokio`. No transcoding, no repackaging: bytes are forwarded as Matroska.

## Usage

```sh
# macOS / Linux (relay + publisher + viewers)
cargo build --release
./target/release/mkviq serve 4433 SECRET                        # 1. relay (writes ./mkviq.cert for clients to pin)
ffmpeg -re -i movie.mkv -map 0:v:0 -map 0:a? -c copy -f matroska - \
  | ./target/release/mkviq publish localhost:4433 live SECRET   # 2. publisher: .mkv in, live Matroska out, no transcode
./target/release/mkviq view localhost:4433 live SECRET | mpv -  # 3. native viewer (join any time)
./target/release/mkviq web-view localhost:4433 live SECRET      # 4. browser viewer: open the printed URL in Chrome
```

Sources must be Matroska (`.mkv`/`.webm`): `-c copy` into `-f matroska` forwards the original packets; other containers/codecs need a Matroska remux or transcode first.

```bat
:: Windows (extract mkviq.exe + mkviq.cert + mkviq.key to one folder; use cmd.exe, not PowerShell 5.1)
mkviq.exe serve 4433 SECRET
demo.cmd movie.mkv            :: relay + publisher + view | mpv -
demo.cmd movie.mkv --web      :: same, browser player instead of mpv
mkviq.exe view 192.168.50.43:4433 live SECRET mkviq.cert | mpv -
:: viewer on Windows against a relay running on a Mac (LAN, or a Tailscale IP when off-LAN)
```

```sh
# Phone browser viewing a relay on the Mac (WebCodecs needs HTTPS)
./target/release/mkviq serve 4433 SECRET
ffmpeg -re -i movie.mkv -map 0:v:0 -map 0:a? -c copy -f matroska - \
  | ./target/release/mkviq publish localhost:4433 live SECRET
./target/release/mkviq web-view localhost:4433 live SECRET --http-port 8788
tailscale serve --bg 8788      # HTTPS for the player page
# on the phone (Tailscale connected; Wi-Fi or mobile data):
#   https://<mac>.<tailnet>.ts.net/<secret>
# same LAN only: run web-view on the Windows box pointed at the Mac relay and open
#   its printed http://127.0.0.1:8765/<secret> (localhost is a secure context)
```

Args:

- `serve <port> <token> [--buffer-mb N] [--max-init-mb N] [--idle-sec N]` — UDP port. `--max-init-mb` (default 64) caps the cached pre-Cluster Matroska header (EBML/Segment headers + Info/Tracks/Tags/Chapters/Attachments/Void before the first Cluster); a larger init is rejected (`Matroska init exceeds N MB`). One publisher per room at a time; a second concurrent publisher is rejected. Prints `mkviq relay listening on udp :<port>` and saves the cert to `./mkviq.cert`. `--buffer-mb` sizes the per-room live broadcast ring (default 4 MB); a viewer that falls further behind than this is disconnected. 64 MB ≈ 50–60 s of pause at 9–10 Mbps. `--idle-sec` (default 300) caps publisher silence once streaming; incoming FFmpeg streams can pause tens of seconds between flushes.
- `publish|view <host:port> <room> <token> [cert]` — cert path defaults to `./mkviq.cert`. `view` also accepts `[--spool-mb N]`: a disk-backed ring in `/tmp` (auto-removed) that lets `view` keep draining the live stream while the player's stdout is blocked (paused); pause budget = spool + relay live buffer. `view --record FILE` also writes the output stream (exactly what the player receives) to FILE (a normal growing `.mkv`, playable while streaming; a jump splice is recorded cleanly at a Cluster boundary).
- `web-view <host:port> <room> <token> [cert] [--http-port N] [--bind ADDR]` — connects as a normal QUIC viewer and exposes the received Matroska bytes as a forward-only HTTP response on `127.0.0.1` (default port 8765; `--bind 0.0.0.0` listens on the LAN and prints the LAN IP). It prints two random, private URLs: `/<secret>` serves a self-contained browser player (Chrome, click Play) built on [mediabunny](https://mediabunny.dev) + WebCodecs (loaded from jsDelivr via an import map), decoding video to canvas and audio via Web Audio, with mediabunny's `@mediabunny/ac3` WASM decoder registered so E-AC-3/AC-3 audio (DDP5.1) plays too; it lists decodable audio tracks (name · language · codec, `(default)` per TrackDisposition) in a picker — switching re-joins the live stream (forward-only, no seek back) — plus a Pause button that freezes the frame and mutes, then resumes at the live edge (no back-buffer; true pause needs a spooling viewer). `/<secret>.mkv` is the raw Matroska stream (e.g. for Movi Player). Live Matroska has no Content-Length and needs no seeking — mediabunny falls back to sequential streaming. Each stream URL accepts one viewer connection; the media bytes are not remuxed; the helper exits 10 s after its stream client disconnects (the player and raw stream both count). Requires internet access for the mediabunny CDN import. WebCodecs needs a secure context: `localhost` works, but a phone/browser on another machine needs HTTPS (e.g. `tailscale serve --bg 8788` proxying the local port, then open `https://<machine>.<tailnet>.ts.net/<secret>`).
- **Jump to live edge** (`view --spool-mb N` only): send `SIGUSR1` to the `mkviq view` process (`kill -USR1 $(pgrep -f 'mkviq view')`). `view` opens a fresh join, drops the queued spool backlog from the next Cluster boundary at/after the player position, and splices in a keyframe Cluster whose Timecode is past the old stream's end (same Tracks assumed; if Tracks changed it appends a new Matroska stream instead). The output stays a valid, monotonic Matroska stream — the player just watches from the live edge again. Takes effect once the player is consuming; if Tracks are unchanged no EBML re-init is sent. The fresh join waits up to 30 s for a live keyframe; if none arrives (publisher offline) `view` exits with an error instead of hanging. In direct pipe mode (no `--spool-mb`) `SIGUSR1` is not handled (default process signal).
- `publish` reads the Matroska stream from stdin; `view` writes it to stdout until killed.

## Cross-compiling for Raspberry Pi (from macOS)

Plain `cargo build` on macOS only produces a macOS binary — you cannot run the Linux binary on the Mac, but you **can** cross-compile it there. The repo ships a zig-based setup (no Linux cross-gcc or Docker needed): zig provides the aarch64 libc headers and linker, `ring`'s C/asm is compiled by `zig cc`.

Prereqs (macOS):

```sh
brew install zig                              # C compiler/linker + glibc sysroot for cross builds
rustup target add aarch64-unknown-linux-gnu   # or armv7-unknown-linux-gnueabihf for 32-bit Pi OS
./cross/build-linux.sh                        # -> target/aarch64-unknown-linux-gnu/release/mkviq
./cross/build-linux.sh armv7-unknown-linux-gnueabihf   # 32-bit Pi OS
```

`cross/build-linux.sh` sets `CC_<target>`, `AR_<target>` and the cargo linker to `cross/zig-cc` (a `zig cc` wrapper that strips the Rust target triple and rustc's `-Wl,--fix-cortex-a53-843419` flag, which zig's lld rejects) and links against glibc 2.28 — runs on Pi OS bullseye (2.31), bookworm (2.36) and newer. Output is a 3 MB stripped aarch64 ELF, dynamically linked (`/lib/ld-linux-aarch64.so.1`).

Deploy: `scp target/aarch64-unknown-linux-gnu/release/mkviq pi@raspberrypi:` and run it there (cert file `mkviq.cert` is generated on first `serve`, or copy it alongside). You can't run `cargo test` for the Pi build on the Mac (no qemu), so functional verification has to happen on the board; native `cargo test` still covers the logic on the Mac.

Notes for Pi Zero 2 W: use 64-bit Raspberry Pi OS Lite; the relay itself is light (~1–2 ms forwarding, well under a core at 720p), but 2.4 GHz Wi-Fi (~20–35 Mbps real) limits concurrent viewers and software x264 encoding on the 4×A53 is only about real-time at 720p30 — prefer `-c:v copy`/hardware encode or 480p when publishing from the Pi.

## Cross-compiling for Windows (from macOS)

```sh
brew install mingw-w64
rustup target add x86_64-pc-windows-gnu
./cross/build-windows.sh    # -> target/x86_64-pc-windows-gnu/release/mkviq.exe
```

Same CLI as the Unix build (spool file I/O uses `seek_read`/`seek_write`, random secrets come from `ring`). Differences: SIGUSR1 jump-to-live is Unix-only, so on Windows `view --spool-mb` pauses/buffers but cannot jump (no ignored handler is installed either); `mkviq.key`/spool file 0600 permissions are Unix-only. `view ... | mpv -` and local `web-view` (localhost is a secure context for the browser player) work as on Unix; Windows Defender Firewall will ask once for UDP access on `serve`. The `.exe` is built on the Mac but must be smoke-tested on a Windows box (verified: `mkviq.exe view ... | mpv -` plays video with E-AC-3 audio).

## How it works

- **Transport**: one QUIC connection per client (ALPN `mkviq`). The client opens a bidirectional stream and sends one handshake line `<P|V> <room> <token>\n` (read byte-by-byte, max 256 bytes). Token is compared in constant time; bad token, bad role, or invalid room (must be 1–64 chars of `[A-Za-z0-9_-]`) closes the connection before any media flows. Rooms are independent relays in a `HashMap`, created on demand by either role.
- **Publisher → relay**: the stream is parsed as EBML top-level elements. Everything before the first Cluster (`EBML` header + unknown-size `Segment` header + `Info`/`Tracks`/…) is cached as **init**; `Tracks` is parsed only to find the video TrackNumber (TrackType 1).
- **Clusters stream through**: each Cluster header + payload is forwarded in 4 KB chunks *as it arrives* — the relay never waits for a whole Cluster. Keyframe status is decided incrementally from the first video block (`keyframe_status`: SimpleBlock flag `0x80`, or BlockGroup without ReferenceBlock), up to a 1 MB prefix; if undecided by then it is assumed non-keyframe.
- **GOP snapshot**: the raw bytes since (and including) the last keyframe-starting Cluster. Snapshot updates and the matching broadcast happen under the same lock, so a joiner never misses or duplicates a chunk; a keyframe-starting Cluster truncates the snapshot to itself. Note FFmpeg's live Matroska muxer emits time-limited Clusters (~140 ms), only some of which start with a video keyframe.
- **Viewer**: gets `init` + GOP snapshot on one unidirectional stream, then live chunks in order. Joining after a publisher stopped still yields the snapshot, then waits for the next publisher. Output is released at complete-Cluster boundaries (one Cluster held back), so a dropped connection never leaves a partial Cluster in the player's stream. If the viewer connection drops (network loss, slow-viewer disconnect, relay restart), `view` reconnects with exponential backoff and splices the next live keyframe Cluster onto the old timeline (same Tracks; a driver/Tracks change appends a new init), just like a live-edge jump; it keeps retrying until the stream returns.
- **Reconnect**: broadcast events are `Event::Init(bytes) | Event::Chunk(bytes)`. Publisher disconnect closes nothing for viewers. The next publisher's first Cluster is checked against the room stream's signature (`ebml::stream_signature`: Tracks entries minus volatile TrackUID/Name, plus Info TimecodeScale). If it matches, the relay keeps the existing `init`/GOP snapshot and splices the new Clusters into the same Matroska Segment: it parses each Cluster's leading Timecode (skipping an optional ffmpeg CRC-32 child), rewrites the first new Cluster's Timecode to `base` (last emitted Timecode + last Cluster spacing) and later ones by the same offset (so a nonzero local start still continues the old timeline), adjusting the Cluster size header to match, dropping the stale CRC-32. Live and late-joining viewers see one continuous, monotonic stream with no second EBML header. If the signature differs, the reconnect's first Cluster is not a keyframe (or has no rewritable leading Timecode), or the previous publisher died mid-Cluster, the relay falls back to the previous behavior: it broadcasts the new `Init`, so the viewer byte stream becomes two concatenated Matroska streams.
- **Jump-to-live details**: a byte-wise EBML tracker (`ClusterTracker`) follows top-level elements and each Cluster's Timecode; on `SIGUSR1`, if a completed old Cluster boundary lies at/after the consumer position, the spool is truncated there (`Spool::truncate_to`) so queued backlog is dropped; otherwise the old stream is cut at its next Cluster end. The fresh join skips snapshot Clusters until the first keyframe with Timecode >= old last Cluster start + previous Cluster spacing, then the Cluster is buffered whole (~tens of KB) and spliced under the existing Tracks header. Recording (`--record`) mirrors the viewer output, so across a Tracks-unchanged jump it is one continuous, monotonic `.mkv`; only a Tracks-changed jump appends a new EBML/Segment header (concatenated streams).
- **Slow viewers / pause**: the relay's per-room broadcast ring is sized by `--buffer-mb` (default 4 MB ≈ 1024 chunks). A viewer more than that behind is disconnected with an error rather than sent a gapped stream (a gap corrupts playback); rerunning the viewer gets a fresh GOP snapshot. For longer pauses, run `view --spool-mb N`: a producer task keeps reading QUIC into a fixed-size disk ring (64 KB pwrite/pread chunks, wraps) while the stdout-writing consumer may stall; once the player resumes it drains the backlog and playback continues with no gap or disconnect. Total pause budget ≈ spool + relay buffer (e.g. 128 MB spool + 64 MB relay ≈ 2.5–3 min at 9.4 Mbps).
- **Bounds**: handshake, waiting for the handshake stream, and the wait for the first Cluster header are capped at 5 s; once streaming, a publisher idle for 300 s (`--idle-sec`) is dropped — a stalled publisher releases its room slot; a single buffered element payload is capped at 16 MB; the complete cached init header is capped at `--max-init-mb` (default 64 MB); the GOP snapshot is capped at 16 MB (past that it is cleared and refilled from the next Cluster boundary — framing stays valid, joiners wait for the next keyframe).
- **Publisher lifecycle**: one publisher per room at a time (`active` flag); a second concurrent publisher is rejected with an error close reason. State is only swapped in once the first Cluster arrives, so a bad handshake or garbage stream cannot wipe the room snapshot. Error closes use QUIC error code 1 and the client surfaces them.
- **TLS**: relay generates a self-signed cert for `localhost` on first start and saves the cert DER to `mkviq.cert` plus its PKCS#8 key to `mkviq.key` (mode 0600); later starts reuse that identity so viewers pinned to the cert keep working after a relay restart. Clients pin `mkviq.cert` as their only trust anchor (no skip-verify).

## Layout

- `src/ebml.rs` — EBML vint/element reader, streaming header reader, Tracks/video-track parser, incremental `keyframe_status`.
- `src/main.rs` — CLI, QUIC/TLS setup, relay (`ingest`, `ingest_cluster`, `feed`, `pump`), clients, tests.
- `cross/` — `build-linux.sh` + `zig-cc`/`zig-ar` wrappers for cross-compiling to aarch64/armv7 Linux from macOS; `build-windows.sh` for `x86_64-pc-windows-gnu` with mingw-w64.
- `bench/` — latency measurement scripts; `demo.sh` — live demo (mpv by default, `--vlc` for VLC); `demo.cmd` — Windows demo (`demo.cmd <video-file> [--web]`, mpv or browser).

## Testing, measurements and limits

See [TESTING.md](TESTING.md) for the test list, latency measurements and deliberate limits.
