# mkviq

<img src="assets/mkviq-logo.svg" alt="mkviq streaming mark" width="116">

Live Matroska over QUIC. A relay accepts one publisher per room and fans the stream out to viewers. Late joiners receive the Matroska header, a recent keyframe snapshot, and then live data. The media bytes are forwarded without transcoding or repackaging.

Built with Rust, Tokio, Quinn (QUIC), rustls, and rcgen (self-signed certificates).

## Quick start

Run the relay, publisher, and viewer in separate terminals. Replace `SECRET` with the same private token in each command. The relay creates `mkviq.cert` on first start; clients use it to authenticate the relay.

Build once:

```sh
cargo build --release
```

**Terminal 1 — relay**

```sh
./target/release/mkviq serve 4433 SECRET
```

**Terminal 2 — source and publisher**

This example reads a file in real time, copies its existing codecs into a live Matroska stream, and sends that stream to the relay:

```sh
ffmpeg -re -i movie.mkv -map 0:v:0 -map 0:a? -c copy -f matroska - \
  | ./target/release/mkviq publish localhost:4433 live SECRET
```

**Terminal 3 — choose a viewer**

For a native player:

```sh
./target/release/mkviq view localhost:4433 live SECRET | mpv -
```

For the browser player, start `web-view` and open the player URL it prints:

```sh
./target/release/mkviq web-view localhost:4433 live SECRET
```

The browser player uses Mediabunny and WebCodecs. The printed `.mkv` URL is the raw forward-only stream and can also be opened in another compatible player, such as Movi Player.

The input must be Matroska (`.mkv` or `.webm`). For another container, remux or transcode it to Matroska first. `-c copy` preserves the encoded audio/video packets when FFmpeg supports the input codecs.

### Windows

Extract `mkviq.exe`, `mkviq.cert`, and `mkviq.key` into one folder. In `cmd.exe`, use the included demo script to start a relay, publisher, and viewer together:

```bat
demo.cmd movie.mkv
demo.cmd movie.mkv --web
```

To join a relay running on another machine:

```bat
mkviq.exe view 192.168.50.43:4433 live SECRET mkviq.cert | mpv -
```

### Phone browser

WebCodecs requires a secure browser context. `localhost` qualifies, but a phone opening the Mac's plain HTTP address does not. One option is to proxy the local player through Tailscale Serve:

```sh
./target/release/mkviq web-view localhost:4433 live SECRET --http-port 8788
tailscale serve --bg 8788
```

With Tailscale connected, open `https://<mac>.<tailnet>.ts.net/<secret>` on the phone. For another computer on the same LAN, run `web-view` on that computer and open the printed localhost URL there.

## Architecture

<img src="assets/architecture.svg" alt="mkviq architecture: MKV source and FFmpeg, mkviq publish, QUIC to mkviq serve relay, QUIC to mkviq view/mpv and mkviq web-view/browser player">

`publish`, `view`, and `web-view` each connect to the relay as a QUIC client. The relay sends each viewer its own ordered stream, including the header, a recent keyframe snapshot, and live Clusters. `web-view` bridges its QUIC stream to local HTTP; the browser fetches the player page and raw Matroska response separately.

## Matroska container layers

Matroska is an EBML container. It describes tracks and groups encoded packets into time-stamped Clusters; it does not itself encode the video or audio.

<img src="assets/matroska-layers.svg" alt="Matroska container layers: EBML header, Segment, Info, Tracks, optional metadata and Clusters">

For a live stream, the Segment may have unknown length and continue indefinitely. `mkviq` parses enough EBML structure to cache the header, identify the video track, and recognize keyframe-starting Clusters. It forwards the original bytes and does not decode or re-encode packets.

## Command reference

### Relay

```text
mkviq serve <port> <token> [--buffer-mb N] [--max-init-mb N] [--idle-sec N]
```

- Listens for QUIC on the given UDP port and writes `mkviq.cert` plus `mkviq.key` on first start.
- `--buffer-mb N` sets the per-room live ring (default 4 MB). A viewer that falls farther behind is disconnected rather than sent a corrupted, gapped stream. 64 MB is roughly 50–60 seconds at 9–10 Mbps.
- `--max-init-mb N` caps the cached pre-Cluster header (default 64 MB).
- `--idle-sec N` sets the publisher silence limit after streaming starts (default 300 seconds).
- Only one publisher can be active in a room at a time.

### Publisher

```text
mkviq publish <host:port> <room> <token> [cert]
```

Reads a Matroska byte stream from stdin. The certificate defaults to `./mkviq.cert`.

### Native viewer

```text
mkviq view <host:port> <room> <token> [cert] [--spool-mb N] [--record FILE]
```

Writes the received Matroska stream to stdout. The certificate defaults to `./mkviq.cert`.

- `--spool-mb N` adds a disk-backed pause buffer so a player can stop reading stdout without stopping the network receiver.
- `--record FILE` saves exactly the bytes sent to stdout.
- On Unix, send `SIGUSR1` to a spooled `view` process to discard queued playback and jump to a fresh live keyframe. Without `--spool-mb`, SIGUSR1 is not handled. Windows does not support this signal-based jump.

### Browser viewer

```text
mkviq web-view <host:port> <room> <token> [cert] [--http-port N] [--bind ADDR]
```

Connects as a normal QUIC viewer and serves a local player page plus a raw `.mkv` URL. The player decodes video with WebCodecs and audio with Web Audio; Mediabunny's AC-3 decoder adds AC-3/E-AC-3 support. Audio tracks that the browser can decode appear in a selector. Changing tracks rejoins the live stream. Pause freezes the picture and mutes; Resume makes a fresh request and joins from the relay's current GOP snapshot. There is no back-buffer or seek-back support.

- `--http-port N` changes the local HTTP port (default 8765).
- `--bind ADDR` changes the listen address. `0.0.0.0` exposes the helper on the LAN; anyone with its printed URL can watch.
- The player imports Mediabunny from jsDelivr, so it needs internet access to load the library.
- For a phone on another device, use HTTPS as described above; WebCodecs needs a secure context.

## How the stream is handled

- **Transport:** one QUIC connection per client, using ALPN `mkviq`. The client sends `<P|V> <room> <token>\n` on a bidirectional stream. Invalid role, room, or token is rejected before media flows. Tokens are compared in constant time.
- **Init and keyframe snapshot:** the relay caches bytes before the first Cluster as the Matroska init. It keeps bytes from the most recent keyframe-starting Cluster onward, so a late viewer has decoder setup plus a usable starting point.
- **Streaming:** Cluster data forwards in 4 KB chunks as it arrives. The relay does not wait for a whole Cluster before sending it.
- **Viewer boundaries:** output is released at complete-Cluster boundaries. If a viewer falls behind the relay ring, it is disconnected rather than given a damaged stream.
- **Reconnects:** viewers reconnect with backoff and splice at a keyframe. When publisher Tracks match, the relay rebases Cluster Timecodes so the stream remains monotonic. If Tracks differ, it starts a concatenated Matroska segment.
- **Live-edge jump:** a spooled native viewer truncates its queued bytes at a Cluster boundary, rejoins, then waits for a keyframe at or after the old playback timeline. If Tracks are unchanged, the new Cluster is spliced under the existing header.
- **TLS:** the relay creates a self-signed certificate and stores it in `mkviq.cert`; clients pin this certificate instead of skipping verification. The private key is stored as `mkviq.key` with owner-only permissions on Unix.

## Project layout

- `src/ebml.rs` — EBML reader, Matroska Tracks/video-track parsing, and incremental keyframe detection.
- `src/main.rs` — CLI, QUIC/TLS setup, relay, viewer clients, and tests.
- `cross/` — cross-compilation scripts and Zig/MinGW wrappers. See [Cross-compiling](docs/cross-compiling.md).
- `bench/` — latency measurement scripts.
- `demo.sh` / `demo.cmd` — one-command demos for Unix-like systems and Windows.

## Testing and limits

See [TESTING.md](TESTING.md) for the test list, latency measurements, and deliberate limits.
