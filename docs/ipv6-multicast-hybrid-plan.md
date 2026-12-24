# IPv6 multicast live-media plan

## Goal

Reduce relay egress for rooms with multiple viewers by sending the common live Matroska byte stream once over IPv6 multicast. Keep per-viewer QUIC for authentication, stream setup, late-join snapshots, and repair of multicast loss.

The first version keeps the existing Matroska bytes unchanged. It adds a small datagram framing layer around byte ranges; it does not demux, transcode, or remux the media.

## Current behavior

Today the publisher sends one Matroska byte stream to the relay over QUIC. The relay caches the init header and the bytes from the most recent keyframe-starting Cluster, then gives each viewer that snapshot followed by live bytes on a separate QUIC unidirectional stream. QUIC provides ordered, reliable delivery independently for each viewer.

The multicast mode keeps the publisher-to-relay path and late-join snapshot on QUIC. Only the live tail after a viewer's snapshot is delivered primarily through multicast. A viewer can still use the existing unicast-only mode.

## Proposed data flow

1. Publisher sends the stream to the relay over its existing QUIC connection.
2. Relay parses and caches Matroska as it does now. It assigns each input byte a monotonically increasing stream offset within a publisher epoch.
3. Relay sends live byte ranges in framed IPv6 UDP multicast datagrams. Each frame carries the publisher epoch, starting byte offset, payload length, and integrity check. Keep datagrams below a conservative path MTU (initial target: 1200 bytes) to avoid IP fragmentation.
4. Viewer authenticates and requests a room over QUIC, joins that room's configured multicast group, and starts buffering multicast frames.
5. After the viewer reports that its multicast socket is ready, the relay sends the normal `init + GOP snapshot` over QUIC with the publisher epoch and the exact stream offset where that snapshot ends (`cutover_offset`).
6. Viewer writes the QUIC snapshot to its output, discards buffered multicast ranges ending at or before `cutover_offset`, then drains ranges after that point in byte-offset order.
7. Viewer reports missing ranges with NACK messages on the existing bidirectional QUIC control stream. Relay replies with the missing bytes over a per-viewer QUIC unidirectional repair stream. The viewer merges repairs by epoch and byte offset.
8. If the relay has already evicted a requested range, it tells the viewer to request a fresh snapshot. The viewer switches at the next valid keyframe boundary.

The viewer buffers multicast while it receives the snapshot so that the live tail is not lost during QUIC catch-up. The epoch and cutover offset make the overlap deterministic: bytes at or before the cutover are skipped from multicast; bytes after it must be delivered in order, either from multicast or repair.

## Wire protocol

### Multicast data frame

Use a versioned fixed header with:

- protocol version and frame type;
- room/stream identifier or configured group identifier;
- publisher epoch, changed whenever a publisher starts a new Matroska stream;
- absolute byte offset in that epoch;
- payload length;
- payload bytes;
- integrity protection (at minimum a checksum; authenticated encryption is required for untrusted networks).

Offsets allow the receiver to detect duplicates, reordering, and gaps without changing the MKV byte stream. Header and payload sizes must be validated before allocation.

### QUIC control messages

Add bounded, versioned messages for:

- viewer multicast join request and ready acknowledgement;
- snapshot metadata (`epoch`, `cutover_offset`, and the existing init/GOP bytes);
- NACK byte ranges;
- repair bytes keyed by `epoch` and offset;
- `snapshot-required` when a requested range has expired;
- epoch change / publisher restart;
- orderly fallback to unicast mode.

NACK ranges are limited in size, rate-limited per viewer, and coalesced when adjacent. The relay rejects requests for future offsets or a different epoch.

## Reliability policy

The MVP uses **NACK + QUIC unicast repair**, with no FEC initially. This reuses the reliable transport already present and avoids delaying every viewer for packets that only one viewer lost.

- Receiver keeps a bounded reorder/reassembly window.
- A gap is NACKed after a short reordering grace period.
- If a repair arrives before the media deadline, merge it into the byte stream and continue.
- If repair is late, too large, or no longer in the relay cache, discard the damaged interval and request a fresh keyframe snapshot.
- NACKs use randomized backoff and per-viewer limits. The relay coalesces repeated requests for identical ranges where possible.
- Track loss and repair rates. Add optional FEC only if measurements show NACK round-trip delay causes visible interruptions. FEC adds multicast bandwidth for every viewer; repairs add unicast bandwidth only for affected viewers.

This is bounded-latency recovery, not an unconditional guarantee that every receiver gets every byte before playback. Waiting forever for a lost byte would stop live playback.

## Relay buffering

Keep a bounded recent byte-range cache for repairs. It can reuse data already retained for the broadcast ring, but the cache needs stable epoch/offset indexing because `tokio::broadcast` event indices are not media byte offsets.

Suggested first implementation:

- retain a configurable recent repair window (default aligned with the current live buffer budget);
- index entries by `(epoch, start_offset, length)`;
- reject a NACK when any requested byte has fallen out of the window;
- do not let repair handling block the publisher or multicast send path;
- bound per-viewer outstanding requests and aggregate repair egress.

The existing GOP cache stays separate: it is used for joins and resynchronization, while the repair cache covers short packet losses.

## Configuration and compatibility

Make multicast opt-in. Keep the existing QUIC unicast path as the default and fallback.

Initial server configuration should explicitly provide:

- multicast IPv6 group address;
- UDP port;
- outgoing interface/index;
- hop limit / scope policy;
- repair-cache size and NACK limits;
- whether multicast payloads are encrypted.

Do not derive multicast addresses from room names. Group allocation and routing are deployment configuration. For the first usable version, support one explicitly configured room/group mapping; general room-to-group configuration can follow.

The multicast group is not an access-control boundary. For untrusted networks, deliver a per-epoch group key through each viewer's authenticated QUIC connection and protect multicast payloads with an established AEAD implementation. Rotate the key when the publisher epoch changes. An explicitly insecure trusted-LAN mode may be useful for bring-up but must be clearly marked.

IPv6 multicast routing, MLD, host firewalls, Wi-Fi access points, and switch multicast handling must all permit the group traffic. Public Internet reachability is not assumed.

## Code areas

- `src/main.rs`: multicast socket setup, per-room/epoch offsets, fan-out sender, repair cache, control messages, client join/buffer/reassembly, CLI flags, and fallback.
- `src/ebml.rs`: continue using the existing parser for init and keyframe snapshots. Add helpers only if byte offsets need to be tied to completed Cluster boundaries.
- New module (suggested `src/multicast.rs`): frame encode/decode, validation, offset reassembly, NACK range tracking, and tests independent of real network sockets.
- `README.md`: deployment requirements, multicast mode, security behavior, troubleshooting, and examples after the protocol is implemented.

## Implementation phases

### Phase 1: protocol and in-memory model

- Define frame/control message types and maximum sizes.
- Add epoch and absolute byte offsets to relay ingest events.
- Implement datagram framing and receiver reordering with a mock datagram source.
- Verify exact byte equality across reorder, duplicate, overlap, and missing-range cases.

### Phase 2: multicast transport on one LAN

- Add opt-in IPv6 multicast sender and viewer group join with explicit interface selection.
- Implement viewer join-ready handshake and snapshot cutover.
- Test multiple viewers joining at different times and confirm each output is a valid continuous MKV stream.
- Leave repair disabled only in a clearly marked diagnostic mode; count and log gaps.

### Phase 3: QUIC NACK repair

- Add viewer NACK control reader and per-viewer QUIC repair stream.
- Add bounded recent byte-range cache and `snapshot-required` fallback.
- Test isolated loss, burst loss, reordering, duplicate packets, slow viewers, and expired repair ranges.
- Confirm one viewer's loss does not stall other viewers or the publisher.

### Phase 4: security, tuning, and operational proof

- Add per-epoch authenticated encryption for multicast payloads and key delivery over QUIC, or explicitly limit multicast mode to trusted networks until this is complete.
- Measure sender egress with one, ten, and more viewers; measure repair traffic, CPU, join time, and end-to-end delay.
- Test on the intended switch/Wi-Fi/router path; loopback alone does not validate multicast routing.
- Decide from measurements whether optional FEC is needed.

## Verification criteria

- Unicast mode remains byte-for-byte compatible with current behavior.
- A late viewer receives init + a keyframe-starting snapshot and transitions to multicast without a gap or duplicate bytes.
- The reconstructed output is byte-identical to the source interval when no packet loss occurs.
- Injected losses are either repaired over QUIC or trigger a clean keyframe resync; they never silently produce a gapped MKV stream.
- Publisher restart changes epoch and causes viewers to get a new init/snapshot before accepting new-epoch multicast data.
- A slow or disconnected viewer does not block the multicast sender or other viewers.
- Multicast mode reduces relay media egress from approximately `bitrate × viewer_count` toward one multicast copy per routed branch, plus per-viewer repair traffic.

## Main risks

- Multicast may be filtered or rate-limited by Wi-Fi and enterprise networks.
- Missing a Matroska byte can corrupt parsing until the byte is repaired or the viewer resynchronizes.
- NACK bursts can create feedback and repair traffic spikes; rate limits and coalescing are required.
- Per-viewer encryption keys do not directly protect one shared multicast packet; group key distribution and rotation are needed.
- Supporting arbitrary rooms requires explicit group allocation and lifecycle management.
- The current QUIC broadcast loop and per-viewer stream assumptions need refactoring; this is a substantial feature, not a socket swap.
