# Testing, measurements and limits

## Tests

`cargo test` — 40 tests:

- `tests::gop_buf_snapshot_and_drain` — chunked GOP buffer length bookkeeping, snapshot concatenation, whole- and partial-chunk `drain_front`, and snapshot survival across `clear`.
- `tests::splice_min_tc_handles_missing_last_tc` — reconnect/jump min Timecode is 0 when no Cluster was played (accepts TC 0), else last TC + spacing.
- `ebml::tests::parses_tracks_and_keyframes` — video track 1, keyframe/delta detection, partial cluster undecided.
- `ebml::tests::stream_signature_ignores_volatile_fields` — TrackUID/DateUTC changes ignored; CodecPrivate and TimecodeScale changes detected.
- `ebml::tests::parses_and_rewrites_cluster_timecode` — Timecode parse/rewrite including a CRC-32-prefixed Cluster and a widened Timecode value.
- `tests::relay_midstream_join` — publisher → relay → mid-stream viewer, plus a late viewer joining after publisher ended.
- `tests::slow_viewer_is_disconnected_not_gapped` — lagged receiver gets nothing; normal receiver streams in order.
- `tests::auth_and_room_isolation` — wrong token rejected; room B never sees room A's stream; room A receives it.
- `tests::viewer_survives_publisher_reconnect` — viewer stays connected across publisher 1 → gap → publisher 2; compatible Tracks are spliced into one stream (no second init, Timecodes rebased and monotonic).
- `tests::reconnect_tracks_changed_appends_new_init` — different CodecPrivate still appends a second EBML/Segment header.
- `tests::reconnect_late_viewer_gets_continuous_snapshot` — late joiner after a splice gets init + GOP snapshot with rebased Timecodes.
- `tests::reconnect_without_leading_timecode_falls_back` — unrewritable Cluster falls back to a new Matroska stream.
- `tests::reconnect_non_keyframe_first_cluster_falls_back` — a non-keyframe first Cluster on reconnect starts a new segment.
- `tests::truncated_cluster_forces_new_segment` — a publisher dying mid-Cluster makes the next publisher start a new segment.
- `tests::mid_cluster_publisher_death_resets_connected_viewer` — connected viewers are reset on mid-Cluster death and reconnect cleanly to the next publisher's new segment.
- `tests::second_publisher_rejected_and_bad_stream_preserves_snapshot` — concurrent second publisher is rejected; a rogue non-Matroska publisher is rejected and leaves the cached snapshot intact for late joiners.
- `tests::oversized_element_rejected_relay_survives` — a declared 4 GB element is rejected before allocation and the relay keeps serving.
- `tests::buffer_mb_maps_to_ring_events` — `--buffer-mb` to broadcast-ring capacity mapping.
- `tests::spool_ring_wraps_and_survives_paused_consumer` — disk spool wraps >6× its size, blocks the producer while the consumer is "paused", and delivers the exact byte stream on resume.
- `tests::cluster_tracker_finds_cluster_boundaries` — byte-wise EBML tracker reports exact Cluster ends.
- `tests::cluster_tracker_descends_known_size_segment` — tracker descends into a known-size Segment.
- `tests::snapshot_waits_for_keyframe` — viewers get nothing until the snapshot starts with a keyframe.
- `tests::publish_reports_rejection_with_silent_stdin` — publisher surfaces relay rejection instead of blocking on stdin.
- `tests::fresh_join_times_out_without_live_keyframe` — jump-to-live times out instead of hanging when no live keyframe arrives.
- `tests::viewer_reconnects_direct_pipe` — direct-pipe viewer reconnects after the relay drops it and splices the next keyframe onto the old timeline.
- `tests::viewer_reconnects_with_spool` — same reconnect + splice in spool mode.
- `tests::viewer_retries_initial_join_after_relay_restart` — a viewer waiting for its first stream retries after the relay restarts instead of exiting.
- `tests::cert_identity_roundtrips` — a saved cert + PKCS#8 key rebuilds the TLS config; an invalid key is rejected.
- `tests::token_validation` — `serve` rejects empty, whitespace, or >189-byte tokens that could never complete a handshake.
- `tests::view_record_writes_received_stream` — `view --record` file equals the live stream bytes.
- `tests::spool_truncate_drops_queued_backlog` — jump truncation drops queued bytes, rejects going behind the consumer, and subsequent pushes continue at the cut offset.

Real pipeline (ffmpeg 9.1 `-re` → `mkviq publish` → `mkviq view` joined mid-stream): `ffprobe` shows h264+aac, `ffmpeg -f null -` decode exit 0, `mpv` exit 0, 180/180 video packets, zero PTS gaps. Reconnect run (publisher 1, gap, publisher 2, one viewer) delivers both segments on one connection (2 EBML headers in output).

## Measurements

Scripts live in `bench/` (run from the project dir, they use `../target/release/mkviq`):

```sh
bench/pipe_latency.sh    # ffmpeg stdout -> mkviq publish -> relay -> mkviq view stdout
bench/paced_latency.sh   # paced synthetic publisher, measures relay forwarding delay
```

- `pipe_latency.sh` tees ffmpeg's live Matroska output through a timestamping parser (`bench/tee.py`, forwards bytes unchanged) → `mkviq publish` → relay → `mkviq view` → `bench/view_measure.py`; `bench/compare.py` pairs Cluster Timecodes and reports arrival(pub) − arrival(viewed) for live (non-catch-up) Clusters. Latest 3 runs (640×360, 30 fps, `-g 30`, viewer joins at 2 s, 14 s stream): median 1.2–1.3 ms, mean 1.2–1.5 ms, p90 1.7–1.9 ms, max 2.2–10.7 ms (91 live clusters/run). This is the whole mkviq path on loopback; it excludes ffmpeg encode and player buffering (VLC's own cache is ~1 s by default).
- `paced_latency.sh` uses `bench/pub_paced.py` (30 Clusters, each 200 ms apart, bytes trickling over 100 ms in two pieces) and `bench/measure.py`; latest 3 runs: mean 28–29 ms, median 28–29 ms, p90 29 ms. Earlier measurement of the pre-chunk-streaming relay with the same idea was ~230 ms mean — chunk forwarding removed the whole-Cluster buffering.
- `bench/ebmlpass.py` is the incremental EBML parser shared by the measurement scripts.

## Limits (deliberate, v1)

- Single publisher per room; one shared token across rooms; empty rooms are never cleaned up (fine for a handful of streams).
- A relay process restart resets the room timeline to 0. A reconnecting viewer waits for a keyframe at or past its old last Timecode, so it will not resume (it keeps retrying) until a stream reaches that point; continuous playback across relay restarts needs viewer-side Timecode rebasing.
- A reconnect with changed Tracks (or changed TimecodeScale) still appends a second EBML/Segment header at the discontinuity. ffmpeg/mpv read the first segment and stop/warn at the second, so that case needs a consumer that understands concatenated streams (or restarts on the boundary). Reconnects with the same Tracks and TimecodeScale are spliced seamlessly (see Reconnect above).
- Viewer needs the cert file (pinned self-signed); swap in a real CA for the internet.
- One ordered stream per viewer, not cluster-per-QUIC-stream. Browser playback is via the `web-view` mediabunny page: video + audio, no seeking/pause/volume controls, no Tracks-change handling (reload on error).
- No ABR, no HTTP/3 WebTransport endpoint.
- **VLC live-pipe caveat**: VLC 3.0.21 cannot open non-seekable stdin with its native Matroska demuxer (`mkv demux error: cannot find any cluster or chapter`) and falls back to its bundled older libavformat demuxer, which can lose sync mid-Cluster when the pipe is fed slowly in realtime (~1 s of corrupt picture, `videotoolbox decoder failure`, `[matroska,webm @ ...] Unknown element ...`). The stream bytes are valid — reproduced the same VLC errors feeding a clean recorded stream at playback rate; `mpv` and ffmpeg demux the live pipe cleanly, and VLC plays a recorded file cleanly. Workaround for live: `mkviq view ... | mpv -`, or `view --record out.mkv` then open the file in VLC.
- **Subtitles**: the relay forwards every track untouched (it only parses the video TrackNumber). The demo publisher maps them with `-map 0:s? -c copy -max_interleave_delta 1000000` (1 s interleave keeps the first Cluster from being held ~10 s waiting on a sparse subtitle stream, which would trip the relay's 5 s first-Cluster timeout).
