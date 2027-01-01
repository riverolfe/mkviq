//! Relay side: room state, GOP snapshot, and per-viewer fan-out.

use super::*;

pub(crate) const ALPN: &[u8] = b"mkviq";
pub(crate) const MAX_HANDSHAKE: usize = 256;
// Default bound for the complete Matroska header cached and replayed to every
// viewer (EBML/Segment headers + pre-Cluster elements); override with
// `serve ... --max-init-mb N`.
pub(crate) const DEFAULT_MAX_INIT_MB: u64 = 64;

// One relay per room name; both publishers and viewers create-on-demand.
pub(crate) type Rooms = Arc<Mutex<HashMap<String, Arc<Relay>>>>;

// First line of the client's bi stream: "<role> <room> <token>\n".
pub(crate) async fn read_handshake<R: AsyncRead + Unpin>(r: &mut R) -> Result<(String, String, String)> {
    let mut line = Vec::new();
    let mut b = [0u8; 1];
    loop {
        r.read_exact(&mut b).await?;
        if b[0] == b'\n' {
            break;
        }
        if line.len() >= MAX_HANDSHAKE {
            bail!("handshake too long");
        }
        line.push(b[0]);
    }
    let line = String::from_utf8(line).map_err(|_| anyhow!("handshake not utf8"))?;
    let parts: Vec<&str> = line.split(' ').collect();
    if parts.len() != 3 {
        bail!("bad handshake");
    }
    Ok((
        parts[0].to_string(),
        parts[1].to_string(),
        parts[2].to_string(),
    ))
}

pub(crate) fn token_matches(given: &str, expected: &str) -> bool {
    let (a, b) = (given.as_bytes(), expected.as_bytes());
    // Handshake lines are capped at MAX_HANDSHAKE bytes, so longer tokens can
    // never match; reject them without depending on their content.
    if a.len() > MAX_HANDSHAKE || b.len() > MAX_HANDSHAKE {
        return false;
    }
    let mut diff = u8::from(a.len() != b.len());
    // Fixed iteration count so timing doesn't reveal the token length.
    for i in 0..MAX_HANDSHAKE {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= x ^ y;
    }
    diff == 0
}

pub(crate) fn valid_room(room: &str) -> bool {
    (1..=64).contains(&room.len())
        && room
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

// Token must fit the handshake line (`<role> <1-64 char room> <token>\n`, at
// most MAX_HANDSHAKE bytes before the newline) and contain no whitespace
// (the handshake splits on spaces and reads to '\n').
pub(crate) fn valid_token(token: &str) -> bool {
    (1..=MAX_HANDSHAKE - 64 - 3).contains(&token.len()) && !token.chars().any(|c| c.is_whitespace())
}

// Chunked GOP snapshot: joining viewers clone the chunk `Arc`s (a few KB of
// pointers) instead of the whole snapshot under the room lock.
#[derive(Default)]
pub(crate) struct GopBuf {
    pub(crate) chunks: VecDeque<Arc<Vec<u8>>>,
    pub(crate) len: usize,
}

impl GopBuf {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(crate) fn push_slice(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        self.chunks.push_back(Arc::new(bytes.to_vec()));
        self.len += bytes.len();
    }

    pub(crate) fn clear(&mut self) {
        self.chunks.clear();
        self.len = 0;
    }

    pub(crate) fn drain_front(&mut self, n: usize) {
        let mut n = n.min(self.len);
        self.len -= n;
        while n > 0 {
            let Some(front) = self.chunks.front() else {
                break;
            };
            if front.len() <= n {
                n -= front.len();
                self.chunks.pop_front();
            } else {
                self.chunks[0] = Arc::new(front[n..].to_vec());
                n = 0;
            }
        }
    }

    pub(crate) fn snapshot(&self) -> Vec<Arc<Vec<u8>>> {
        self.chunks.iter().cloned().collect()
    }
}

#[derive(Default)]
pub(crate) struct State {
    // EBML header + Segment header + Info/Tracks: everything before the first Cluster.
    pub(crate) init: Arc<Vec<u8>>,
    // Bytes since (and including) the last keyframe-starting Cluster: a joiner
    // gets all of these, so it decodes from the last keyframe with no gap.
    pub(crate) gop: GopBuf,
    // Offset in `gop` where the in-progress Cluster starts.
    pub(crate) cur_start: usize,
    // Snapshot overflowed and the current Cluster's head was discarded; don't
    // append the rest of it, start fresh at the next Cluster boundary.
    pub(crate) skip_cluster: bool,
    // `gop` starts with a keyframe (or the stream has no video track), so it
    // is a valid join snapshot. False until a keyframe has been seen since the
    // stream started or the snapshot overflowed.
    pub(crate) gop_joinable: bool,
    // A publisher connection is currently attached to this room.
    pub(crate) active: bool,
    // Compatibility signature of `init` (Tracks + TimecodeScale). A reconnecting
    // publisher with the same signature is spliced into this stream by
    // rebasing its Cluster Timecodes instead of starting a new Matroska segment.
    pub(crate) sig: Option<Vec<u8>>,
    // Viewer-timeline Timecode of the last emitted Cluster and the spacing
    // before it (used to pick the reconnect rebase offset).
    pub(crate) timeline_tc: Option<u64>,
    pub(crate) timeline_dur: u64,
    // A publisher died mid-Cluster after partial bytes were broadcast/snapshotted.
    // The stream framing is damaged, so the next publisher must start a fresh
    // segment (Replace) instead of splicing after the truncated Cluster.
    pub(crate) broken: bool,
}

// Cap on the cached GOP snapshot; a stream with no detectable keyframe would
// otherwise grow it for the whole broadcast.
pub(crate) const MAX_GOP: usize = 16 * 1024 * 1024;
pub(crate) const KEYFRAME_PREFIX_LIMIT: usize = 1024 * 1024; // safety cap; decision normally needs <20 bytes
// Largest Cluster accepted from a publisher / buffered on the viewer side.
// A normal live Cluster is ~0.1–2 MB; this bounds memory for corrupt streams.
pub(crate) const MAX_CLUSTER: u64 = 64 * 1024 * 1024;
// Cap on handshake (including opening the first stream) and on waiting for
// the first Cluster header.
pub(crate) const IO_TIMEOUT: Duration = Duration::from_secs(5);
// Cap on a jump-to-live fresh join reaching a live keyframe Cluster.
pub(crate) const JUMP_TIMEOUT: Duration = Duration::from_secs(30);
// Viewer reconnect backoff after losing its stream.
pub(crate) const RECONNECT_BACKOFF_MIN: Duration = Duration::from_millis(250);
pub(crate) const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(2);
// Idle cap between reads once a publisher is streaming. Generous because
// FFmpeg's Matroska muxer can go silent for long stretches (sparse subtitle
// tracks); override with `serve ... --idle-sec N`.
pub(crate) const PUBLISHER_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

// What the relay broadcasts to viewers. Streams stay open across publisher
// restarts: the next publisher's Init starts a fresh Matroska stream on the
// same viewer connection (downstream sees a concatenated EBML header).
#[derive(Clone, Debug)]
pub(crate) enum Event {
    Init(Vec<u8>),
    Chunk(Vec<u8>),
    // The stream was damaged mid-Cluster: tell connected viewers to rejoin
    // (their byte stream can no longer be framed).
    Reset,
}

pub(crate) struct Relay {
    pub(crate) state: Mutex<State>,
    pub(crate) tx: broadcast::Sender<Event>,
}

// Buffer budget -> number of ~4 KB chunk events in the broadcast ring.
// A paused viewer can fall this far behind before being disconnected.
pub(crate) fn ring_events(buffer_mb: u64) -> usize {
    ((buffer_mb * 1024 * 1024) / 4096).max(16) as usize
}

impl Relay {
    pub(crate) fn new(buffer_mb: u64) -> Self {
        let (tx, _) = broadcast::channel(ring_events(buffer_mb));
        Self {
            state: Mutex::new(State::default()),
            tx,
        }
    }
}
// --- Relay server ----------------------------------------------------------

pub(crate) async fn run(
    endpoint: Endpoint,
    rooms: Rooms,
    token: Arc<String>,
    buffer_mb: u64,
    max_init_mb: u64,
    idle: Duration,
) -> Result<()> {
    while let Some(incoming) = endpoint.accept().await {
        let (rooms, token) = (rooms.clone(), token.clone());
        tokio::spawn(async move {
            match incoming.await {
                Ok(conn) => handle_conn(conn, rooms, token, buffer_mb, max_init_mb, idle).await,
                Err(e) => eprintln!("handshake: {e}"),
            }
        });
    }
    Ok(())
}

pub(crate) async fn handle_conn(
    conn: quinn::Connection,
    rooms: Rooms,
    token: Arc<String>,
    buffer_mb: u64,
    max_init_mb: u64,
    idle: Duration,
) {
    let res: Result<()> = async {
        let (_, mut recv) = tokio::time::timeout(IO_TIMEOUT, conn.accept_bi())
            .await
            .map_err(|_| anyhow!("timeout waiting for handshake stream"))??;
        let (role, room, tok) = tokio::time::timeout(IO_TIMEOUT, read_handshake(&mut recv))
            .await
            .map_err(|_| anyhow!("handshake timed out"))??;
        if !token_matches(&tok, &token) {
            bail!("bad token");
        }
        if !valid_room(&room) {
            bail!("bad room name {room:?}");
        }
        let relay = {
            let mut map = rooms.lock().unwrap();
            map.entry(room.clone())
                .or_insert_with(|| Arc::new(Relay::new(buffer_mb)))
                .clone()
        };
        match role.as_str() {
            "P" => {
                {
                    let mut st = relay.state.lock().unwrap();
                    if st.active {
                        bail!("room {room} already has a publisher");
                    }
                    st.active = true;
                }
                eprintln!("room {room}: publisher connected");
                let res = ingest(recv, &relay, max_init_mb, idle).await;
                relay.state.lock().unwrap().active = false;
                res
            }
            "V" => feed(&conn, conn.open_uni().await?, &relay).await,
            _ => bail!("bad role {role:?}"),
        }
    }
    .await;
    match res {
        Ok(()) => conn.close(0u32.into(), b"done"),
        Err(e) => {
            eprintln!("conn: {e:#}");
            let msg: String = format!("{e}").chars().take(120).collect();
            conn.close(1u32.into(), msg.as_bytes());
        }
    }
}

// How a Cluster is emitted relative to the room's current stream.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ClusterMode {
    // First Cluster of a new Matroska stream (empty room or incompatible
    // Tracks): replace the room init/snapshot and broadcast Init.
    Replace,
    // First Cluster of a compatible reconnect: keep the room init/snapshot
    // and rewrite this Cluster's Timecode by `base`.
    Rebase(u64),
    // Later Clusters: rewrite Timecode by `base` when spliced, else forward
    // bytes unchanged.
    Continue(Option<u64>),
}

// Swap in a new room stream: cache its init, reset snapshot and timeline, and
// broadcast Init. Called under the state lock.
pub(crate) fn start_stream(
    st: &mut State,
    init: &[u8],
    sig: Option<&[u8]>,
    video_track: Option<u64>,
    relay: &Relay,
) {
    st.init = Arc::new(init.to_vec());
    st.sig = sig.map(|s| s.to_vec());
    st.gop.clear();
    st.cur_start = 0;
    st.timeline_tc = None;
    st.timeline_dur = 0;
    st.broken = false;
    st.gop_joinable = video_track.is_none();
    eprintln!(
        "ingest: init {} bytes, video track {:?}",
        init.len(),
        video_track
    );
    let _ = relay.tx.send(Event::Init(init.to_vec()));
}

// Publisher side: split the incoming live Matroska stream into init bytes and
// Clusters. Clusters are forwarded in small chunks as they arrive (no waiting
// for a whole Cluster), while the GOP snapshot is updated in lockstep. A
// reconnecting publisher whose Tracks/TimecodeScale match the room's stream is
// spliced in (Timecodes rebased) instead of starting a new Matroska segment.
pub(crate) async fn ingest<R: AsyncRead + Unpin>(
    mut r: R,
    relay: &Relay,
    max_init_mb: u64,
    idle: Duration,
) -> Result<()> {
    let max_init = max_init_mb * 1024 * 1024;
    let (ebml_hdr, seg_hdr) = tokio::time::timeout(IO_TIMEOUT, async {
        let ebml_hdr = ebml::read_element(&mut r)
            .await?
            .ok_or_else(|| anyhow!("empty stream"))?;
        if ebml_hdr.id != ebml::ID_EBML {
            bail!("not Matroska (first element {:#x})", ebml_hdr.id);
        }
        let seg_hdr = ebml::read_segment_header(&mut r).await?;
        Ok::<_, anyhow::Error>((ebml_hdr, seg_hdr))
    })
    .await
    .map_err(|_| anyhow!("timeout waiting for Matroska header"))??;
    let mut init = ebml_hdr.header;
    init.extend(ebml_hdr.data);
    init.extend(seg_hdr);
    if init.len() as u64 > max_init {
        bail!("Matroska init exceeds {max_init_mb} MB");
    }

    let mut video_track = None;
    let mut first = true;
    let mut mode = ClusterMode::Continue(None);
    let mut sig: Option<Vec<u8>> = None;
    loop {
        // Bound every read: a publisher that stalls before or after the first
        // Cluster must not hold the room's `active` slot forever.
        let wait = if first { IO_TIMEOUT } else { idle };
        let next = tokio::time::timeout(wait, ebml::read_header(&mut r))
            .await
            .map_err(|_| anyhow!("timeout waiting for publisher data"))??;
        let Some((id, header, size)) = next else {
            break;
        };
        if id == ebml::ID_CLUSTER && size > MAX_CLUSTER {
            bail!("cluster too large ({size} bytes, max {MAX_CLUSTER})");
        }
        if id != ebml::ID_CLUSTER {
            if size > ebml::MAX_ELEMENT {
                bail!("element {id:#x} too large ({size} bytes)");
            }
            let wait = if first { IO_TIMEOUT } else { idle };
            if first {
                let next_len = init
                    .len()
                    .checked_add(header.len())
                    .and_then(|n| n.checked_add(size as usize))
                    .ok_or_else(|| anyhow!("Matroska init size overflow"))?;
                if next_len as u64 > max_init {
                    bail!("Matroska init exceeds {max_init_mb} MB");
                }
                let data = tokio::time::timeout(wait, ebml::read_bytes(&mut r, size as usize))
                    .await
                    .map_err(|_| anyhow!("timeout waiting for element payload"))??;
                let el = ebml::Element { id, header, data };
                if el.id == ebml::ID_TRACKS {
                    video_track = ebml::video_track(&el.data);
                }
                init.extend(el.header);
                init.extend(el.data);
            } else {
                // Top-level non-Cluster element after the stream started (e.g.
                // Cues/Tags at EOF): consume and drop. Keeping it out of `init`
                // avoids stale data in a reconnect fallback and prevents it
                // from tripping --max-init-mb.
                let _ = tokio::time::timeout(wait, ebml::read_bytes(&mut r, size as usize))
                    .await
                    .map_err(|_| anyhow!("timeout waiting for element payload"))??;
            }
            continue;
        }
        if first {
            // Decide once, before the first Cluster: splice this publisher into
            // the room's existing stream (same Tracks/TimecodeScale) or start
            // a new one. State is only swapped once the first Cluster arrives,
            // so a rogue stream cannot wipe the cached snapshot.
            sig = ebml::stream_signature(&init);
            let (old_sig, base, broken) = {
                let st = relay.state.lock().unwrap();
                (
                    st.sig.clone(),
                    st.timeline_tc
                        .map(|tc| tc.saturating_add(st.timeline_dur.max(1))),
                    st.broken,
                )
            };
            mode = match (old_sig.as_deref(), sig.as_deref(), base, broken) {
                (Some(prev), Some(new), Some(base), false) if prev == new => {
                    eprintln!("ingest: publisher reconnect attempting splice (base {base} ms)");
                    ClusterMode::Rebase(base)
                }
                _ => ClusterMode::Replace,
            };
        }
        mode = ingest_cluster(
            &mut r,
            header,
            size,
            video_track,
            &init,
            sig.as_deref(),
            relay,
            mode,
            wait,
            idle,
        )
        .await?;
        first = false;
    }
    eprintln!("ingest: publisher disconnected (viewers stay connected)");
    Ok(())
}

pub(crate) async fn ingest_cluster<R: AsyncRead + Unpin>(
    r: &mut R,
    header: Vec<u8>,
    size: u64,
    video_track: Option<u64>,
    init: &[u8],
    sig: Option<&[u8]>,
    relay: &Relay,
    mut mode: ClusterMode,
    wait: Duration,
    idle: Duration,
) -> Result<ClusterMode> {
    // Read a small leading payload prefix so the Cluster Timecode can be parsed
    // (and rewritten on a spliced publisher) before anything is forwarded.
    let mut prefix: Vec<u8> = Vec::new();
    let head_len = size.min(KEYFRAME_PREFIX_LIMIT as u64) as usize;
    let mut tc: Option<(usize, u64)> = None;
    while prefix.len() < head_len {
        let want = (head_len - prefix.len()).min(4096);
        let mut buf = vec![0u8; want];
        let n = tokio::time::timeout(wait, r.read(&mut buf))
            .await
            .map_err(|_| anyhow!("timeout waiting for cluster data"))??;
        if n == 0 {
            bail!("truncated cluster");
        }
        prefix.extend_from_slice(&buf[..n]);
        match ebml::parse_cluster_timecode(&prefix) {
            ebml::TimecodeParse::NeedMore => {}
            ebml::TimecodeParse::NotTimecode => break,
            ebml::TimecodeParse::Found { head_len, value } => {
                tc = Some((head_len, value));
                break;
            }
        }
    }
    // A splice must start on a keyframe: appending a delta Cluster after the
    // old encoder's frames would decode against the wrong references. If the
    // leading Timecode is missing or this Cluster is not a keyframe, fall back
    // to starting a new Matroska segment.
    if matches!(mode, ClusterMode::Rebase(_)) {
        let mut ok = tc.is_some();
        if ok && video_track.is_some() {
            loop {
                match ebml::keyframe_status(&prefix, video_track) {
                    Some(true) => break,
                    Some(false) => {
                        ok = false;
                        break;
                    }
                    None if prefix.len() >= head_len || prefix.len() >= KEYFRAME_PREFIX_LIMIT => {
                        ok = false;
                        break;
                    }
                    None => {
                        let want = (head_len - prefix.len()).min(4096);
                        if want == 0 {
                            ok = false;
                            break;
                        }
                        let mut buf = vec![0u8; want];
                        let n = tokio::time::timeout(wait, r.read(&mut buf))
                            .await
                            .map_err(|_| anyhow!("timeout waiting for cluster data"))??;
                        if n == 0 {
                            bail!("truncated cluster");
                        }
                        prefix.extend_from_slice(&buf[..n]);
                    }
                }
            }
        }
        if !ok {
            eprintln!("ingest: reconnect cluster is not a keyframe, starting new segment");
            mode = ClusterMode::Replace;
        }
    }
    let mut remaining = size - prefix.len() as u64;

    // Rebase target -> offset applied to every local Timecode. The first
    // spliced Cluster maps exactly to the target (base), so a new stream with a
    // nonzero starting Timecode still continues the old timeline.
    let mut next_offset: Option<u64> = match mode {
        ClusterMode::Continue(Some(o)) => Some(o),
        _ => None,
    };
    let rebasing = matches!(
        mode,
        ClusterMode::Rebase(_) | ClusterMode::Continue(Some(_))
    );
    let mut effective_replace = matches!(mode, ClusterMode::Replace);
    let rewrite = match (tc, mode) {
        (Some((_, local_tc)), ClusterMode::Rebase(target)) => {
            ebml::rewrite_cluster_timecode(&header, &prefix, target)
                .map(|r| (target, target.wrapping_sub(local_tc), r))
        }
        (Some((_, local_tc)), ClusterMode::Continue(Some(offset))) => {
            let new_tc = local_tc.wrapping_add(offset);
            ebml::rewrite_cluster_timecode(&header, &prefix, new_tc).map(|r| (new_tc, offset, r))
        }
        _ => None,
    };

    let mut out_head: Vec<u8>;
    let mut pending: Vec<u8>; // payload bytes already read; emitted as the first chunk
    let mut kf_prefix: Vec<u8> = Vec::new();
    let mut emitted_tc: Option<u64> = None;
    match rewrite {
        Some((new_tc, offset, (new_header, new_elem, old_len))) => {
            emitted_tc = Some(new_tc);
            next_offset = Some(offset);
            kf_prefix.extend_from_slice(&new_elem);
            out_head = new_header;
            out_head.extend_from_slice(&new_elem);
            pending = prefix[old_len..].to_vec();
        }
        None => {
            if rebasing {
                // No rewritable leading Timecode: fall back to starting a new
                // Matroska segment from this Cluster onward.
                eprintln!("ingest: reconnect cluster not spliceable, starting new segment");
                effective_replace = true;
                next_offset = None;
            } else if let Some((_, local_tc)) = tc {
                emitted_tc = Some(local_tc);
            }
            out_head = header.clone();
            pending = prefix.clone();
        }
    }

    // State updates and the matching broadcast must happen under the same lock,
    // or a joining viewer's snapshot could overlap or miss a chunk.
    let mut kf_decided = video_track.is_none();
    {
        let mut st = relay.state.lock().unwrap();
        if effective_replace {
            start_stream(&mut st, init, sig, video_track, relay);
        }
        st.skip_cluster = false;
        st.cur_start = st.gop.len();
        if video_track.is_none() {
            reset_gop(&mut st); // no video track: every cluster is a join point
            st.gop_joinable = true;
        }
        if let Some(tc) = emitted_tc {
            if let Some(prev) = st.timeline_tc
                && tc > prev
            {
                st.timeline_dur = tc - prev;
            }
            st.timeline_tc = Some(tc);
        }
        st.gop.push_slice(&out_head);
        let _ = relay.tx.send(Event::Chunk(out_head));
    }

    let payload_res: Result<()> = async {
        loop {
            let chunk = if !pending.is_empty() {
                std::mem::take(&mut pending)
            } else if remaining > 0 {
                let want = usize::try_from(remaining).unwrap_or(usize::MAX).min(4096);
                let mut buf = vec![0u8; want];
                let n = tokio::time::timeout(idle, r.read(&mut buf))
                    .await
                    .map_err(|_| anyhow!("timeout waiting for cluster data"))??;
                if n == 0 {
                    bail!("truncated cluster");
                }
                remaining -= n as u64;
                buf.truncate(n);
                buf
            } else {
                break;
            };
            let mut st = relay.state.lock().unwrap();
            if !st.skip_cluster {
                st.gop.push_slice(&chunk);
            }
            if !kf_decided {
                kf_prefix.extend_from_slice(&chunk);
                match ebml::keyframe_status(&kf_prefix, video_track) {
                    Some(true) => {
                        reset_gop(&mut st);
                        st.gop_joinable = true;
                        kf_decided = true;
                    }
                    Some(false) => kf_decided = true,
                    None if kf_prefix.len() >= KEYFRAME_PREFIX_LIMIT => {
                        eprintln!(
                            "warn: keyframe undecided after {} KB, assuming non-keyframe",
                            KEYFRAME_PREFIX_LIMIT >> 10
                        );
                        kf_decided = true;
                    }
                    None => {}
                }
            }
            if !st.skip_cluster && st.gop.len() > MAX_GOP {
                // No joinable keyframe in 16 MB: drop the snapshot and refill from
                // the next Cluster boundary (framing stays valid).
                st.gop.clear();
                st.cur_start = 0;
                st.skip_cluster = true;
                st.gop_joinable = false;
                eprintln!(
                    "warn: GOP snapshot exceeded {} MB without a keyframe, reset at next Cluster",
                    MAX_GOP >> 20
                );
            }
            let _ = relay.tx.send(Event::Chunk(chunk));
        }
        Ok(())
    }
    .await;
    if let Err(e) = payload_res {
        // Part of this Cluster was already broadcast/snapshotted: framing is
        // damaged until the next publisher starts a fresh segment. Stop serving
        // the truncated snapshot to new joiners.
        let mut st = relay.state.lock().unwrap();
        st.broken = true;
        st.gop.clear();
        st.cur_start = 0;
        st.skip_cluster = true;
        st.gop_joinable = false;
        let _ = relay.tx.send(Event::Reset);
        return Err(e);
    }
    // If no video block ever showed up: not a join point. cur_start stays;
    // the next cluster overwrites it, and gop still begins at the last
    // keyframe-starting cluster.
    Ok(match next_offset {
        Some(offset) => ClusterMode::Continue(Some(offset)),
        None => ClusterMode::Continue(None),
    })
}

pub(crate) fn reset_gop(st: &mut State) {
    let start = st.cur_start;
    st.gop.drain_front(start);
    st.cur_start = 0;
}

// Viewer side: send cached init + GOP snapshot, then live chunks. The
// connection stays open when the publisher disconnects; a later publisher's
// Init + chunks are appended to the same stream.
pub(crate) async fn feed(conn: &quinn::Connection, mut send: quinn::SendStream, relay: &Relay) -> Result<()> {
    let (init, gop, gop_len, mut rx) = loop {
        let ready = {
            let st = relay.state.lock().unwrap();
            (!st.init.is_empty() && !st.gop.is_empty() && st.gop_joinable).then(|| {
                (
                    st.init.clone(),
                    st.gop.snapshot(),
                    st.gop.len(),
                    relay.tx.subscribe(),
                )
            })
        };
        if let Some(ready) = ready {
            break ready;
        }
        tokio::select! {
            _ = conn.closed() => return Ok(()), // viewer left before the stream started
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    };
    eprintln!(
        "viewer: joined (init {} bytes, gop catch-up: {} bytes)",
        init.len(),
        gop_len
    );
    let reset = tokio::select! {
        r = async {
            send.write_all(&init).await?;
            for chunk in &gop {
                send.write_all(chunk).await?;
            }
            pump(&mut rx, &mut send).await
        } => r?,
        // A viewer that leaves while the room is idle (no publisher events)
        // must still release its handler task and connection.
        _ = conn.closed() => return Ok(()),
    };
    if reset {
        conn.close(2u32.into(), b"reset");
        return Ok(());
    }
    send.finish()?;
    let _ = send.stopped().await;
    Ok(())
}

// Forward live events to one viewer. If the viewer falls behind the broadcast
// buffer, disconnect it rather than skipping chunks (a gap corrupts playback);
// it can rejoin for a fresh GOP snapshot. Returns true if the room's stream was
// damaged and the viewer must rejoin.
pub(crate) async fn pump(
    rx: &mut broadcast::Receiver<Event>,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<bool> {
    loop {
        match rx.recv().await {
            Ok(Event::Init(b)) | Ok(Event::Chunk(b)) => out.write_all(&b).await?,
            Ok(Event::Reset) => return Ok(true),
            Err(broadcast::error::RecvError::Lagged(n)) => {
                eprintln!("viewer: lagged {n} events, disconnecting");
                return Err(anyhow!("viewer lagged {n} events"));
            }
            Err(_) => return Ok(false),
        }
    }
}
