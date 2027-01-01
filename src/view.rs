//! Viewer and publisher clients: QUIC handshake, stream reassembly,
//! reconnect/splice, and the time-shift spool consumer.

use super::*;

// --- CLI clients -----------------------------------------------------------

pub(crate) async fn connect(addr: SocketAddr, cert: &[u8]) -> Result<(Endpoint, quinn::Connection)> {
    let mut endpoint = Endpoint::client("0.0.0.0:0".parse()?)?;
    endpoint.set_default_client_config(client_config(cert)?);
    let conn = endpoint.connect(addr, "localhost")?.await?;
    Ok((endpoint, conn))
}

pub(crate) async fn publish(
    addr: SocketAddr,
    cert: &[u8],
    room: &str,
    token: &str,
    mut input: impl AsyncRead + Unpin,
) -> Result<()> {
    let (_ep, conn) = connect(addr, cert).await?;
    let (mut send, _recv) = conn.open_bi().await?;
    send.write_all(format!("P {room} {token}\n").as_bytes())
        .await?;
    let copy_res = tokio::select! {
        r = tokio::io::copy(&mut input, &mut send) => r,
        closed = conn.closed() => {
            // Relay rejected the publisher or timed it out while stdin was
            // silent: surface its close reason instead of blocking on input.
            let e = std::io::Error::new(std::io::ErrorKind::ConnectionAborted, format!("relay closed: {closed}"));
            return Err(publish_error(&conn, &e).await);
        }
    };
    if let Err(e) = copy_res {
        return Err(publish_error(&conn, &e).await);
    }
    send.finish()?;
    match conn.closed().await {
        quinn::ConnectionError::ApplicationClosed(ac) => {
            if ac.error_code.into_inner() == 0 {
                Ok(())
            } else {
                bail!(
                    "relay rejected publisher: {}",
                    String::from_utf8_lossy(&ac.reason)
                )
            }
        }
        e => Err(anyhow!("publisher connection lost: {e}")),
    }
}

// Prefer the relay's explicit close reason (bad token, room busy, bad stream)
// over the generic stream-write error the client sees first.
pub(crate) async fn publish_error(conn: &quinn::Connection, e: &std::io::Error) -> anyhow::Error {
    if conn.close_reason().is_none() {
        let _ = tokio::time::timeout(Duration::from_millis(500), conn.closed()).await;
    }
    if let Some(quinn::ConnectionError::ApplicationClosed(ac)) = conn.close_reason()
        && ac.error_code.into_inner() != 0
    {
        return anyhow!(
            "relay rejected publisher: {}",
            String::from_utf8_lossy(&ac.reason)
        );
    }
    anyhow!("publish stream failed (relay rejected or connection lost): {e}")
}

pub(crate) async fn view(
    addr: SocketAddr,
    cert: &[u8],
    room: &str,
    token: &str,
    out: impl AsyncWrite + Unpin,
) -> Result<()> {
    view_spool(addr, cert, room, token, 0, None, out).await
}

// spool_mb == 0: direct pipe (no time-shift, no jump). > 0: the QUIC reader
// keeps draining into a disk-backed ring of spool_mb MB while the output
// writer may stall (paused player); pause budget = spool + relay live buffer.
// record: optional path; every byte received from the relay is also appended
// to this file (a normal growing .mkv while streaming). SIGUSR1 (spool mode)
// jumps to the live edge: fresh join, backlog dropped, new Clusters spliced
// in at the next Cluster boundary.
pub(crate) async fn view_spool(
    addr: SocketAddr,
    cert: &[u8],
    room: &str,
    token: &str,
    spool_mb: u64,
    record: Option<PathBuf>,
    mut out: impl AsyncWrite + Unpin,
) -> Result<()> {
    if spool_mb == 0 {
        // Direct pipe has no backlog to drop, so SIGUSR1 is left at its default
        // disposition (no handler, no leaked signal task per view()).
        let mut rec = match &record {
            Some(p) => Some(File::create(p)?),
            None => None,
        };
        let (mut ep, mut conn, mut uni, mut init0, first_hdr) =
            initial_join(addr, cert, room, token).await?;
        let mut tracker = ClusterTracker::new();
        let mut cbuf = ClusterBuffer::new();
        cbuf.push(&init0, &mut tracker)?;
        cbuf.push(&first_hdr, &mut tracker)?;
        let mut read_buf = vec![0u8; 64 * 1024];
        loop {
            let ready = cbuf.take_ready();
            if !ready.is_empty() {
                if let Some(f) = &mut rec {
                    f.write_all(&ready)?;
                }
                out.write_all(&ready).await?;
                continue;
            }
            match AsyncReadExt::read(&mut uni, &mut read_buf).await {
                Ok(n) if n > 0 => cbuf.push(&read_buf[..n], &mut tracker)?,
                _ => {
                    // Connection lost: reconnect and splice at the next live keyframe.
                    let reset = was_stream_reset(&conn).await;
                    let min_tc = splice_min_tc(&tracker);
                    let (ep2, conn2, uni2, kept) =
                        reconnect_join(addr, cert, room, token, &mut init0, min_tc, reset).await?;
                    tracker = ClusterTracker::new();
                    cbuf = ClusterBuffer::new();
                    cbuf.push(&kept, &mut tracker)?;
                    ep = ep2;
                    conn = conn2;
                    uni = uni2;
                }
            }
            let _ = (&ep, &conn);
        }
    }

    let spool = Arc::new(Spool::new(spool_mb * 1024 * 1024)?);
    // Recording mirrors the output byte stream (what the player receives),
    // so a jump splice is recorded cleanly at a Cluster boundary.
    let mut rec = match &record {
        Some(p) => Some(File::create(p)?),
        None => None,
    };
    // Register before spawning the producer so an early SIGUSR1 can't hit the
    // default disposition and kill the process.
    let mut sig = jump_signal()?;
    let producer = tokio::spawn({
        let spool = spool.clone();
        let (addr, cert, room, token) = (addr, cert.to_vec(), room.to_string(), token.to_string());
        async move {
            let res: Result<()> = async {
                let mut jump = false;
                let mut abs_w: u64 = 0; // absolute spool byte offset of next push
                let mut history: VecDeque<u64> = VecDeque::new(); // Cluster end offsets
                let (mut ep, mut conn, mut uni, mut init0, first_hdr) =
                    initial_join(addr, &cert, &room, &token).await?;
                let mut parse = ClusterTracker::new(); // finds complete Cluster boundaries
                let mut cbuf = ClusterBuffer::new();
                cbuf.push(&init0, &mut parse)?;
                cbuf.push(&first_hdr, &mut parse)?;
                let mut pos = ClusterTracker::new(); // tracks bytes written to the spool
                let mut ready: Vec<u8> = Vec::new(); // complete-Cluster bytes not yet in spool
                let mut push_off: usize = 0;
                let mut read_buf = vec![0u8; 64 * 1024];

                loop {
                    // Jump: if a completed old Cluster boundary sits at or after
                    // the consumer position, cut there now and drop the backlog.
                    if jump {
                        let r = spool.r();
                        if let Some(b) = history.iter().copied().find(|&b| b >= r) {
                            if spool.truncate_to(b) {
                                history.clear();
                                abs_w = b;
                                ready.clear();
                                push_off = 0;
                                jump = false;
                                let min_tc = splice_min_tc(&pos);
                                let (ep2, conn2, uni2, kept) =
                                    fresh_join(addr, &cert, &room, &token, &mut init0, min_tc, false, JUMP_TIMEOUT).await?;
                                // The splice Cluster replaces the timeline tail:
                                // reset `pos` on every jump so a long gap before
                                // the new keyframe isn't recorded as Cluster
                                // spacing (which would starve the next reconnect).
                                pos = ClusterTracker::new();
                                parse = ClusterTracker::new();
                                cbuf = ClusterBuffer::new();
                                cbuf.push(&kept, &mut parse)?;
                                ep = ep2;
                                conn = conn2;
                                uni = uni2;
                                continue;
                            }
                        }
                    }
                    if push_off < ready.len() {
                        let n = spool.try_push(&ready[push_off..])?;
                        if n > 0 {
                            let start = abs_w;
                            for (i, &b) in ready[push_off..push_off + n].iter().enumerate() {
                                if pos.feed(b) {
                                    let b_abs = start + i as u64 + 1;
                                    if history.len() >= 8192 {
                                        history.pop_front();
                                    }
                                    history.push_back(b_abs);
                                }
                            }
                            abs_w += n as u64;
                            push_off += n;
                            if push_off == ready.len() {
                                ready.clear();
                                push_off = 0;
                            }
                        }
                        if push_off < ready.len() {
                            // Spool full: wait for the consumer to drain, but stay
                            // responsive to a jump request meanwhile.
                            tokio::select! {
                                _ = spool.wait_writable() => {}
                                _ = wait_jump(&mut sig) => { jump = true; }
                            }
                            continue;
                        }
                    }
                    if ready.is_empty() {
                        ready = cbuf.take_ready();
                        push_off = 0;
                        if !ready.is_empty() {
                            continue;
                        }
                    }
                    tokio::select! {
                        r = AsyncReadExt::read(&mut uni, &mut read_buf) => {
                            match r {
                                Ok(n) if n > 0 => cbuf.push(&read_buf[..n], &mut parse)?,
                                _ => {
                                    // Connection lost: drop the incomplete trailing
                                    // Cluster (never written to the spool) and
                                    // reconnect with a live-keyframe splice.
                                    let reset = was_stream_reset(&conn).await;
                                    let min_tc = splice_min_tc(&pos);
                                    let (ep2, conn2, uni2, kept) =
                                        reconnect_join(addr, &cert, &room, &token, &mut init0, min_tc, reset).await?;
                                    parse = ClusterTracker::new();
                                    cbuf = ClusterBuffer::new();
                                    cbuf.push(&kept, &mut parse)?;
                                    ep = ep2;
                                    conn = conn2;
                                    uni = uni2;
                                }
                            }
                        }
                        _ = wait_jump(&mut sig) => {
                            jump = true;
                        }
                    }
                    let _ = (&ep, &conn);
                }
            }
            .await;
            spool.close();
            res
        }
    });
    let consume: Result<()> = async {
        while let Some(chunk) = spool.pop().await? {
            if let Some(f) = &mut rec {
                f.write_all(&chunk)?;
            }
            out.write_all(&chunk).await?;
        }
        Ok(())
    }
    .await;
    if let Err(e) = consume {
        spool.close();
        producer.abort();
        return Err(e);
    }
    producer.await??;
    out.flush().await?;
    Ok(())
}

// Initial viewer join with retry: the viewer may start before the relay or
// publisher exists, and a relay restart while waiting for the first stream
// must not kill it. Relay rejections (nonzero application close code) are
// permanent and returned immediately.
pub(crate) async fn initial_join(
    addr: SocketAddr,
    cert: &[u8],
    room: &str,
    token: &str,
) -> Result<(
    Endpoint,
    quinn::Connection,
    quinn::RecvStream,
    Vec<u8>,
    Vec<u8>,
)> {
    let mut backoff = RECONNECT_BACKOFF_MIN;
    loop {
        let mut conn0: Option<quinn::Connection> = None;
        let res: Result<_> = async {
            let (ep, conn) = connect(addr, cert).await?;
            conn0 = Some(conn.clone());
            let (mut send, _recv) = conn.open_bi().await?;
            send.write_all(format!("V {room} {token}\n").as_bytes())
                .await?;
            let mut uni = conn.accept_uni().await?;
            let (init, first_hdr) = read_init(&mut uni).await?;
            Ok((ep, conn, uni, init, first_hdr))
        }
        .await;
        match res {
            Ok(joined) => return Ok(joined),
            Err(e) => {
                if let Some(c) = &conn0
                    && relay_rejected(c).await
                {
                    return Err(e);
                }
                eprintln!(
                    "view: join failed ({e:#}), retrying in {} ms",
                    backoff.as_millis()
                );
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(RECONNECT_BACKOFF_MAX);
            }
        }
    }
}

pub(crate) async fn relay_rejected(conn: &quinn::Connection) -> bool {
    if conn.close_reason().is_none() {
        let _ = tokio::time::timeout(Duration::from_millis(200), conn.closed()).await;
    }
    // Code 1 = rejection (bad token/role/room); code 2 = stream reset, which
    // means rejoin, so it is retried like any other transient failure.
    matches!(
        conn.close_reason(),
        Some(quinn::ConnectionError::ApplicationClosed(ac)) if ac.error_code.into_inner() == 1
    )
}

// Consume a viewer stream's init (EBML header, Segment header, pre-cluster
// elements) up to and including the first Cluster's header. Returns the init
// bytes and the Cluster header bytes; the Cluster payload still follows on
// the stream. Used for both the first join and live-edge jumps.
pub(crate) async fn read_init(uni: &mut quinn::RecvStream) -> Result<(Vec<u8>, Vec<u8>)> {
    let hdr = ebml::read_element(uni)
        .await?
        .ok_or_else(|| anyhow!("empty stream"))?;
    if hdr.id != ebml::ID_EBML {
        bail!("not Matroska (first element {:#x})", hdr.id);
    }
    let mut init = hdr.header;
    init.extend(hdr.data);
    init.extend(ebml::read_segment_header(uni).await?);
    loop {
        let (id, header, size) = ebml::read_header(uni)
            .await?
            .ok_or_else(|| anyhow!("stream ended before first Cluster"))?;
        if id == ebml::ID_CLUSTER {
            return Ok((init, header));
        }
        if size > ebml::MAX_ELEMENT {
            bail!("element {id:#x} too large ({size} bytes)");
        }
        let data = ebml::read_bytes(uni, size as usize).await?;
        init.extend(header);
        init.extend(data);
    }
}

// Byte-wise EBML top-level tracker: reports true when a Cluster element ends
// (a safe splice point) and records that Cluster's Timecode for the caller.
// Unknown-size containers (Segment) just descend into their children.
pub(crate) struct ClusterTracker {
    // phase 0 = element id, 1 = size vint, 2 = body
    pub(crate) phase: u8,
    pub(crate) vint: [u8; 8],
    pub(crate) vlen: usize,
    pub(crate) need: usize,
    pub(crate) id: u32,
    pub(crate) remaining: u64,
    // child parser inside a Cluster body, only to read its Timecode (0xE7)
    pub(crate) c_phase: u8,
    pub(crate) c_vint: [u8; 8],
    pub(crate) c_vlen: usize,
    pub(crate) c_need: usize,
    pub(crate) c_id: u32,
    pub(crate) c_rem: u64,
    pub(crate) tc_acc: u64,
    pub(crate) tc_n: usize,
    pub(crate) tc_need: usize,
    pub(crate) cur_tc: Option<u64>,
    // last completed Cluster: start Timecode and spacing to the previous one
    pub(crate) last_tc: Option<u64>,
    pub(crate) last_dur: u64,
    pub(crate) prev_tc: Option<u64>,
}

impl ClusterTracker {
    pub(crate) fn new() -> Self {
        Self {
            phase: 0,
            vint: [0; 8],
            vlen: 0,
            need: 0,
            id: 0,
            remaining: 0,
            c_phase: 0,
            c_vint: [0; 8],
            c_vlen: 0,
            c_need: 0,
            c_id: 0,
            c_rem: 0,
            tc_acc: 0,
            tc_n: 0,
            tc_need: 0,
            cur_tc: None,
            last_tc: None,
            last_dur: 0,
            prev_tc: None,
        }
    }

    pub(crate) fn child_feed(&mut self, b: u8) {
        match self.c_phase {
            0 | 1 => {
                if self.c_vlen == 0 {
                    match ebml::vint_len(b) {
                        Ok(n) => self.c_need = n,
                        Err(_) => {
                            self.c_phase = 0;
                            return;
                        }
                    }
                }
                self.c_vint[self.c_vlen] = b;
                self.c_vlen += 1;
                if self.c_vlen == self.c_need {
                    let (val, _) =
                        ebml::decode_vint(&self.c_vint[..self.c_vlen], self.c_phase == 0)
                            .unwrap_or((0, self.c_vlen));
                    self.c_vlen = 0;
                    if self.c_phase == 0 {
                        self.c_id = val as u32;
                        self.c_phase = 1;
                    } else if self.c_id == 0xe7 && self.cur_tc.is_none() && val > 0 && val <= 8 {
                        self.tc_acc = 0;
                        self.tc_n = 0;
                        self.tc_need = val as usize;
                        self.c_phase = 3;
                    } else if val == 0 {
                        self.c_phase = 0;
                    } else {
                        self.c_rem = val;
                        self.c_phase = 2;
                    }
                }
            }
            2 => {
                self.c_rem -= 1;
                if self.c_rem == 0 {
                    self.c_phase = 0;
                }
            }
            _ => {
                self.tc_acc = (self.tc_acc << 8) | b as u64;
                self.tc_n += 1;
                if self.tc_n == self.tc_need {
                    self.cur_tc = Some(self.tc_acc);
                    self.c_phase = 0;
                }
            }
        }
    }

    pub(crate) fn feed(&mut self, b: u8) -> bool {
        match self.phase {
            0 | 1 => {
                if self.vlen == 0 {
                    match ebml::vint_len(b) {
                        Ok(n) => self.need = n,
                        Err(_) => {
                            self.phase = 0;
                            return false;
                        }
                    }
                }
                self.vint[self.vlen] = b;
                self.vlen += 1;
                if self.vlen == self.need {
                    let (val, _) = ebml::decode_vint(&self.vint[..self.vlen], self.phase == 0)
                        .unwrap_or((0, self.vlen));
                    self.vlen = 0;
                    if self.phase == 0 {
                        self.id = val as u32;
                        self.phase = 1;
                    } else {
                        // Segment is a container: descend into its children
                        // whether its declared size is known or unknown.
                        if self.id == ebml::ID_SEGMENT {
                            self.phase = 0;
                            return false;
                        }
                        let unknown = val == (1u64 << (7 * self.need)) - 1;
                        if unknown {
                            self.phase = 0;
                        } else if val == 0 {
                            self.phase = 0;
                            return self.id == ebml::ID_CLUSTER;
                        } else {
                            self.remaining = val;
                            self.phase = 2;
                            if self.id == ebml::ID_CLUSTER {
                                self.c_phase = 0;
                                self.c_vlen = 0;
                                self.cur_tc = None;
                            }
                        }
                    }
                }
                false
            }
            _ => {
                if self.id == ebml::ID_CLUSTER {
                    self.child_feed(b);
                }
                self.remaining -= 1;
                if self.remaining == 0 {
                    self.phase = 0;
                    if self.id == ebml::ID_CLUSTER {
                        if let Some(tc) = self.cur_tc {
                            if let Some(prev) = self.prev_tc {
                                self.last_dur = tc.saturating_sub(prev);
                            } else {
                                self.last_dur = 0;
                            }
                            self.prev_tc = Some(tc);
                            self.last_tc = Some(tc);
                        }
                        return true;
                    }
                }
                false
            }
        }
    }
}

// Minimum Timecode for a reconnect/jump splice: just past the last Cluster
// played. With no Cluster played yet there is no timeline to continue, so a
// keyframe at Timecode 0 is valid.
pub(crate) fn splice_min_tc(tr: &ClusterTracker) -> u64 {
    match tr.last_tc {
        Some(tc) => tc.saturating_add(tr.last_dur.max(1)),
        None => 0,
    }
}

// Holds incoming viewer bytes until they end on a complete Cluster boundary,
// so a dropped connection never leaves a partial Cluster in the output and a
// reconnect can splice a keyframe Cluster cleanly at the end.
pub(crate) struct ClusterBuffer {
    pub(crate) bytes: Vec<u8>,
    pub(crate) fed: usize,   // bytes already fed to the ClusterTracker
    pub(crate) ready: usize, // bytes from start of `bytes` ending at a complete Cluster
}

impl ClusterBuffer {
    pub(crate) fn new() -> Self {
        Self {
            bytes: Vec::new(),
            fed: 0,
            ready: 0,
        }
    }

    pub(crate) fn push(&mut self, data: &[u8], tracker: &mut ClusterTracker) -> Result<()> {
        self.bytes.extend_from_slice(data);
        for i in self.fed..self.bytes.len() {
            if tracker.feed(self.bytes[i]) {
                self.ready = i + 1;
            }
        }
        self.fed = self.bytes.len();
        if (self.bytes.len() - self.ready) as u64 > MAX_CLUSTER {
            bail!("cluster exceeds {} MB without completing", MAX_CLUSTER >> 20);
        }
        Ok(())
    }

    pub(crate) fn take_ready(&mut self) -> Vec<u8> {
        if self.ready == 0 {
            return Vec::new();
        }
        let out = self.bytes[..self.ready].to_vec();
        self.bytes.drain(..self.ready);
        self.fed -= self.ready;
        self.ready = 0;
        out
    }
}

// Header bytes of a Cluster (id + size vints) -> payload size.
pub(crate) fn cluster_size(header: &[u8]) -> Result<u64> {
    let id_len = ebml::vint_len(header[0])?;
    let (size, _) = ebml::decode_vint(&header[id_len..], false)?;
    Ok(size)
}

// Read (possibly skipping) Clusters from a fresh join until one is a valid
// splice point: starts with a keyframe and is at/after `min_tc`. Returns the
// complete Cluster bytes (header + payload).
pub(crate) async fn read_splice_cluster(
    uni: &mut quinn::RecvStream,
    mut hdr: Vec<u8>,
    video_track: Option<u64>,
    min_tc: u64,
) -> Result<Vec<u8>> {
    loop {
        let size = cluster_size(&hdr)?;
        if size > MAX_CLUSTER {
            bail!("cluster too large during jump ({size} bytes)");
        }
        let payload = ebml::read_bytes(uni, size as usize).await?;
        let tc = ebml::cluster_timecode(&payload).unwrap_or(0);
        let is_kf = match video_track {
            Some(t) => ebml::keyframe_status(&payload, Some(t)) == Some(true),
            None => true,
        };
        if tc >= min_tc && is_kf {
            let mut full = hdr;
            full.extend(payload);
            return Ok(full);
        }
        // skip this Cluster and read the next top-level element header
        loop {
            let Some((id, h, s)) = ebml::read_header(uni).await? else {
                bail!("stream ended while jumping to live edge");
            };
            if id == ebml::ID_CLUSTER {
                hdr = h;
                break;
            }
            if s > ebml::MAX_ELEMENT {
                bail!("element {id:#x} too large");
            }
            let _ = ebml::read_bytes(uni, s as usize).await?;
        }
    }
}

// Fresh join at the live edge for a jump: returns new connection + pending
// bytes to feed downstream (same-Tracks case: just the splice Cluster;
// different Tracks: full new init + first Cluster header).
pub(crate) async fn fresh_join(
    addr: SocketAddr,
    cert: &[u8],
    room: &str,
    token: &str,
    init0: &mut Vec<u8>,
    min_tc: u64,
    force_new_segment: bool,
    wait: Duration,
) -> Result<(Endpoint, quinn::Connection, quinn::RecvStream, Vec<u8>)> {
    let res = tokio::time::timeout(wait, async {
        let mut conn0: Option<quinn::Connection> = None;
        let res: Result<_> = async {
            let (ep, conn) = connect(addr, cert).await?;
            conn0 = Some(conn.clone());
            let (mut send, _recv) = conn.open_bi().await?;
            send.write_all(format!("V {room} {token}\n").as_bytes())
                .await?;
            let mut uni = conn.accept_uni().await?;
            let (init_new, first_hdr) = read_init(&mut uni).await?;
            // Same compatibility rule as the relay's reconnect splice: compare the
            // parsed stream signature, not raw bytes (Info DateUTC/TrackUID change
            // between publisher runs).
            let compatible = match (
                ebml::stream_signature(&init_new),
                ebml::stream_signature(init0),
            ) {
                (Some(a), Some(b)) => a == b,
                _ => init_new == *init0,
            };
            if compatible && !force_new_segment {
                let vt = ebml::video_track_in_init(init0);
                let kept = read_splice_cluster(&mut uni, first_hdr, vt, min_tc).await?;
                Ok((ep, conn, uni, kept))
            } else {
                if force_new_segment {
                    eprintln!("view: relay reset the stream, appending a new Matroska stream");
                } else {
                    eprintln!("jump: Tracks changed, appending a new Matroska stream");
                }
                *init0 = init_new.clone();
                let mut pending = init_new;
                pending.extend(first_hdr);
                Ok((ep, conn, uni, pending))
            }
        }
        .await;
        match res {
            Ok(joined) => Ok(joined),
            Err(e) => {
                if let Some(c) = &conn0
                    && relay_rejected(c).await
                {
                    return Err(e.context(RelayRejected));
                }
                Err(e)
            }
        }
    })
    .await
    .map_err(|_| anyhow!("jump: no live keyframe within {} ms", wait.as_millis()))?;
    res
}

// Marker: the relay permanently rejected this viewer (bad token/role/room).
#[derive(Debug)]
pub(crate) struct RelayRejected;
impl std::fmt::Display for RelayRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("relay rejected viewer")
    }
}
impl std::error::Error for RelayRejected {}

// The relay closes a viewer connection with application code 2 when the room's
// stream was damaged mid-Cluster and the viewer must rejoin.
pub(crate) async fn was_stream_reset(conn: &quinn::Connection) -> bool {
    if conn.close_reason().is_none() {
        let _ = tokio::time::timeout(Duration::from_millis(200), conn.closed()).await;
    }
    matches!(
        conn.close_reason(),
        Some(quinn::ConnectionError::ApplicationClosed(ac)) if ac.error_code.into_inner() == 2
    )
}

// Rejoin a viewer stream after losing the connection, retrying with backoff
// until a fresh join succeeds (same splice semantics as a live-edge jump).
pub(crate) async fn reconnect_join(
    addr: SocketAddr,
    cert: &[u8],
    room: &str,
    token: &str,
    init0: &mut Vec<u8>,
    min_tc: u64,
    force_new_segment: bool,
) -> Result<(Endpoint, quinn::Connection, quinn::RecvStream, Vec<u8>)> {
    let mut backoff = RECONNECT_BACKOFF_MIN;
    loop {
        match fresh_join(
            addr,
            cert,
            room,
            token,
            init0,
            min_tc,
            force_new_segment,
            JUMP_TIMEOUT,
        )
        .await
        {
            Ok(joined) => {
                eprintln!("view: reconnected and spliced live stream");
                return Ok(joined);
            }
            Err(e) => {
                if e.downcast_ref::<RelayRejected>().is_some() {
                    return Err(e);
                }
                eprintln!(
                    "view: reconnect failed ({e:#}), retrying in {} ms",
                    backoff.as_millis()
                );
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(RECONNECT_BACKOFF_MAX);
            }
        }
    }
}

