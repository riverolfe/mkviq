mod ebml;

use anyhow::{Result, anyhow, bail};
use quinn::{ClientConfig, Endpoint, ServerConfig};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, broadcast};

#[cfg(unix)]
fn write_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<usize> {
    use std::os::unix::fs::FileExt as _;
    file.write_at(buf, offset)
}
#[cfg(windows)]
fn write_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<usize> {
    use std::os::windows::fs::FileExt as _;
    file.seek_write(buf, offset)
}
#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    use std::os::unix::fs::FileExt as _;
    file.read_at(buf, offset)
}
#[cfg(windows)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    use std::os::windows::fs::FileExt as _;
    file.seek_read(buf, offset)
}

// SIGUSR1 jump-to-live is Unix-only; on Windows the jump signal never fires.
#[cfg(unix)]
type JumpSignal = tokio::signal::unix::Signal;
#[cfg(unix)]
fn jump_signal() -> Result<JumpSignal> {
    Ok(tokio::signal::unix::signal(
        tokio::signal::unix::SignalKind::user_defined1(),
    )?)
}
#[cfg(unix)]
async fn wait_jump(sig: &mut JumpSignal) {
    let _ = sig.recv().await;
}
#[cfg(not(unix))]
struct JumpSignal;
#[cfg(not(unix))]
fn jump_signal() -> Result<JumpSignal> {
    Ok(JumpSignal)
}
#[cfg(not(unix))]
async fn wait_jump(_sig: &mut JumpSignal) {
    std::future::pending::<()>().await;
}

const ALPN: &[u8] = b"mkviq";
const MAX_HANDSHAKE: usize = 256;
// Default bound for the complete Matroska header cached and replayed to every
// viewer (EBML/Segment headers + pre-Cluster elements); override with
// `serve ... --max-init-mb N`.
const DEFAULT_MAX_INIT_MB: u64 = 64;

// One relay per room name; both publishers and viewers create-on-demand.
type Rooms = Arc<Mutex<HashMap<String, Arc<Relay>>>>;

// First line of the client's bi stream: "<role> <room> <token>\n".
async fn read_handshake<R: AsyncRead + Unpin>(r: &mut R) -> Result<(String, String, String)> {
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

fn token_matches(given: &str, expected: &str) -> bool {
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

fn valid_room(room: &str) -> bool {
    (1..=64).contains(&room.len())
        && room
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

// Token must fit the handshake line (`<role> <1-64 char room> <token>\n`, at
// most MAX_HANDSHAKE bytes before the newline) and contain no whitespace
// (the handshake splits on spaces and reads to '\n').
fn valid_token(token: &str) -> bool {
    (1..=MAX_HANDSHAKE - 64 - 3).contains(&token.len()) && !token.chars().any(|c| c.is_whitespace())
}

// Chunked GOP snapshot: joining viewers clone the chunk `Arc`s (a few KB of
// pointers) instead of the whole snapshot under the room lock.
#[derive(Default)]
struct GopBuf {
    chunks: VecDeque<Arc<Vec<u8>>>,
    len: usize,
}

impl GopBuf {
    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn push_slice(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        self.chunks.push_back(Arc::new(bytes.to_vec()));
        self.len += bytes.len();
    }

    fn clear(&mut self) {
        self.chunks.clear();
        self.len = 0;
    }

    fn drain_front(&mut self, n: usize) {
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

    fn snapshot(&self) -> Vec<Arc<Vec<u8>>> {
        self.chunks.iter().cloned().collect()
    }
}

#[derive(Default)]
struct State {
    // EBML header + Segment header + Info/Tracks: everything before the first Cluster.
    init: Arc<Vec<u8>>,
    // Bytes since (and including) the last keyframe-starting Cluster: a joiner
    // gets all of these, so it decodes from the last keyframe with no gap.
    gop: GopBuf,
    // Offset in `gop` where the in-progress Cluster starts.
    cur_start: usize,
    // Snapshot overflowed and the current Cluster's head was discarded; don't
    // append the rest of it, start fresh at the next Cluster boundary.
    skip_cluster: bool,
    // `gop` starts with a keyframe (or the stream has no video track), so it
    // is a valid join snapshot. False until a keyframe has been seen since the
    // stream started or the snapshot overflowed.
    gop_joinable: bool,
    // A publisher connection is currently attached to this room.
    active: bool,
    // Compatibility signature of `init` (Tracks + TimecodeScale). A reconnecting
    // publisher with the same signature is spliced into this stream by
    // rebasing its Cluster Timecodes instead of starting a new Matroska segment.
    sig: Option<Vec<u8>>,
    // Viewer-timeline Timecode of the last emitted Cluster and the spacing
    // before it (used to pick the reconnect rebase offset).
    timeline_tc: Option<u64>,
    timeline_dur: u64,
    // A publisher died mid-Cluster after partial bytes were broadcast/snapshotted.
    // The stream framing is damaged, so the next publisher must start a fresh
    // segment (Replace) instead of splicing after the truncated Cluster.
    broken: bool,
}

// Cap on the cached GOP snapshot; a stream with no detectable keyframe would
// otherwise grow it for the whole broadcast.
const MAX_GOP: usize = 16 * 1024 * 1024;
const KEYFRAME_PREFIX_LIMIT: usize = 1024 * 1024; // safety cap; decision normally needs <20 bytes
// Largest Cluster accepted from a publisher / buffered on the viewer side.
// A normal live Cluster is ~0.1–2 MB; this bounds memory for corrupt streams.
const MAX_CLUSTER: u64 = 64 * 1024 * 1024;
// Cap on handshake (including opening the first stream) and on waiting for
// the first Cluster header.
const IO_TIMEOUT: Duration = Duration::from_secs(5);
// Cap on a jump-to-live fresh join reaching a live keyframe Cluster.
const JUMP_TIMEOUT: Duration = Duration::from_secs(30);
// Viewer reconnect backoff after losing its stream.
const RECONNECT_BACKOFF_MIN: Duration = Duration::from_millis(250);
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(2);
// Idle cap between reads once a publisher is streaming. Generous because
// FFmpeg's Matroska muxer can go silent for long stretches (sparse subtitle
// tracks); override with `serve ... --idle-sec N`.
const PUBLISHER_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

// What the relay broadcasts to viewers. Streams stay open across publisher
// restarts: the next publisher's Init starts a fresh Matroska stream on the
// same viewer connection (downstream sees a concatenated EBML header).
#[derive(Clone, Debug)]
enum Event {
    Init(Vec<u8>),
    Chunk(Vec<u8>),
    // The stream was damaged mid-Cluster: tell connected viewers to rejoin
    // (their byte stream can no longer be framed).
    Reset,
}

struct Relay {
    state: Mutex<State>,
    tx: broadcast::Sender<Event>,
}

// Buffer budget -> number of ~4 KB chunk events in the broadcast ring.
// A paused viewer can fall this far behind before being disconnected.
fn ring_events(buffer_mb: u64) -> usize {
    ((buffer_mb * 1024 * 1024) / 4096).max(16) as usize
}

impl Relay {
    fn new(buffer_mb: u64) -> Self {
        let (tx, _) = broadcast::channel(ring_events(buffer_mb));
        Self {
            state: Mutex::new(State::default()),
            tx,
        }
    }
}

// --- TLS / QUIC setup ------------------------------------------------------

const CERT_FILE: &str = "mkviq.cert";
const KEY_FILE: &str = "mkviq.key";

// Keep idle connections alive: a publisher's input (e.g. FFmpeg with sparse
// subtitle tracks) can go silent for tens of seconds; without keepalives QUIC's
// 30 s idle timeout would drop it mid-stream. App-level idle caps do the dropping.
fn transport_config() -> quinn::TransportConfig {
    let mut t = quinn::TransportConfig::default();
    t.keep_alive_interval(Some(Duration::from_secs(5)));
    t
}

// Self-signed cert for "localhost"; its DER bytes are written to CERT_FILE so
// clients can pin it (no skip-verify). The serve identity is persisted in
// CERT_FILE + KEY_FILE and reused across restarts, so pinned viewers keep
// working after the relay comes back.
// ring's provider is deprecated upstream for lacking post-quantum key exchange.
// mkviq keeps it (aws-lc-rs needs a native build step, which complicates
// cross-compiling) and peers are already pinned to a self-signed cert.
#[allow(deprecated)]
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn build_server_config(cert_der: &[u8], key_der: &[u8]) -> Result<ServerConfig> {
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der.to_vec()));
    let mut tls = rustls::ServerConfig::builder_with_provider(crypto_provider())
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(vec![CertificateDer::from(cert_der.to_vec())], key)?;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let quic = quinn::crypto::rustls::QuicServerConfig::try_from(tls)?;
    let mut cfg = ServerConfig::with_crypto(Arc::new(quic));
    cfg.transport_config(Arc::new(transport_config()));
    Ok(cfg)
}

// Generate a fresh identity (used by tests, which don't touch the cert files).
#[cfg(test)]
fn server_config() -> Result<(ServerConfig, Vec<u8>)> {
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
    let der = ck.cert.der().to_vec();
    let cfg = build_server_config(&der, &ck.key_pair.serialize_der())?;
    Ok((cfg, der))
}

fn load_or_create_server_config() -> Result<(ServerConfig, Vec<u8>)> {
    if let (Ok(cert), Ok(key)) = (std::fs::read(CERT_FILE), std::fs::read(KEY_FILE)) {
        match build_server_config(&cert, &key) {
            Ok(cfg) => return Ok((cfg, cert)),
            Err(e) => eprintln!(
                "warn: ignoring unusable {CERT_FILE}/{KEY_FILE} ({e:#}); generating a new identity"
            ),
        }
    }
    let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
    let cert = ck.cert.der().to_vec();
    let key = ck.key_pair.serialize_der();
    let cfg = build_server_config(&cert, &key)?;
    std::fs::write(CERT_FILE, &cert)?;
    write_key_file(KEY_FILE, &key)?;
    Ok((cfg, cert))
}

fn client_config(cert_der: &[u8]) -> Result<ClientConfig> {
    // Pin the relay's self-signed cert as the only trust anchor.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from(cert_der.to_vec()))?;
    let mut tls = rustls::ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let quic = quinn::crypto::rustls::QuicClientConfig::try_from(tls)?;
    let mut cfg = ClientConfig::new(Arc::new(quic));
    cfg.transport_config(Arc::new(transport_config()));
    Ok(cfg)
}

// --- Relay server ----------------------------------------------------------

async fn run(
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

async fn handle_conn(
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
enum ClusterMode {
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
fn start_stream(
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
async fn ingest<R: AsyncRead + Unpin>(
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

async fn ingest_cluster<R: AsyncRead + Unpin>(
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

fn reset_gop(st: &mut State) {
    let start = st.cur_start;
    st.gop.drain_front(start);
    st.cur_start = 0;
}

// Viewer side: send cached init + GOP snapshot, then live chunks. The
// connection stays open when the publisher disconnects; a later publisher's
// Init + chunks are appended to the same stream.
async fn feed(conn: &quinn::Connection, mut send: quinn::SendStream, relay: &Relay) -> Result<()> {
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
async fn pump(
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

// --- CLI clients -----------------------------------------------------------

async fn connect(addr: SocketAddr, cert: &[u8]) -> Result<(Endpoint, quinn::Connection)> {
    let mut endpoint = Endpoint::client("0.0.0.0:0".parse()?)?;
    endpoint.set_default_client_config(client_config(cert)?);
    let conn = endpoint.connect(addr, "localhost")?.await?;
    Ok((endpoint, conn))
}

async fn publish(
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
async fn publish_error(conn: &quinn::Connection, e: &std::io::Error) -> anyhow::Error {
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

async fn view(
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
async fn view_spool(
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

const WEB_VIEW_DEFAULT_PORT: u16 = 8765;
const HTTP_REQUEST_LIMIT: usize = 8192;

// Create the key file 0600 from the start (no world-readable window on Unix).
fn write_key_file(path: &str, data: &[u8]) -> Result<()> {
    let mut opts = OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut f = opts.open(path)?;
    f.write_all(data)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

fn web_view_secret() -> Result<String> {
    use ring::rand::SecureRandom as _;
    let mut bytes = [0u8; 16];
    ring::rand::SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| anyhow!("random generation failed"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

// Self-contained browser player (mediabunny from CDN). Live Matroska needs no
// Content-Length or seeking: UrlSource falls back to sequential streaming and
// CanvasSink/AudioBufferSink decode the packets as they arrive.
const WEB_PLAYER_HTML: &str = r##"<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black">
<title>mkviq</title>
<style>
html,body{margin:0;height:100%;background:#000;overflow:hidden}
canvas{width:100%;height:100%;object-fit:contain;display:block}
#start{position:fixed;inset:0;border:0;width:100%;background:rgba(0,0,0,.6);color:#fff;font:600 22px system-ui;cursor:pointer}
#msg{position:fixed;left:8px;bottom:8px;color:#fff;font:13px system-ui;text-shadow:0 0 3px #000;pointer-events:none}
#ctrls{position:fixed;top:8px;right:8px;display:none;gap:6px;align-items:center}
#ctrls select,#ctrls button{background:rgba(0,0,0,.55);color:#fff;border:1px solid rgba(255,255,255,.35);border-radius:6px;padding:4px 8px;font:13px system-ui;cursor:pointer}
</style>
</head>
<body>
<canvas id="c"></canvas>
<button id="start">&#9654; Play</button>
<div id="ctrls"><select id="audio" title="Audio track"></select><button id="pause">&#9208; Pause</button><button id="fs" title="Fullscreen">&#x26F6;</button></div>
<div id="msg">loading&hellip;</div>
<script type="importmap">
{"imports":{"mediabunny":"https://cdn.jsdelivr.net/npm/mediabunny@1.66.8/dist/bundles/mediabunny.mjs","@mediabunny/ac3":"https://cdn.jsdelivr.net/npm/@mediabunny/ac3@1.66.8/dist/bundles/mediabunny-ac3.mjs"}}
</script>
<script type="module">
import { Input, ALL_FORMATS, UrlSource, CanvasSink, AudioBufferSink } from 'mediabunny';
import { registerAc3Decoder } from '@mediabunny/ac3';
// WebCodecs has no AC-3/E-AC-3 (Dolby Digital / DDP); mediabunny's WASM decoder adds it.
registerAc3Decoder();
const $ = id => document.getElementById(id);
const msg = t => $('msg').textContent = t;
const canvas = $('c');
const ctx = canvas.getContext('2d');
const audioSel = $('audio'), pauseBtn = $('pause'), ctrls = $('ctrls');
const draw = f => ctx.drawImage(f.canvas, 0, 0, canvas.width, canvas.height);

let ac = null, input = null, videoSink = null, audioSink = null;
let tracks = []; // decodable audio tracks: {track, label}
let run = 0;     // bumped to retire old playback loops
let openGen = 0; // bumped to retire superseded openInput calls
let origin = 0, t0 = 0, rel = () => 0;
let paused = false, warn = '';

async function trackLabel(t, i) {
	const [name, lang, disp, codec, ch] = await Promise.all([
		t.getName(), t.getLanguageCode(), t.getDisposition(), t.getCodec(), t.getNumberOfChannels(),
	]);
	const parts = [];
	if (name) parts.push(name);
	if (lang) parts.push(lang);
	if (codec) parts.push(codec === 'ac3' || codec === 'eac3' ? codec.toUpperCase() : codec + (ch > 2 ? ' ' + ch + 'ch' : ''));
	else parts.push('audio ' + (i + 1));
	return parts.join(' · ') + (disp.default ? ' (default)' : '');
}

async function openInput(prefer) {
	const gen = ++openGen;
	const old = input;
	input = null;
	videoSink = null;
	audioSink = null;
	tracks = [];
	if (old) old.dispose();
	const next = new Input({ source: new UrlSource(location.pathname + '.mkv'), formats: ALL_FORMATS });
	const stale = () => {
		if (gen === openGen) return false;
		next.dispose();
		return true;
	};
	try {
		const videoTrack = await next.getPrimaryVideoTrack();
		if (stale()) return false;
		let w = '', vs = null;
		if (videoTrack) {
			if (await videoTrack.canDecode()) {
				const width = await videoTrack.getDisplayWidth();
				const height = await videoTrack.getDisplayHeight();
				if (stale()) return false;
				canvas.width = width;
				canvas.height = height;
				vs = new CanvasSink(videoTrack, { poolSize: 2, fit: 'contain' });
			} else {
				w += 'video codec not decodable: ' + await videoTrack.getCodec() + ' ';
			}
		}
		if (stale()) return false;
		const list = [];
		for (const t of await next.getAudioTracks()) {
			if (stale()) return false;
			if (await t.canDecode()) list.push({ track: t, label: await trackLabel(t, list.length) });
			else w += 'audio codec not decodable: ' + await t.getCodec() + ' ';
		}
		if (stale()) return false;
		let idx = prefer;
		if (idx == null || idx >= list.length) {
			idx = 0;
			for (let i = 0; i < list.length; i++) {
				if ((await list[i].track.getDisposition()).default) { idx = i; break; }
			}
		}
		if (stale()) return false;
		if (!vs && !list.length) throw new Error('no decodable track' + (w ? ' (' + w.trim() + ')' : ''));
		input = next;
		videoSink = vs;
		warn = w;
		tracks = list;
		canvas.style.display = vs ? '' : 'none';
		audioSel.innerHTML = '';
		list.forEach((a, i) => {
			const o = document.createElement('option');
			o.value = i;
			o.textContent = a.label;
			audioSel.append(o);
		});
		// Hidden when there is nothing to choose; still keeps track 0 selected.
		audioSel.style.display = list.length > 1 ? '' : 'none';
		if (list.length) audioSel.value = idx;
		audioSink = list[idx] ? new AudioBufferSink(list[idx].track) : null;
		return true;
	} catch (e) {
		if (gen === openGen) {
			next.dispose();
			input = null;
			videoSink = null;
			audioSink = null;
			tracks = [];
		}
		throw e;
	}
}

let audioIter = null;
const queued = new Set();
function stopAudio() {
	audioIter?.return?.();
	audioIter = null;
	for (const n of queued) { try { n.stop(); } catch (e) {} }
	queued.clear();
}

async function startPlayback() {
	if (!videoSink && !audioSink) { msg('error: no decodable track'); return; }
	const my = ++run;
	stopAudio();
	let vIter = null, aIter = null, firstAudio = null;
	try {
		await ac.resume();
		if (run !== my) return;
		if (videoSink) {
			vIter = videoSink.canvases();
			const first = await vIter.next();
			if (run !== my) return;
			if (first.done) { msg('stream ended'); return; }
			origin = first.value.timestamp;
			draw(first.value);
		} else {
			// Audio-only: the first decoded buffer establishes the live timeline.
			aIter = audioSink.buffers();
			const first = await aIter.next();
			if (run !== my) return;
			if (first.done) { msg('stream ended'); return; }
			origin = first.value.timestamp;
			firstAudio = first.value;
		}
		t0 = ac.currentTime + 0.15;
		rel = ts => t0 + (ts - origin);
	} catch (e) { if (run === my) msg('error: ' + e); return; }
	msg(warn ? 'warning: ' + warn : (videoSink ? '' : 'audio only'));
	ctrls.style.display = 'flex';
	paused = false;
	pauseBtn.textContent = '⏸ Pause';
	if (vIter) (async () => {
		try {
			for await (const f of vIter) {
				if (run !== my) return;
				if (paused) continue; // hold the frame, keep draining at live edge
				const wait = rel(f.timestamp) - ac.currentTime;
				if (wait > 0.015) await new Promise(r => setTimeout(r, wait * 1000 - 8));
				if (run !== my) return;
				if (!paused) draw(f);
			}
			if (run === my) msg('stream ended');
		} catch (e) { if (run === my) msg('video: ' + e); }
	})();
	if (audioSink) {
		const iter = aIter ?? audioSink.buffers(Math.max(0, origin - 1));
		audioIter = iter;
		(async () => {
			try {
				const schedule = async ({ buffer, timestamp }) => {
					if (run !== my || audioIter !== iter) return false;
					if (paused) return true;
					const due = rel(timestamp);
					if (due + buffer.duration <= ac.currentTime) return true;
					const node = ac.createBufferSource();
					node.buffer = buffer;
					node.connect(ac.destination);
					if (due >= ac.currentTime) node.start(due);
					else node.start(ac.currentTime, ac.currentTime - due);
					queued.add(node);
					node.onended = () => queued.delete(node);
					while (!paused && run === my && audioIter === iter && due - ac.currentTime >= 1)
						await new Promise(r => setTimeout(r, 100));
					return run === my && audioIter === iter;
				};
				if (firstAudio && !(await schedule(firstAudio))) return;
				for await (const b of iter) {
					if (!(await schedule(b))) return;
				}
				if (run === my && !vIter) msg('stream ended');
			} catch (e) { if (run === my && audioIter === iter) msg('audio: ' + e); }
		})();
	}
}

$('start').onclick = async () => {
	$('start').remove();
	try {
		const sel = tracks[+audioSel.value];
		const sr = sel ? await sel.track.getSampleRate() : undefined;
		ac = sr ? new (window.AudioContext || window.webkitAudioContext)({ sampleRate: sr })
			: new (window.AudioContext || window.webkitAudioContext)();
		await startPlayback();
	} catch (e) { msg('error: ' + e); }
};

const fsBtn = $('fs');
document.onfullscreenchange = () => {
	fsBtn.textContent = document.fullscreenElement ? '✕' : '⛶';
	fsBtn.title = document.fullscreenElement ? 'Exit fullscreen' : 'Fullscreen';
};
if (!document.documentElement.requestFullscreen) fsBtn.style.display = 'none';
else fsBtn.onclick = async () => {
	if (document.fullscreenElement) return document.exitFullscreen();
	try {
		await document.documentElement.requestFullscreen();
		screen.orientation?.lock?.('landscape')?.catch?.(() => {});
	} catch (e) {}
};

pauseBtn.onclick = () => {
	if (!paused) {
		paused = true;
		pauseBtn.textContent = '▶ Resume';
		msg('paused');
		for (const n of queued) { try { n.stop(); } catch (e) {} }
		queued.clear();
		return;
	}
	// Don't resume the old decoder stream: it may have buffered frames while
	// paused. Dispose it and rejoin so the relay sends its current GOP snapshot
	// followed by the live tail.
	const idx = +audioSel.value;
	const ticket = ++run;
	stopAudio();
	pauseBtn.disabled = true;
	msg('jumping to live…');
	(async () => {
		try {
			if (await openInput(idx) && run === ticket) await startPlayback();
		} catch (e) {
			if (run === ticket) msg('error: ' + e);
		} finally {
			pauseBtn.disabled = false;
		}
	})();
};

audioSel.onchange = async () => {
	if (!ac) return; // not started yet: applied on Play
	const idx = +audioSel.value;
	const ticket = ++run;
	stopAudio();
	try {
		// A forward-only stream cannot seek back, so switch by re-joining the
		// live stream (new GET) and starting the chosen track at the live edge.
		if (await openInput(idx)) await startPlayback();
	} catch (e) { if (run === ticket) msg('error: ' + e); }
};

try {
	if (await openInput()) msg(warn ? 'warning: ' + warn : 'ready');
} catch (e) { msg('error: ' + e); throw e; }
</script>
</body>
</html>
"##;

fn web_cors_headers() -> &'static str {
    "Access-Control-Allow-Origin: *\r\n\
     Cross-Origin-Resource-Policy: cross-origin\r\n\
     Access-Control-Allow-Methods: GET, HEAD, OPTIONS\r\n\
     Access-Control-Allow-Headers: Range, Content-Type\r\n\
     Access-Control-Expose-Headers: Accept-Ranges, Content-Length, Content-Range, Content-Type\r\n\
     Access-Control-Allow-Private-Network: true\r\n"
}

// Returns Some(stream generation) when this request served the media stream,
// so the accept loop can exit once the player's client is gone.
async fn web_view_request(
    mut socket: tokio::net::TcpStream,
    expected_path: String,
    addr: SocketAddr,
    cert: Arc<Vec<u8>>,
    room: Arc<String>,
    token: Arc<String>,
    stream_gen: &AtomicU64,
) -> Result<Option<u64>> {
    let request = tokio::time::timeout(Duration::from_secs(5), async {
        let mut bytes = Vec::with_capacity(1024);
        let mut buf = [0u8; 1024];
        loop {
            let n = socket.read(&mut buf).await?;
            if n == 0 {
                bail!("HTTP request ended early");
            }
            if bytes.len() + n > HTTP_REQUEST_LIMIT {
                bail!("HTTP request too large");
            }
            bytes.extend_from_slice(&buf[..n]);
            if bytes.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        Ok::<_, anyhow::Error>(String::from_utf8_lossy(&bytes).into_owned())
    })
    .await??;

    let mut first = request
        .lines()
        .next()
        .unwrap_or_default()
        .split_whitespace();
    let method = first.next().unwrap_or_default();
    let path = first
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default();
    let player_path = expected_path.trim_end_matches(".mkv");
    if path != expected_path && path != player_path {
        socket
            .write_all(b"HTTP/1.1 404 Not Found\r\nCross-Origin-Resource-Policy: cross-origin\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            .await?;
        return Ok(None);
    }
    if method == "GET" && path == player_path {
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nCache-Control: no-store\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
            WEB_PLAYER_HTML.len(),
            WEB_PLAYER_HTML
        );
        socket.write_all(response.as_bytes()).await?;
        return Ok(None);
    }

    match method {
        "OPTIONS" => {
            let response = format!(
                "HTTP/1.1 204 No Content\r\n{}Vary: Origin\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                web_cors_headers()
            );
            socket.write_all(response.as_bytes()).await?;
        }
        "HEAD" => {
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: video/x-matroska\r\nCache-Control: no-store\r\n{}Connection: close\r\n\r\n",
                web_cors_headers()
            );
            socket.write_all(response.as_bytes()).await?;
        }
        "GET" => {
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: video/x-matroska\r\nCache-Control: no-store\r\n{}Connection: close\r\n\r\n",
                web_cors_headers()
            );
            socket.write_all(response.as_bytes()).await?;
            // Delimit the HTTP body by closing the connection. This keeps the
            // Matroska stream byte-for-byte intact and lets the browser consume
            // it as an indefinite forward-only response.
            // Delimit the HTTP body by closing the connection when done. A
            // closed client surfaces as a write error inside view(); EOF on
            // the request read half is NOT treated as disconnect because
            // half-closing after the GET is legal HTTP.
            let generation = stream_gen.fetch_add(1, Ordering::SeqCst) + 1;
            if let Err(e) = view(addr, &cert, &room, &token, socket).await {
                eprintln!("web-view: stream ended: {e:#}");
            }
            return Ok(Some(generation));
        }
        _ => {
            socket.write_all(b"HTTP/1.1 405 Method Not Allowed\r\nCross-Origin-Resource-Policy: cross-origin\r\nAllow: GET, HEAD, OPTIONS\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").await?;
        }
    }
    Ok(None)
}

// Local address the OS would use to reach the internet (no packets sent).
fn local_ip() -> Option<std::net::IpAddr> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    Some(sock.local_addr().ok()?.ip())
}

async fn web_view(
    addr: SocketAddr,
    cert: Vec<u8>,
    room: String,
    token: String,
    http_port: u16,
    bind: std::net::IpAddr,
) -> Result<()> {
    let listener = tokio::net::TcpListener::bind((bind, http_port)).await?;
    let secret = web_view_secret()?;
    let path = format!("/{secret}.mkv");
    let player_path = path.trim_end_matches(".mkv");
    let host = if bind.is_unspecified() {
        local_ip().unwrap_or(bind)
    } else {
        bind
    };
    let host = if host.is_ipv6() {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    eprintln!("mkviq browser player: http://{host}:{http_port}{player_path}");
    eprintln!("mkviq browser stream: http://{host}:{http_port}{path} (raw .mkv, e.g. for Movi Player)");
    eprintln!(
        "Open the player URL in Chrome. This URL grants access to the stream; keep it private."
    );
    if !bind.is_loopback() {
        eprintln!("web-view is listening on {bind}:{http_port} (LAN) — anyone with the URL can watch.");
    }

    let cert = Arc::new(cert);
    let room = Arc::new(room);
    let token = Arc::new(token);
    let stream_gen = Arc::new(AtomicU64::new(0));
    loop {
        let (socket, _) = listener.accept().await?;
        let path = path.clone();
        let addr = addr;
        let cert = cert.clone();
        let room = room.clone();
        let token = token.clone();
        let stream_gen = stream_gen.clone();
        tokio::spawn(async move {
            match web_view_request(socket, path, addr, cert, room, token, &stream_gen).await {
                Ok(Some(generation)) => {
                    // Grace period so a page reload (new stream GET) keeps the helper alive.
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    if stream_gen.load(Ordering::SeqCst) == generation {
                        eprintln!("web-view: player disconnected, exiting");
                        std::process::exit(0);
                    }
                }
                Ok(None) => {}
                Err(e) => eprintln!("web-view: HTTP client ended: {e:#}"),
            }
        });
    }
}

// Initial viewer join with retry: the viewer may start before the relay or
// publisher exists, and a relay restart while waiting for the first stream
// must not kill it. Relay rejections (nonzero application close code) are
// permanent and returned immediately.
async fn initial_join(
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

async fn relay_rejected(conn: &quinn::Connection) -> bool {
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
async fn read_init(uni: &mut quinn::RecvStream) -> Result<(Vec<u8>, Vec<u8>)> {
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
struct ClusterTracker {
    // phase 0 = element id, 1 = size vint, 2 = body
    phase: u8,
    vint: [u8; 8],
    vlen: usize,
    need: usize,
    id: u32,
    remaining: u64,
    // child parser inside a Cluster body, only to read its Timecode (0xE7)
    c_phase: u8,
    c_vint: [u8; 8],
    c_vlen: usize,
    c_need: usize,
    c_id: u32,
    c_rem: u64,
    tc_acc: u64,
    tc_n: usize,
    tc_need: usize,
    cur_tc: Option<u64>,
    // last completed Cluster: start Timecode and spacing to the previous one
    last_tc: Option<u64>,
    last_dur: u64,
    prev_tc: Option<u64>,
}

impl ClusterTracker {
    fn new() -> Self {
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

    fn child_feed(&mut self, b: u8) {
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

    fn feed(&mut self, b: u8) -> bool {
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
fn splice_min_tc(tr: &ClusterTracker) -> u64 {
    match tr.last_tc {
        Some(tc) => tc.saturating_add(tr.last_dur.max(1)),
        None => 0,
    }
}

// Holds incoming viewer bytes until they end on a complete Cluster boundary,
// so a dropped connection never leaves a partial Cluster in the output and a
// reconnect can splice a keyframe Cluster cleanly at the end.
struct ClusterBuffer {
    bytes: Vec<u8>,
    fed: usize,   // bytes already fed to the ClusterTracker
    ready: usize, // bytes from start of `bytes` ending at a complete Cluster
}

impl ClusterBuffer {
    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            fed: 0,
            ready: 0,
        }
    }

    fn push(&mut self, data: &[u8], tracker: &mut ClusterTracker) -> Result<()> {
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

    fn take_ready(&mut self) -> Vec<u8> {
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
fn cluster_size(header: &[u8]) -> Result<u64> {
    let id_len = ebml::vint_len(header[0])?;
    let (size, _) = ebml::decode_vint(&header[id_len..], false)?;
    Ok(size)
}

// Read (possibly skipping) Clusters from a fresh join until one is a valid
// splice point: starts with a keyframe and is at/after `min_tc`. Returns the
// complete Cluster bytes (header + payload).
async fn read_splice_cluster(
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
async fn fresh_join(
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
struct RelayRejected;
impl std::fmt::Display for RelayRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("relay rejected viewer")
    }
}
impl std::error::Error for RelayRejected {}

// The relay closes a viewer connection with application code 2 when the room's
// stream was damaged mid-Cluster and the viewer must rejoin.
async fn was_stream_reset(conn: &quinn::Connection) -> bool {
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
async fn reconnect_join(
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

// --- view-side disk spool (time-shift buffer) ------------------------------

struct SpoolState {
    // absolute stream positions (monotonic counters; wrap via % size)
    w: u64,
    r: u64,
    closed: bool,
}

// Fixed-size disk-backed ring. Producer (QUIC reader) blocks when full;
// consumer (stdout writer) blocks when empty, so a paused player only delays
// the consumer while the producer keeps draining the live stream to disk.
struct Spool {
    file: std::fs::File,
    size: u64,
    st: Mutex<SpoolState>,
    readable: Notify,
    writable: Notify,
}

// Distinct spool files for concurrent Spools in one process (tests, embedding).
static SPOOL_ID: AtomicU64 = AtomicU64::new(0);

impl Spool {
    fn new(size: u64) -> Result<Self> {
        // create_new (O_EXCL) refuses pre-existing files/symlinks; the file is
        // unlinked immediately after opening, so it cannot be leaked on SIGKILL.
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let mut file = None;
        for _ in 0..1000u32 {
            let id = SPOOL_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "mkviq-spool-{}-{stamp:x}-{id}.mkv",
                std::process::id()
            ));
            let mut opts = OpenOptions::new();
            opts.read(true).write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            match opts.open(&path) {
                Ok(f) => {
                    let _ = std::fs::remove_file(&path);
                    file = Some(f);
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
        let file = file.ok_or_else(|| anyhow!("cannot create spool temp file"))?;
        file.set_len(size)?;
        Ok(Self {
            file,
            size,
            st: Mutex::new(SpoolState {
                w: 0,
                r: 0,
                closed: false,
            }),
            readable: Notify::new(),
            writable: Notify::new(),
        })
    }

    // Write as much of `data` as fits right now; returns bytes written (0 = full).
    fn try_push(&self, data: &[u8]) -> Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        let mut st = self.st.lock().unwrap();
        let free = self.size - (st.w - st.r);
        if free == 0 {
            return Ok(0);
        }
        let woff = st.w % self.size;
        let take = free.min(data.len() as u64) as usize;
        // `take` <= size, so it spans at most one ring wrap.
        let first = take.min((self.size - woff) as usize);
        let n = write_at(&self.file, &data[..first], woff)?;
        if n != first {
            bail!("spool short write ({n} of {first} bytes)");
        }
        if take > first {
            let m = write_at(&self.file, &data[first..take], 0)?;
            if m != take - first {
                bail!("spool short write ({m} of {} bytes)", take - first);
            }
        }
        st.w += take as u64;
        self.readable.notify_one();
        Ok(take)
    }

    async fn wait_writable(&self) {
        self.writable.notified().await;
    }

    #[allow(dead_code)] // used by tests; the producer pushes via try_push
    async fn push(&self, mut data: &[u8]) -> Result<()> {
        while !data.is_empty() {
            let n = self.try_push(data)?;
            if n == 0 {
                self.writable.notified().await;
            } else {
                data = &data[n..];
            }
        }
        Ok(())
    }

    async fn pop(&self) -> Result<Option<Vec<u8>>> {
        loop {
            let ready = {
                let mut st = self.st.lock().unwrap();
                let avail = st.w - st.r;
                if avail == 0 {
                    if st.closed {
                        return Ok(None);
                    }
                    None
                } else {
                    let roff = st.r % self.size;
                    let take = avail.min(self.size - roff).min(64 * 1024) as usize;
                    let mut buf = vec![0u8; take];
                    let n = read_at(&self.file, &mut buf, roff)?;
                    if n != take {
                        bail!("spool short read ({n} of {take} bytes)");
                    }
                    st.r += take as u64;
                    self.writable.notify_one();
                    Some(buf)
                }
            };
            match ready {
                Some(b) => return Ok(Some(b)),
                None => self.readable.notified().await,
            }
        }
    }

    fn close(&self) {
        let mut st = self.st.lock().unwrap();
        st.closed = true;
        self.readable.notify_one();
    }

    // Consumer position in absolute stream bytes.
    fn r(&self) -> u64 {
        self.st.lock().unwrap().r
    }

    // Drop everything queued past `b` (jump-to-live); fails if the consumer
    // already passed that point.
    fn truncate_to(&self, b: u64) -> bool {
        let mut st = self.st.lock().unwrap();
        if st.r <= b && b <= st.w {
            st.w = b;
            self.writable.notify_one();
            true
        } else {
            false
        }
    }
}

fn resolve_addr(s: &str) -> Result<SocketAddr> {
    let addrs: Vec<SocketAddr> = s.to_socket_addrs()?.collect();
    // relay binds IPv4 0.0.0.0; prefer v4 when "localhost" resolves to ::1 first
    addrs
        .iter()
        .find(|a| a.is_ipv4())
        .or(addrs.first())
        .copied()
        .ok_or_else(|| anyhow!("cannot resolve {s}"))
}

fn addr_arg(args: &[String]) -> Result<SocketAddr> {
    let s = args.get(2).ok_or_else(|| anyhow!("missing <host:port>"))?;
    resolve_addr(s)
}

fn read_cert(path: &str) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| anyhow!("cannot read cert {path}: {e}"))
}

fn room_token_args(args: &[String]) -> Result<(&str, &str)> {
    let room = args.get(3).ok_or_else(|| anyhow!("missing <room>"))?;
    let token = args.get(4).ok_or_else(|| anyhow!("missing <token>"))?;
    Ok((room, token))
}

// Client cert path: optional 4th arg, defaults to ./mkviq.cert written by serve.
fn cert_arg(args: &[String]) -> Result<Vec<u8>> {
    let path = args.get(5).map(String::as_str).unwrap_or(CERT_FILE);
    read_cert(path)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("serve") => {
            let (port, token) = match (args.get(2), args.get(3)) {
                (Some(p), Some(t)) => (p.parse::<u16>()?, t.clone()),
                _ => bail!(
                    "usage: mkviq serve <port> <token> [--buffer-mb N] [--max-init-mb N] [--idle-sec N]"
                ),
            };
            if !valid_token(&token) {
                bail!(
                    "token must be 1..={} non-whitespace bytes",
                    MAX_HANDSHAKE - 64 - 3
                );
            }
            let mut buffer_mb: u64 = 4;
            let mut max_init_mb: u64 = DEFAULT_MAX_INIT_MB;
            let mut idle_sec: u64 = PUBLISHER_IDLE_TIMEOUT.as_secs();
            let mut i = 4;
            while i < args.len() {
                let flag = args[i].clone();
                let num: u64 = args
                    .get(i + 1)
                    .ok_or_else(|| anyhow!("{flag} needs a value"))?
                    .parse()
                    .map_err(|_| anyhow!("{flag} expects a number"))?;
                match flag.as_str() {
                    "--buffer-mb" => buffer_mb = num,
                    "--max-init-mb" => max_init_mb = num,
                    "--idle-sec" => idle_sec = num,
                    other => bail!("unknown serve argument {other:?}"),
                }
                i += 2;
            }
            if buffer_mb == 0 || buffer_mb > 8192 {
                bail!("--buffer-mb must be 1..=8192");
            }
            if max_init_mb == 0 || max_init_mb > 1024 {
                bail!("--max-init-mb must be 1..=1024");
            }
            if idle_sec == 0 || idle_sec > 86400 {
                bail!("--idle-sec must be 1..=86400");
            }
            let (cfg, _cert) = load_or_create_server_config()?;
            let endpoint = Endpoint::server(cfg, format!("0.0.0.0:{port}").parse()?)?;
            eprintln!(
                "mkviq relay listening on udp :{port} (token required, cert {CERT_FILE} + key {KEY_FILE}, live buffer {buffer_mb} MB ≈ {} chunks, max init {max_init_mb} MB, publisher idle {idle_sec} s)",
                ring_events(buffer_mb)
            );
            run(
                endpoint,
                Arc::new(Mutex::new(HashMap::new())),
                Arc::new(token),
                buffer_mb,
                max_init_mb,
                Duration::from_secs(idle_sec),
            )
            .await
        }
        Some("publish") => {
            let (room, token) = room_token_args(&args)?;
            publish(
                addr_arg(&args)?,
                &cert_arg(&args)?,
                room,
                token,
                tokio::io::stdin(),
            )
            .await
        }
        Some("view") => {
            let mut pos: Vec<&str> = Vec::new();
            let mut spool_mb: u64 = 0;
            let mut record: Option<PathBuf> = None;
            let mut i = 2;
            while i < args.len() {
                if args[i] == "--record" {
                    record = Some(PathBuf::from(
                        args.get(i + 1)
                            .ok_or_else(|| anyhow!("--record needs a file path"))?,
                    ));
                    i += 2;
                } else if args[i] == "--spool-mb" {
                    spool_mb = args
                        .get(i + 1)
                        .ok_or_else(|| anyhow!("--spool-mb needs a value"))?
                        .parse()
                        .map_err(|_| anyhow!("--spool-mb expects a number of MB"))?;
                    if spool_mb == 0 || spool_mb > 65536 {
                        bail!("--spool-mb must be 1..=65536");
                    }
                    i += 2;
                } else {
                    pos.push(&args[i]);
                    i += 1;
                }
            }
            if pos.len() < 3 {
                bail!(
                    "usage: mkviq view <host:port> <room> <token> [cert] [--spool-mb N] [--record FILE]"
                );
            }
            let cert = read_cert(pos.get(3).copied().unwrap_or(CERT_FILE))?;
            view_spool(
                resolve_addr(pos[0])?,
                &cert,
                pos[1],
                pos[2],
                spool_mb,
                record,
                tokio::io::stdout(),
            )
            .await
        }
        Some("web-view") => {
            let mut pos: Vec<&str> = Vec::new();
            let mut http_port = WEB_VIEW_DEFAULT_PORT;
            let mut bind: std::net::IpAddr = "127.0.0.1".parse().unwrap();
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--http-port" => {
                        http_port = args
                            .get(i + 1)
                            .ok_or_else(|| anyhow!("--http-port needs a value"))?
                            .parse()
                            .map_err(|_| anyhow!("--http-port expects a port number"))?;
                        if http_port == 0 {
                            bail!("--http-port must be 1..=65535");
                        }
                        i += 2;
                    }
                    "--bind" => {
                        bind = args
                            .get(i + 1)
                            .ok_or_else(|| anyhow!("--bind needs a value"))?
                            .parse()
                            .map_err(|_| anyhow!("--bind expects an IP address (e.g. 0.0.0.0)"))?;
                        i += 2;
                    }
                    _ => {
                        pos.push(&args[i]);
                        i += 1;
                    }
                }
            }
            if pos.len() < 3 || pos.len() > 4 {
                bail!(
                    "usage: mkviq web-view <host:port> <room> <token> [cert] [--http-port N] [--bind ADDR]"
                );
            }
            let cert = read_cert(pos.get(3).copied().unwrap_or(CERT_FILE))?;
            web_view(
                resolve_addr(pos[0])?,
                cert,
                pos[1].to_string(),
                pos[2].to_string(),
                http_port,
                bind,
            )
            .await
        }
        _ => {
            eprintln!(
                "usage:\n  mkviq serve <port> <token> [--buffer-mb N] [--max-init-mb N] [--idle-sec N]  relay (defaults: 4 MB / 64 MB / 300 s)\n  mkviq publish <host:port> <room> <token> [cert] read live .mkv from stdin\n  mkviq view <host:port> <room> <token> [cert] [--spool-mb N] [--record FILE]\n  mkviq web-view <host:port> <room> <token> [cert] [--http-port N] [--bind ADDR] local HTTP player page + raw stream"
            );
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ebml::testmkv;

    #[test]
    fn gop_buf_snapshot_and_drain() {
        fn cat(snap: &[Arc<Vec<u8>>]) -> Vec<u8> {
            snap.iter().flat_map(|c| c.iter().copied()).collect()
        }
        let mut g = GopBuf::default();
        assert!(g.is_empty());
        assert_eq!(g.len(), 0);
        g.push_slice(b"");
        assert!(g.is_empty());
        g.push_slice(b"abc");
        g.push_slice(b"defg");
        assert_eq!(g.len(), 7);
        let snap = g.snapshot();
        assert_eq!(cat(&snap), b"abcdefg");
        // Drain whole chunk boundary.
        g.drain_front(3);
        assert_eq!(g.len(), 4);
        assert_eq!(cat(&g.snapshot()), b"defg");
        // Snapshot taken before mutation still holds the old bytes.
        assert_eq!(cat(&snap), b"abcdefg");
        // Partial-chunk drain splits correctly.
        g.drain_front(2);
        assert_eq!(g.len(), 2);
        assert_eq!(cat(&g.snapshot()), b"fg");
        // clear() drops the room's references but old snapshots stay valid.
        g.clear();
        assert!(g.is_empty());
        assert_eq!(cat(&snap), b"abcdefg");
        // Draining more than present empties safely.
        g.push_slice(b"xy");
        g.drain_front(99);
        assert!(g.is_empty());
    }

    #[test]
    fn splice_min_tc_handles_missing_last_tc() {
        let mut tr = ClusterTracker::new();
        assert_eq!(
            splice_min_tc(&tr),
            0,
            "no Cluster handled yet: TC 0 keyframe is valid"
        );
        tr.last_tc = Some(100);
        tr.last_dur = 40;
        assert_eq!(splice_min_tc(&tr), 140);
        tr.last_dur = 0;
        assert_eq!(splice_min_tc(&tr), 101);
    }

    // view() never EOFs now (viewers outlive publishers); collect what arrives
    // within `dur` and let the timeout cancel the read.
    async fn view_for(
        addr: SocketAddr,
        cert: &[u8],
        room: &str,
        token: &str,
        dur: Duration,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        let _ = tokio::time::timeout(dur, view(addr, cert, room, token, &mut buf)).await;
        buf
    }

    // End-to-end: publisher pipes a synthetic Matroska stream, a late viewer
    // joins mid-stream and must receive init + keyframe cluster + live clusters.
    #[tokio::test]
    async fn relay_midstream_join() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let init = testmkv::init();
        let c1 = testmkv::cluster(true, b"frame1");
        let c2 = testmkv::cluster(false, b"frame2");

        // publisher: init + keyframe cluster, pause so the viewer joins mid-stream
        let pub_task = tokio::spawn({
            let (cert, init, c1, c2) = (cert.clone(), init.clone(), c1.clone(), c2.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&init).await.unwrap();
                send.write_all(&c1).await.unwrap();
                tokio::time::sleep(Duration::from_millis(300)).await;
                send.write_all(&c2).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        });

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        pub_task.await.unwrap();
        let got = viewer.await.unwrap();

        let mut want = init.clone();
        want.extend(&c1);
        want.extend(&c2);
        assert_eq!(got, want);

        // A viewer joining after the publisher ended still gets the snapshot.
        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        assert_eq!(late, want);
    }

    #[tokio::test]
    async fn auth_and_room_isolation() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("sekret".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        // wrong token: closed before any media
        let mut buf = Vec::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            view(addr, &cert, "r", "wrong", &mut buf),
        )
        .await
        .expect("bad-token conn should close promptly");
        assert!(res.is_err());
        assert!(buf.is_empty());

        let stream = {
            let mut s = testmkv::init();
            s.extend(testmkv::cluster(true, b"frame"));
            s
        };
        let pub_task = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P roomA sekret\n").await.unwrap();
                send.write_all(&stream).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        // viewer in another room never receives room A's stream
        let other = view_for(addr, &cert, "roomB", "sekret", Duration::from_millis(400)).await;
        assert!(other.is_empty(), "room B must not receive room A's stream");

        let got = view_for(addr, &cert, "roomA", "sekret", Duration::from_millis(800)).await;
        pub_task.await.unwrap();
        assert_eq!(got, stream);
    }

    #[test]
    fn buffer_mb_maps_to_ring_events() {
        assert_eq!(ring_events(1), 256);
        assert_eq!(ring_events(4), 1024);
        assert_eq!(ring_events(64), 16384);
        assert_eq!(ring_events(0), 16);
    }

    #[tokio::test]
    async fn spool_ring_wraps_and_survives_paused_consumer() {
        let spool = Arc::new(Spool::new(16 * 1024).unwrap());
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let producer = {
            let (spool, data) = (spool.clone(), data.clone());
            tokio::spawn(async move {
                // >6x the ring size: wraps and backpressures while the
                // consumer is "paused" (not popping yet).
                spool.push(&data).await.unwrap();
                spool.close();
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await; // paused consumer: producer fills ring and waits
        assert!(
            !producer.is_finished(),
            "producer must block on a full ring while paused"
        );
        let mut got = Vec::new();
        while let Some(c) = spool.pop().await.unwrap() {
            got.extend_from_slice(&c);
        }
        producer.await.unwrap();
        assert_eq!(got, data);
    }

    #[tokio::test]
    async fn try_push_writes_across_ring_wrap() {
        let spool = Spool::new(1024).unwrap();
        assert_eq!(spool.try_push(&vec![1u8; 800]).unwrap(), 800);
        spool.pop().await.unwrap().unwrap();
        // w = r = 800: 800 bytes fit contiguously then 224 at the ring end,
        // 176 after wrapping. The whole push must be accepted in one call.
        let n = spool.try_push(&vec![2u8; 400]).unwrap();
        assert_eq!(n, 400, "wrapped push should use free space after the wrap");
        let mut got = Vec::new();
        while got.len() < 400 {
            got.extend_from_slice(&spool.pop().await.unwrap().unwrap());
        }
        assert_eq!(got.len(), 400);
        assert!(got.iter().all(|&b| b == 2));
    }

    #[test]
    fn cluster_tracker_finds_cluster_boundaries() {
        let init = testmkv::init();
        let c1 = testmkv::cluster(true, b"a");
        let c2 = testmkv::cluster(false, b"b");
        let mut tr = ClusterTracker::new();
        let mut bounds = Vec::new();
        let all = [init.clone(), c1.clone(), c2.clone()].concat();
        for (i, &b) in all.iter().enumerate() {
            if tr.feed(b) {
                bounds.push(i + 1);
            }
        }
        let e1 = init.len() + c1.len();
        assert_eq!(bounds, vec![e1, e1 + c2.len()]);
    }

    // A known-size Segment (normal file, not live stream) is still descended
    // into so Cluster boundaries inside it are found.
    #[test]
    fn cluster_tracker_descends_known_size_segment() {
        let ebml = testmkv::el(
            &[0x1A, 0x45, 0xDF, 0xA3],
            &testmkv::el(&[0x42, 0x82], b"matroska"),
        );
        let info = testmkv::el(
            &[0x15, 0x49, 0xA9, 0x66],
            &testmkv::el(&[0x2A, 0xD7, 0xB1], &[0x0F, 0x42, 0x40]),
        );
        let c1 = cluster_at(100, true, b"a");
        let c2 = cluster_at(200, false, b"b");
        let mut body = info;
        body.extend(&c1);
        body.extend(&c2);
        assert!(body.len() < 127);
        let mut seg = vec![0x18, 0x53, 0x80, 0x67, 0x80 | body.len() as u8];
        seg.extend(&body);
        let all = [ebml, seg].concat();
        let mut tr = ClusterTracker::new();
        let mut tcs = Vec::new();
        for &b in &all {
            if tr.feed(b) {
                tcs.push(tr.last_tc.unwrap());
            }
        }
        assert_eq!(tcs, vec![100, 200]);
    }

    #[tokio::test]
    async fn view_record_writes_received_stream() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));
        let pub_task = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                publish(addr, &cert, "live", "tok", &stream[..])
                    .await
                    .unwrap();
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;

        let rec_path =
            std::env::temp_dir().join(format!("mkviq-test-rec-{}.mkv", std::process::id()));
        let mut out = Vec::new();
        let _ = tokio::time::timeout(
            Duration::from_millis(500),
            view_spool(
                addr,
                &cert,
                "live",
                "tok",
                0,
                Some(rec_path.clone()),
                &mut out,
            ),
        )
        .await;
        pub_task.await.unwrap();
        assert_eq!(out, stream);
        assert_eq!(std::fs::read(&rec_path).unwrap(), stream);
        let _ = std::fs::remove_file(&rec_path);
    }

    #[tokio::test]
    async fn spool_truncate_drops_queued_backlog() {
        let spool = Spool::new(64).unwrap();
        spool.push(b"abcdefghij").await.unwrap(); // w = 10
        assert!(spool.truncate_to(6)); // drop "ghij"
        assert_eq!(spool.pop().await.unwrap(), Some(b"abcdef".to_vec()));
        assert_eq!(spool.r(), 6);
        assert!(!spool.truncate_to(4), "cannot truncate behind the consumer");
        spool.push(b"XYZ").await.unwrap(); // continues at absolute offset 6
        assert_eq!(spool.pop().await.unwrap(), Some(b"XYZ".to_vec()));
        spool.close();
        assert_eq!(spool.pop().await.unwrap(), None);
    }

    #[tokio::test]
    async fn slow_viewer_is_disconnected_not_gapped() {
        let (tx, mut rx) = broadcast::channel::<Event>(2);
        tx.send(Event::Chunk(b"a".to_vec())).unwrap();
        tx.send(Event::Chunk(b"b".to_vec())).unwrap();
        tx.send(Event::Chunk(b"c".to_vec())).unwrap();
        let mut out = Vec::new();
        let err = pump(&mut rx, &mut out).await.unwrap_err();
        assert!(
            err.to_string().contains("lagged"),
            "unexpected error: {err}"
        );
        assert!(out.is_empty(), "lagged viewer must not get a gapped stream");

        let (tx, mut rx) = broadcast::channel::<Event>(8);
        tx.send(Event::Init(b"i".to_vec())).unwrap();
        tx.send(Event::Chunk(b"a".to_vec())).unwrap();
        tx.send(Event::Chunk(b"b".to_vec())).unwrap();
        drop(tx); // relay gone -> receiver ends
        let mut out = Vec::new();
        pump(&mut rx, &mut out).await.unwrap();
        assert_eq!(out, b"iab");
    }

    // A rejected second publisher cannot disturb an active stream, and a rogue
    // publisher sending garbage does not wipe the cached snapshot.
    #[tokio::test]
    async fn second_publisher_rejected_and_bad_stream_preserves_snapshot() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));

        // publisher A stays connected for a while
        let pub_a = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&stream).await.unwrap();
                tokio::time::sleep(Duration::from_millis(500)).await;
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;

        // publisher B is rejected while A is active
        let b = publish(addr, &cert, "live", "tok", &b"garbage"[..]).await;
        assert!(b.is_err(), "second concurrent publisher must be rejected");
        assert!(
            b.unwrap_err()
                .to_string()
                .contains("already has a publisher")
        );

        // viewer still gets A's stream untouched
        let got = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        assert_eq!(got, stream);
        pub_a.await.unwrap();

        // now that A is gone, a rogue publisher with garbage is rejected and
        // must leave the cached snapshot intact for late joiners
        let rogue = publish(addr, &cert, "live", "tok", &b"garbage"[..]).await;
        assert!(rogue.is_err(), "non-Matroska publisher must be rejected");
        assert!(
            rogue
                .unwrap_err()
                .to_string()
                .contains("relay rejected publisher")
        );
        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        assert_eq!(late, stream, "snapshot must survive a failed publisher");
    }

    // An oversized element header is rejected before allocation and the relay
    // keeps serving other publishers.
    #[tokio::test]
    async fn oversized_element_rejected_relay_survives() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let mut bad = testmkv::init();
        // Info element id + 8-byte vint size = 4 GB
        bad.extend_from_slice(&[
            0x15, 0x49, 0xA9, 0x66, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
        ]);
        let r = publish(addr, &cert, "live", "tok", &bad[..]).await;
        assert!(r.is_err(), "oversized element must be rejected");

        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));
        let pub_task = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                publish(addr, &cert, "live", "tok", &stream[..])
                    .await
                    .unwrap();
            }
        });
        let got = view_for(addr, &cert, "live", "tok", Duration::from_millis(500)).await;
        pub_task.await.unwrap();
        assert_eq!(got, stream);
    }

    // Stalled connections (a publisher mid-cluster, or a connection that never
    // opens a stream) are dropped after their timeout and release the room slot.
    #[tokio::test]
    async fn stalled_and_idle_connections_are_dropped() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            Duration::from_millis(200),
        ));

        // idle connection that completes the handshake but never opens a stream
        let (_idle_ep, idle_conn) = connect(addr, &cert).await.unwrap();

        // publisher sends init + a Cluster header claiming 1 MB, then stalls
        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        let mut partial = testmkv::init();
        partial.extend_from_slice(&[0x1F, 0x43, 0xB6, 0x75, 0x2F, 0x42, 0x40, b'a', b'b']);
        send.write_all(&partial).await.unwrap();

        let closed = tokio::time::timeout(Duration::from_secs(8), pub_conn.closed())
            .await
            .expect("stalled publisher must be dropped, not hang");
        assert!(
            matches!(&closed, quinn::ConnectionError::ApplicationClosed(ac) if ac.error_code.into_inner() == 1),
            "expected relay error close, got {closed:?}"
        );
        drop(send);

        tokio::time::timeout(Duration::from_secs(8), idle_conn.closed())
            .await
            .expect("idle connection must be closed");

        // the room slot is free again
        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));
        publish(addr, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();
    }

    // Parse a viewer output byte stream: returns (init bytes, Cluster Timecodes).
    // Panics on any non-Cluster element after the first Cluster (e.g. a second
    // EBML/Segment header from a concatenated stream).
    async fn split_stream(bytes: &[u8]) -> (Vec<u8>, Vec<u64>) {
        let mut r = bytes;
        let first = ebml::read_element(&mut r).await.unwrap().unwrap();
        assert_eq!(first.id, ebml::ID_EBML);
        let mut init = first.header;
        init.extend(first.data);
        init.extend(ebml::read_segment_header(&mut r).await.unwrap());
        let mut tcs = Vec::new();
        loop {
            let Some((id, header, size)) = ebml::read_header(&mut r).await.unwrap() else {
                break;
            };
            let data = ebml::read_bytes(&mut r, size as usize).await.unwrap();
            if id == ebml::ID_CLUSTER {
                tcs.push(ebml::cluster_timecode(&data).unwrap());
            } else {
                init.extend(header);
                init.extend(data);
                if !tcs.is_empty() {
                    panic!("unexpected non-Cluster element {id:#x} after first Cluster");
                }
            }
        }
        (init, tcs)
    }

    // Minimal single-video-track init whose Tracks fields can vary per case.
    fn init_with_track(track_type: &[u8], codec_private: &[u8]) -> Vec<u8> {
        let mut out = testmkv::el(
            &[0x1A, 0x45, 0xDF, 0xA3],
            &testmkv::el(&[0x42, 0x82], b"matroska"),
        );
        out.extend_from_slice(&[
            0x18, 0x53, 0x80, 0x67, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ]);
        out.extend(testmkv::el(
            &[0x15, 0x49, 0xA9, 0x66],
            &testmkv::el(&[0x2A, 0xD7, 0xB1], &[0x0F, 0x42, 0x40]),
        ));
        let mut video = testmkv::el(&[0xD7], &[1]);
        video.extend(testmkv::el(&[0x83], track_type));
        video.extend(testmkv::el(&[0x86], b"V_MPEG4/ISO/AVC"));
        video.extend(testmkv::el(&[0x63, 0xA2], codec_private));
        out.extend(testmkv::el(
            &[0x16, 0x54, 0xAE, 0x6B],
            &testmkv::el(&[0xAE], &video),
        ));
        out
    }

    fn cluster_without_timecode(keyframe: bool, payload: &[u8]) -> Vec<u8> {
        let mut body = testmkv::simple_block(1, keyframe, payload);
        body.extend(testmkv::simple_block(2, true, b"aud"));
        testmkv::el(&[0x1F, 0x43, 0xB6, 0x75], &body)
    }

    // A viewer connection survives a compatible publisher reconnect: the new
    // publisher's Clusters are spliced into the existing stream (no second
    // header, Timecodes rebased on the old timeline).
    #[tokio::test]
    async fn viewer_survives_publisher_reconnect() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;

        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, true, b"c"));
        stream2.extend(cluster_at(100, false, b"d"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(2500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !viewer.is_finished(),
            "viewer must stay connected after publisher leaves"
        );
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        let got = viewer.await.unwrap();
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(
            got_init, init,
            "compatible reconnect must keep the original init"
        );
        assert_eq!(tcs, vec![0, 100, 200, 300]);
        for frame in [b"a".as_slice(), b"b", b"c", b"d"] {
            assert!(
                got.windows(frame.len()).any(|w| w == frame),
                "missing frame {frame:?}"
            );
        }
    }

    // A reconnecting Cluster whose keyframe video block sits after >64 KB of
    // audio data must still be recognized as a keyframe and spliced (no second
    // EBML header).
    #[tokio::test]
    async fn reconnect_keyframe_found_after_64k_prefix() {
        fn el_long(id: &[u8], payload: &[u8]) -> Vec<u8> {
            let n = payload.len();
            let mut out = id.to_vec();
            out.extend_from_slice(&[0x10 | (n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8]);
            out.extend_from_slice(payload);
            out
        }
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        // 70 KB audio SimpleBlock (track 2), then the video keyframe block.
        let mut blk = vec![0x82, 0, 0, 0x80];
        blk.extend_from_slice(&vec![0u8; 70_000]);
        let mut body = testmkv::el(&[0xE7], &0u16.to_be_bytes());
        body.extend(el_long(&[0xA3], &blk));
        body.extend(testmkv::simple_block(1, true, b"c"));
        let mut stream2 = init.clone();
        stream2.extend(el_long(&[0x1F, 0x43, 0xB6, 0x75], &body));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(got_init, init, "late keyframe must splice under old init");
        assert_eq!(tcs, vec![0, 100, 200]);
    }

    // After the relay starts rejecting viewers (token rotated), a viewer whose
    // connection drops must surface the error instead of retrying forever.
    #[tokio::test]
    async fn reconnect_gives_up_on_relay_rejection() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        let control = endpoint.clone();
        let _server1 = tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        let (proxy_addr, proxy_target) = udp_proxy(addr).await;
        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move {
                let mut buf = Vec::new();
                tokio::time::timeout(
                    Duration::from_secs(3),
                    view(proxy_addr, &cert, "live", "tok", &mut buf),
                )
                .await
            }
        });
        let mut stream = testmkv::init();
        stream.extend(cluster_at(0, true, b"a"));
        publish(addr, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let endpoint2 = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr2 = endpoint2.local_addr().unwrap();
        let _server2 = tokio::spawn(run(
            endpoint2,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("rotated".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        proxy_target.send(addr2).unwrap();
        control.close(0u32.into(), b"restart");

        let joined = tokio::time::timeout(Duration::from_secs(2), viewer)
            .await
            .expect("viewer must stop retrying on permanent rejection")
            .unwrap();
        let res = joined.expect("viewer must return, not hit its own timeout");
        assert!(res.is_err(), "relay rejection must be surfaced");
    }

    // Different Tracks/CodecPrivate cannot share a Segment: the old behavior
    // (concatenated second EBML/Segment header) remains the fallback.
    #[tokio::test]
    async fn reconnect_tracks_changed_appends_new_init() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init1 = init_with_track(&[1], b"cp1");
        let init2 = init_with_track(&[1], b"cp2");
        assert_ne!(init1, init2);
        let mut stream1 = init1.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        let mut stream2 = init2.clone();
        stream2.extend(cluster_at(0, true, b"b"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();

        let mut want = stream1;
        want.extend(&stream2);
        assert_eq!(
            got, want,
            "incompatible Tracks must append a new EBML/Segment header"
        );
    }

    // A viewer joining after a splice gets a GOP snapshot from the new
    // publisher with rebased Timecodes under the original init.
    #[tokio::test]
    async fn reconnect_late_viewer_gets_continuous_snapshot() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        let mut stream2 = init.clone();
        // Nonzero local start (e.g. a remuxed source): the first spliced
        // Cluster must map to the target TC, not target + 5000.
        stream2.extend(cluster_at(5000, true, b"c"));
        stream2.extend(cluster_at(5100, false, b"d"));

        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        let (got_init, tcs) = split_stream(&late).await;
        assert_eq!(got_init, init);
        // Snapshot starts at publisher 2's keyframe on the rebased timeline.
        assert_eq!(tcs, vec![200, 300]);
    }

    // A reconnect whose first Cluster is not a keyframe cannot be spliced after
    // the old encoder's frames: fall back to a new Matroska segment.
    #[tokio::test]
    async fn reconnect_non_keyframe_first_cluster_falls_back() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, false, b"c"));
        stream2.extend(cluster_at(100, true, b"d"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();

        let mut want = stream1;
        want.extend(&stream2);
        assert_eq!(got, want, "non-keyframe reconnect must start a new segment");
    }

    // If a publisher dies mid-Cluster, the next compatible publisher must not
    // splice after the truncated Cluster; it starts a fresh segment instead.
    #[tokio::test]
    async fn truncated_cluster_forces_new_segment() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let c1 = cluster_at(0, true, b"a");
        let c2 = cluster_at(100, false, b"b");
        let cut = 10;
        let mut p1_truncated = init.clone();
        p1_truncated.extend(&c1);
        p1_truncated.extend(&c2[..cut]);

        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, true, b"c"));

        let _ = publish(addr, &cert, "live", "tok", &p1_truncated[..]).await; // errors: truncated
        // The truncated snapshot must not be served to viewers joining meanwhile.
        let during = view_for(addr, &cert, "live", "tok", Duration::from_millis(300)).await;
        assert!(
            during.is_empty(),
            "truncated stream must not serve a partial snapshot"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        // After the truncated publisher, publisher 2 must start a new segment
        // instead of being spliced after the partial Cluster: its snapshot TC
        // is its own 0 rather than rebased past publisher 1's TC 100.
        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        let (got_init, tcs) = split_stream(&late).await;
        assert_eq!(got_init, init);
        assert_eq!(
            tcs,
            vec![0],
            "publisher after a truncated Cluster must start a new segment"
        );
    }

    // A connected viewer must be reset cleanly when the publisher dies
    // mid-Cluster: no partial Cluster plus swallowed init; it rejoins and gets
    // the next publisher's fresh segment.
    #[tokio::test]
    async fn mid_cluster_publisher_death_resets_connected_viewer() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let c1 = cluster_at(0, true, b"a");
        let c2 = cluster_at(100, false, b"bbbbbbbbbbbbbbbbbbbb");
        let k1 = cluster_at(0, true, b"c");

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let pub1 = tokio::spawn({
            let (cert, init, c1, c2) = (cert.clone(), init.clone(), c1.clone(), c2.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&init).await.unwrap();
                send.write_all(&c1).await.unwrap();
                // Let the viewer join and catch up on c1 before breaking mid-Cluster.
                tokio::time::sleep(Duration::from_millis(250)).await;
                send.write_all(&c2[..20]).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        pub1.await.unwrap();

        let mut stream2 = init.clone();
        stream2.extend(&k1);
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        let got = viewer.await.unwrap();
        let mut want = init.clone();
        want.extend(&c1);
        want.extend(&init);
        want.extend(&k1);
        assert_eq!(
            got, want,
            "reset viewer must get a clean new segment, not corrupt framing"
        );
    }

    // A snapshot is only served once a keyframe starts it: a stream whose first
    // Clusters are non-keyframes must not hand viewers a corrupt snapshot.
    #[tokio::test]
    async fn snapshot_waits_for_keyframe() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let delta = cluster_at(0, false, b"d");
        let kf = cluster_at(100, true, b"k");

        let pub_task = tokio::spawn({
            let (cert, init, delta, kf) = (cert.clone(), init.clone(), delta.clone(), kf.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&init).await.unwrap();
                send.write_all(&delta).await.unwrap();
                tokio::time::sleep(Duration::from_millis(600)).await;
                send.write_all(&kf).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        let early = view_for(addr, &cert, "live", "tok", Duration::from_millis(250)).await;
        assert!(
            early.is_empty(),
            "must not serve a snapshot that starts with a non-keyframe"
        );
        pub_task.await.unwrap();

        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        let (got_init, tcs) = split_stream(&late).await;
        assert_eq!(got_init, init);
        assert_eq!(
            tcs,
            vec![100],
            "snapshot must start at the keyframe, not the leading delta"
        );
    }

    // A relay rejection is reported even when stdin is silent (no bytes flow).
    #[tokio::test]
    async fn publish_reports_rejection_with_silent_stdin() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let (_writer, reader) = tokio::io::duplex(64); // stays open, sends nothing
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            publish(addr, &cert, "live", "wrong", reader),
        )
        .await
        .expect("publish must not block on silent stdin after relay rejection");
        let err = res.unwrap_err().to_string();
        assert!(err.contains("bad token"), "unexpected error: {err}");
    }

    // Jump-to-live must not hang forever when no live keyframe arrives.
    #[tokio::test]
    async fn fresh_join_times_out_without_live_keyframe() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let mut stream = testmkv::init();
        stream.extend(cluster_at(0, true, b"a"));
        publish(addr, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();

        let mut cur_init = testmkv::init();
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                500,
                false,
                Duration::from_millis(200),
            ),
        )
        .await
        .expect("fresh_join must time out on its own");
        let err = res
            .err()
            .expect("no live keyframe should fail the jump")
            .to_string();
        assert!(err.contains("no live keyframe"), "unexpected error: {err}");

        // Empty room with no publisher at all: the wait must bound read_init too.
        let mut empty_init = testmkv::init();
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            fresh_join(
                addr,
                &cert,
                "empty-room",
                "tok",
                &mut empty_init,
                0,
                false,
                Duration::from_millis(200),
            ),
        )
        .await
        .expect("fresh_join must time out when no publisher exists");
        assert!(res.is_err(), "empty room must fail the jump");
    }

    // UDP proxy so a test can point a viewer at a new relay without rebinding
    // the same port.
    async fn udp_proxy(
        backend: SocketAddr,
    ) -> (SocketAddr, tokio::sync::watch::Sender<SocketAddr>) {
        let front = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let front_addr = front.local_addr().unwrap();
        let back = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (tx, rx) = tokio::sync::watch::channel(backend);
        tokio::spawn(async move {
            let mut client: Option<SocketAddr> = None;
            let mut front_buf = vec![0u8; 64 * 1024];
            let mut back_buf = vec![0u8; 64 * 1024];
            loop {
                tokio::select! {
                    r = front.recv_from(&mut front_buf) => {
                        let Ok((n, from)) = r else { continue };
                        client = Some(from);
                        let target = *rx.borrow();
                        let _ = back.send_to(&front_buf[..n], target).await;
                    }
                    r = back.recv_from(&mut back_buf) => {
                        let Ok((n, _)) = r else { continue };
                        if let Some(c) = client {
                            let _ = front.send_to(&back_buf[..n], c).await;
                        }
                    }
                }
            }
        });
        (front_addr, tx)
    }

    // Run a viewer across a relay restart (new server, same cert, fresh room)
    // and return what it wrote to stdout. Publisher 2's stream has a keyframe
    // at TC 200, which the viewer splices after its last played Cluster (TC 100).
    async fn run_relay_restart_case(spool_mb: u64) -> Vec<u8> {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        let control = endpoint.clone();
        let _server1 = tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        let (proxy_addr, proxy_target) = udp_proxy(addr).await;

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move {
                let mut buf = Vec::new();
                let _ = tokio::time::timeout(
                    Duration::from_millis(3000),
                    view_spool(proxy_addr, &cert, "live", "tok", spool_mb, None, &mut buf),
                )
                .await;
                buf
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;

        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Start a new relay, point the proxy at it, then kill the old relay.
        let endpoint2 = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr2 = endpoint2.local_addr().unwrap();
        let _server2 = tokio::spawn(run(
            endpoint2,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        proxy_target.send(addr2).unwrap();
        control.close(0u32.into(), b"restart");

        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, true, b"x"));
        stream2.extend(cluster_at(100, false, b"y"));
        stream2.extend(cluster_at(200, true, b"z"));
        publish(addr2, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        viewer.await.unwrap()
    }

    #[tokio::test]
    async fn viewer_reconnects_direct_pipe() {
        let got = run_relay_restart_case(0).await;
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(got_init, testmkv::init());
        assert_eq!(tcs, vec![0, 100, 200]);
    }

    #[tokio::test]
    async fn viewer_reconnects_with_spool() {
        let got = run_relay_restart_case(1).await;
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(got_init, testmkv::init());
        assert_eq!(tcs, vec![0, 100, 200]);
    }

    // A viewer whose initial join loses the connection (relay restarts before
    // any stream started) must retry instead of exiting.
    #[tokio::test]
    async fn viewer_retries_initial_join_after_relay_restart() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        let control = endpoint.clone();
        let _server1 = tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        let (proxy_addr, proxy_target) = udp_proxy(addr).await;

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move {
                let mut buf = Vec::new();
                let _ = tokio::time::timeout(
                    Duration::from_secs(4),
                    view(proxy_addr, &cert, "live", "tok", &mut buf),
                )
                .await;
                buf
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Restart the relay while the viewer is still waiting for its first stream.
        let endpoint2 = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr2 = endpoint2.local_addr().unwrap();
        let _server2 = tokio::spawn(run(
            endpoint2,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        proxy_target.send(addr2).unwrap();
        control.close(0u32.into(), b"restart");

        let mut stream = testmkv::init();
        stream.extend(cluster_at(0, true, b"a"));
        publish(addr2, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();

        assert_eq!(
            viewer.await.unwrap(),
            stream,
            "viewer must retry its initial join after a relay restart"
        );
    }

    // A reconnected Cluster whose payload does not start with a Timecode cannot
    // be rebased: the relay falls back to a new Matroska segment.
    #[tokio::test]
    async fn reconnect_without_leading_timecode_falls_back() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        let mut stream2 = init.clone();
        stream2.extend(cluster_without_timecode(true, b"b"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();

        let mut want = stream1;
        want.extend(&stream2);
        assert_eq!(
            got, want,
            "unrewritable Cluster must fall back to a new Matroska stream"
        );
    }

    // Cluster with an explicit Timecode (testmkv::cluster hardcodes 0).
    fn cluster_at(tc_ms: u16, keyframe: bool, payload: &[u8]) -> Vec<u8> {
        let mut body = testmkv::el(&[0xE7], &tc_ms.to_be_bytes());
        body.extend(testmkv::simple_block(1, keyframe, payload));
        body.extend(testmkv::simple_block(2, true, b"aud"));
        testmkv::el(&[0x1F, 0x43, 0xB6, 0x75], &body)
    }

    async fn spawn_server(cert_out: &mut Vec<u8>) -> SocketAddr {
        let (cfg, cert) = server_config().unwrap();
        *cert_out = cert;
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        addr
    }

    #[test]
    fn token_match_is_length_independent() {
        assert!(token_matches("secret", "secret"));
        assert!(!token_matches("secret", "secreT"));
        assert!(!token_matches("sec", "secret"));
        assert!(!token_matches("secret", "sec"));
        assert!(!token_matches("", "x"));
        let long = "x".repeat(MAX_HANDSHAKE + 1);
        assert!(!token_matches(&long, &long));
    }

    #[test]
    fn token_validation() {
        assert!(valid_token("secret"));
        assert!(!valid_token(""));
        assert!(!valid_token("with space"));
        assert!(!valid_token("line\nbreak"));
        assert!(valid_token(&"x".repeat(189)));
        assert!(!valid_token(&"x".repeat(190)));
    }

    // A generated cert + PKCS#8 key can be reloaded to rebuild the TLS config.
    #[test]
    fn cert_identity_roundtrips() {
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert = ck.cert.der().to_vec();
        let key = ck.key_pair.serialize_der();
        assert!(build_server_config(&cert, &key).is_ok());
        assert!(build_server_config(&cert, &[0u8; 32]).is_err());
    }

    // Jump-to-live splice: skips snapshot clusters before min_tc and non-keyframe
    // clusters, then returns the next live keyframe Cluster whole.
    #[tokio::test]
    async fn jump_splice_skips_to_next_live_keyframe() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let kf100 = cluster_at(100, true, b"k1");
        let delta200 = cluster_at(200, false, b"d2");
        let kf300 = cluster_at(300, true, b"k3");

        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        send.write_all(&init).await.unwrap();
        send.write_all(&kf100).await.unwrap();
        send.write_all(&delta200).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let late = kf300.clone();
        let publisher = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            send.write_all(&late).await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = send.finish();
        });

        let mut cur_init = init.clone();
        let (_ep, _conn, _uni, kept) = tokio::time::timeout(
            Duration::from_secs(3),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                250,
                false,
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("jump splice timed out")
        .unwrap();
        publisher.await.unwrap();
        assert_eq!(kept, kf300);
        assert_eq!(cur_init, init, "same Tracks must not rewrite init");
    }

    // Jump-to-live across a Tracks change: appends the new init + first Cluster
    // header and updates the tracked current init.
    #[tokio::test]
    async fn jump_tracks_changed_returns_new_init() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init2 = init_with_track(&[1], b"cp1");
        let c = cluster_at(500, true, b"k");

        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        send.write_all(&init2).await.unwrap();
        send.write_all(&c).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut cur_init = init_with_track(&[1], b"cp2");
        let (_ep, _conn, _uni, pending) = tokio::time::timeout(
            Duration::from_secs(3),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                0,
                false,
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("jump timed out")
        .unwrap();
        assert_eq!(cur_init, init2);
        let mut want = init2;
        want.extend_from_slice(&c[..5]); // first Cluster's header only
        assert_eq!(pending, want);
        drop(send);
    }

    // A fresh join whose init differs only in volatile fields (Void padding,
    // DateUTC, TrackUID) still splices under the existing init.
    #[tokio::test]
    async fn jump_volatile_init_difference_splices() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let mut init2 = testmkv::init();
        init2.extend(testmkv::el(&[0xEC], b"x")); // extra Void element only
        let c = cluster_at(500, true, b"k");

        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        send.write_all(&init2).await.unwrap();
        send.write_all(&c).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut cur_init = testmkv::init();
        let (_ep, _conn, _uni, kept) = tokio::time::timeout(
            Duration::from_secs(3),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                0,
                false,
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("jump timed out")
        .unwrap();
        assert_eq!(cur_init, testmkv::init(), "compatible init must not change");
        assert_eq!(kept, c, "splice cluster only, no second init");
        drop(send);
    }
}
