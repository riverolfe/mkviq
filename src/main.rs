mod ebml;
mod relay;
mod spool;
#[cfg(test)]
mod tests;
mod view;
mod web;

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


use relay::*;
use spool::*;
use view::*;
use web::*;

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
