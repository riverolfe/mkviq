//! Browser player bridge: local HTTP player page and raw Matroska stream.

use super::*;

pub(crate) const WEB_VIEW_DEFAULT_PORT: u16 = 8765;
pub(crate) const HTTP_REQUEST_LIMIT: usize = 8192;

pub(crate) fn web_view_secret() -> Result<String> {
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
pub(crate) const WEB_PLAYER_HTML: &str = r##"<!doctype html>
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
pub(crate) const $ = id => document.getElementById(id);
pub(crate) const msg = t => $('msg').textContent = t;
pub(crate) const canvas = $('c');
pub(crate) const ctx = canvas.getContext('2d');
pub(crate) const audioSel = $('audio'), pauseBtn = $('pause'), ctrls = $('ctrls');
pub(crate) const draw = f => ctx.drawImage(f.canvas, 0, 0, canvas.width, canvas.height);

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
pub(crate) const queued = new Set();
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

pub(crate) const fsBtn = $('fs');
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

pub(crate) fn web_cors_headers() -> &'static str {
    "Access-Control-Allow-Origin: *\r\n\
     Cross-Origin-Resource-Policy: cross-origin\r\n\
     Access-Control-Allow-Methods: GET, HEAD, OPTIONS\r\n\
     Access-Control-Allow-Headers: Range, Content-Type\r\n\
     Access-Control-Expose-Headers: Accept-Ranges, Content-Length, Content-Range, Content-Type\r\n\
     Access-Control-Allow-Private-Network: true\r\n"
}

// Returns Some(stream generation) when this request served the media stream,
// so the accept loop can exit once the player's client is gone.
pub(crate) async fn web_view_request(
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
pub(crate) fn local_ip() -> Option<std::net::IpAddr> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    Some(sock.local_addr().ok()?.ip())
}

pub(crate) async fn web_view(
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
