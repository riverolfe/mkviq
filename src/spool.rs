//! View-side disk spool (time-shift buffer).

use super::*;

// --- view-side disk spool (time-shift buffer) ------------------------------

pub(crate) struct SpoolState {
    // absolute stream positions (monotonic counters; wrap via % size)
    pub(crate) w: u64,
    pub(crate) r: u64,
    pub(crate) closed: bool,
}

// Fixed-size disk-backed ring. Producer (QUIC reader) blocks when full;
// consumer (stdout writer) blocks when empty, so a paused player only delays
// the consumer while the producer keeps draining the live stream to disk.
pub(crate) struct Spool {
    pub(crate) file: std::fs::File,
    pub(crate) size: u64,
    pub(crate) st: Mutex<SpoolState>,
    pub(crate) readable: Notify,
    pub(crate) writable: Notify,
}

// Distinct spool files for concurrent Spools in one process (tests, embedding).
pub(crate) static SPOOL_ID: AtomicU64 = AtomicU64::new(0);

impl Spool {
    pub(crate) fn new(size: u64) -> Result<Self> {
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
    pub(crate) fn try_push(&self, data: &[u8]) -> Result<usize> {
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

    pub(crate) async fn wait_writable(&self) {
        self.writable.notified().await;
    }

    #[allow(dead_code)] // used by tests; the producer pushes via try_push
    pub(crate) async fn push(&self, mut data: &[u8]) -> Result<()> {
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

    pub(crate) async fn pop(&self) -> Result<Option<Vec<u8>>> {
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

    pub(crate) fn close(&self) {
        let mut st = self.st.lock().unwrap();
        st.closed = true;
        self.readable.notify_one();
    }

    // Consumer position in absolute stream bytes.
    pub(crate) fn r(&self) -> u64 {
        self.st.lock().unwrap().r
    }

    // Drop everything queued past `b` (jump-to-live); fails if the consumer
    // already passed that point.
    pub(crate) fn truncate_to(&self, b: u64) -> bool {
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
