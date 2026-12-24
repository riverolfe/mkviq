// Minimal EBML reader: enough to split a live Matroska byte stream into
// pre-cluster init bytes and sized Clusters, and find the video track.

use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};

// Upper bound for a single buffered element payload (EBML header, pre-cluster
// metadata, Tracks). Clusters are streamed, never buffered whole.
pub const MAX_ELEMENT: u64 = 16 * 1024 * 1024;

pub const ID_EBML: u32 = 0x1A45_DFA3;
pub const ID_SEGMENT: u32 = 0x1853_8067;
pub const ID_TRACKS: u32 = 0x1654_AE6B;
pub const ID_CLUSTER: u32 = 0x1F43_B675;
const ID_TRACK_ENTRY: u32 = 0xAE;
const ID_TRACK_NUMBER: u32 = 0xD7;
const ID_TRACK_TYPE: u32 = 0x83;
const ID_SIMPLEBLOCK: u32 = 0xA3;
const ID_BLOCKGROUP: u32 = 0xA0;
const ID_BLOCK: u32 = 0xA1;
const ID_REFERENCEBLOCK: u32 = 0xFB;
const ID_TIMECODE: u32 = 0xE7;
const ID_CRC32: u32 = 0xBF;
const ID_TRACK_UID: u32 = 0x73C5;
const ID_NAME: u32 = 0x536E;
const ID_INFO: u32 = 0x1549_A966;
const ID_TIMECODE_SCALE: u32 = 0x2AD7_B1;
const DEFAULT_TIMECODE_SCALE: u64 = 1_000_000;

pub(crate) fn vint_len(first: u8) -> io::Result<usize> {
    let n = first.leading_zeros() as usize + 1;
    if n > 8 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad vint"));
    }
    Ok(n)
}

fn vint_len_from_slice(s: &[u8]) -> io::Result<usize> {
    let first = *s.first().ok_or(io::ErrorKind::UnexpectedEof)?;
    let n = vint_len(first)?;
    if s.len() < n {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated vint"));
    }
    Ok(n)
}

// Decode a vint from bytes; returns (value without marker, length). For IDs
// keep the marker bit (EBML IDs are stored as-is).
pub(crate) fn decode_vint(s: &[u8], is_id: bool) -> io::Result<(u64, usize)> {
    let n = vint_len_from_slice(s)?;
    if is_id && n > 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "id too long"));
    }
    let mut v = s[0] as u64;
    if !is_id {
        v &= if n > 1 { (1u64 << (8 - n)) - 1 } else { 0x7F };
    }
    for &b in &s[1..n] {
        v = (v << 8) | b as u64;
    }
    Ok((v, n))
}

pub struct Element {
    pub id: u32,
    pub header: Vec<u8>,
    pub data: Vec<u8>,
}

pub async fn read_bytes<R: AsyncRead + Unpin>(r: &mut R, n: usize) -> io::Result<Vec<u8>> {
    let mut buf = vec![0u8; n];
    match r.read_exact(&mut buf).await {
        Ok(_) => Ok(buf),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(e),
        Err(e) => Err(e),
    }
}

// Read an element ID (1-4 bytes) and size (vint), returning (id, raw header
// bytes, payload size). Returns None on clean EOF. Rejects unknown sizes.
pub async fn read_header<R: AsyncRead + Unpin>(
    r: &mut R,
) -> io::Result<Option<(u32, Vec<u8>, u64)>> {
    let mut first = [0u8; 1];
    if r.read(&mut first).await? == 0 {
        return Ok(None);
    }
    let id_len = vint_len(first[0])?;
    if id_len > 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "id too long"));
    }
    let mut header = vec![first[0]];
    if id_len > 1 {
        header.extend(read_bytes(r, id_len - 1).await?);
    }
    let (id, _) = decode_vint(&header, true)?;
    let id = id as u32;

    let mut sz_first = [0u8; 1];
    r.read_exact(&mut sz_first).await?;
    let sz_len = vint_len(sz_first[0])?;
    let mut sz_bytes = vec![sz_first[0]];
    if sz_len > 1 {
        sz_bytes.extend(read_bytes(r, sz_len - 1).await?);
    }
    header.extend(&sz_bytes);
    let (size, _) = decode_vint(&sz_bytes, false)?;
    let unknown = size == (1u64 << (7 * sz_len)) - 1;
    if unknown {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown-size element {id:#x} unsupported"),
        ));
    }
    Ok(Some((id, header, size)))
}

pub async fn read_element<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Option<Element>> {
    let Some((id, header, size)) = read_header(r).await? else {
        return Ok(None);
    };
    if size > MAX_ELEMENT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("element {id:#x} too large ({size} bytes)"),
        ));
    }
    let data = read_bytes(r, size as usize).await?;
    Ok(Some(Element { id, header, data }))
}

// Read the Segment header alone (unknown size is normal for live streams).
pub async fn read_segment_header<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Vec<u8>> {
    let mut first = [0u8; 1];
    r.read_exact(&mut first).await?;
    let id_len = vint_len(first[0])?;
    let mut header = vec![first[0]];
    if id_len > 1 {
        header.extend(read_bytes(r, id_len - 1).await?);
    }
    let (id, _) = decode_vint(&header, true)?;
    if id as u32 != ID_SEGMENT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected Segment",
        ));
    }
    let mut sz_first = [0u8; 1];
    r.read_exact(&mut sz_first).await?;
    let sz_len = vint_len(sz_first[0])?;
    header.push(sz_first[0]);
    if sz_len > 1 {
        header.extend(read_bytes(r, sz_len - 1).await?);
    }
    Ok(header)
}

// Sync child iteration over a fully-buffered master element payload.
fn children(mut d: &[u8]) -> Vec<(u32, &[u8])> {
    let mut out = Vec::new();
    while !d.is_empty() {
        let Ok((id, id_len)) = decode_vint(d, true) else {
            break;
        };
        let rest = &d[id_len..];
        let Ok((size, sz_len)) = decode_vint(rest, false) else {
            break;
        };
        let body = &rest[sz_len..];
        let Ok(size) = usize::try_from(size) else {
            break;
        };
        if body.len() < size {
            break;
        }
        out.push((id as u32, &body[..size]));
        d = &body[size..];
    }
    out
}

fn uint(d: &[u8]) -> u64 {
    d.iter().fold(0u64, |a, &b| (a << 8) | b as u64)
}

// TrackNumber of the video track (TrackType 1), if any.
pub fn video_track(tracks_data: &[u8]) -> Option<u64> {
    for (id, entry) in children(tracks_data) {
        if id != ID_TRACK_ENTRY {
            continue;
        }
        let (mut num, mut typ) = (None, None);
        for (cid, body) in children(entry) {
            match cid {
                ID_TRACK_NUMBER => num = Some(uint(body)),
                ID_TRACK_TYPE => typ = Some(uint(body)),
                _ => {}
            }
        }
        if typ == Some(1) {
            return num;
        }
    }
    None
}

// Keyframe status from a Cluster payload that may be partial (still
// streaming): Some(true/false) once decidable, None if more bytes are needed.
// A SimpleBlock only needs its first 4-12 bytes (track vint + 2-byte timecode +
// flags) — large 1080p keyframe payloads (100s of KB) must not delay the
// decision. BlockGroup needs the whole child. Treated as false if the cluster
// ends without a video block (caller handles that).
pub fn keyframe_status(mut d: &[u8], video_track: Option<u64>) -> Option<bool> {
    let vt = video_track?; // audio-only: handled as always-keyframe by caller
    while !d.is_empty() {
        let (id, id_len) = decode_vint(d, true).ok()?;
        let rest = &d[id_len..];
        let (size, sz_len) = decode_vint(rest, false).ok()?;
        let payload = &rest[sz_len..];
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        match id as u32 {
            ID_SIMPLEBLOCK => {
                if payload.is_empty() {
                    if size > 0 {
                        return None;
                    }
                } else if let Ok(n) = vint_len(payload[0]) {
                    if payload.len() >= n + 3 {
                        if let Ok((track, _)) = decode_vint(payload, false) {
                            if track == vt {
                                return Some(payload[n + 2] & 0x80 != 0);
                            }
                        }
                    } else if payload.len() < size {
                        return None; // block head still arriving
                    }
                } else if payload.len() < size {
                    return None;
                }
                if payload.len() < size {
                    return None; // non-video block not fully here yet
                }
            }
            ID_BLOCKGROUP => {
                if payload.len() < size {
                    return None;
                }
                let body = &payload[..size];
                let kids = children(body);
                if let Some((_, block)) = kids.iter().find(|(cid, _)| *cid == ID_BLOCK) {
                    if let Some((track, _)) = block_head(block) {
                        if track == vt {
                            return Some(!kids.iter().any(|(cid, _)| *cid == ID_REFERENCEBLOCK));
                        }
                    }
                }
            }
            _ => {
                if payload.len() < size {
                    return None; // e.g. CRC/Void/Timecode not fully here yet
                }
            }
        }
        d = &payload[size..];
    }
    None
}

// Timecode (0xE7) child of a Cluster payload, in ms.
pub fn cluster_timecode(cluster_data: &[u8]) -> Option<u64> {
    children(cluster_data)
        .into_iter()
        .find(|(id, _)| *id == 0xe7)
        .map(|(_, b)| uint(b))
}

// Video TrackNumber from a raw init blob (EBML header + Segment header +
// pre-Cluster elements, as cached/broadcast by the relay).
pub fn video_track_in_init(mut d: &[u8]) -> Option<u64> {
    loop {
        if d.is_empty() {
            return None;
        }
        let (id, id_len) = decode_vint(d, true).ok()?;
        let rest = &d[id_len..];
        let (size, sz_len) = decode_vint(rest, false).ok()?;
        let payload = &rest[sz_len..];
        let unknown = size == (1u64 << (7 * sz_len)) - 1;
        if id as u32 == ID_SEGMENT || unknown {
            d = payload; // descend into container children
            continue;
        }
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        if payload.len() < size {
            return None;
        }
        if id as u32 == ID_TRACKS {
            return video_track(&payload[..size]);
        }
        d = &payload[size..];
    }
}

// (track number, flags) from a SimpleBlock/Block body.
fn block_head(body: &[u8]) -> Option<(u64, u8)> {
    let (track, n) = decode_vint(body, false).ok()?;
    let flags = *body.get(n + 2)?;
    Some((track, flags))
}

// Canonical signature of a stream's decoder-compatible setup: each Tracks
// TrackEntry's children (minus volatile TrackUID/Name) plus Info's
// TimecodeScale. Two inits with equal signatures from the same publisher
// command can share one Matroska Segment; None if either part is unparseable.
pub fn stream_signature(mut d: &[u8]) -> Option<Vec<u8>> {
    let mut tracks_sig: Option<Vec<u8>> = None;
    let mut scale: Option<u64> = None;
    loop {
        if d.is_empty() {
            break;
        }
        let (id, id_len) = decode_vint(d, true).ok()?;
        let rest = &d[id_len..];
        let (size, sz_len) = decode_vint(rest, false).ok()?;
        let payload = &rest[sz_len..];
        let unknown = size == (1u64 << (7 * sz_len)) - 1;
        if id as u32 == ID_SEGMENT || unknown {
            d = payload; // descend into container children
            continue;
        }
        let size = usize::try_from(size).ok()?;
        if payload.len() < size {
            return None;
        }
        let body = &payload[..size];
        match id as u32 {
            ID_TRACKS if tracks_sig.is_none() => tracks_sig = Some(tracks_signature(body)?),
            ID_INFO if scale.is_none() => {
                let mut s = DEFAULT_TIMECODE_SCALE;
                for (cid, cbody) in children(body) {
                    if cid == ID_TIMECODE_SCALE {
                        s = uint(cbody);
                    }
                }
                scale = Some(s);
            }
            _ => {}
        }
        d = &payload[size..];
    }
    let mut out = tracks_sig?;
    out.extend_from_slice(&scale.unwrap_or(DEFAULT_TIMECODE_SCALE).to_be_bytes());
    Some(out)
}

fn tracks_signature(tracks: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut count = 0u32;
    for (id, entry) in children(tracks) {
        if id != ID_TRACK_ENTRY {
            continue;
        }
        count += 1;
        for (cid, body) in children(entry) {
            if cid == ID_TRACK_UID || cid == ID_NAME {
                continue;
            }
            out.extend_from_slice(&cid.to_be_bytes());
            out.extend_from_slice(&(body.len() as u32).to_be_bytes());
            out.extend_from_slice(body);
        }
    }
    (count > 0).then_some(out)
}

#[derive(Debug, PartialEq)]
pub enum TimecodeParse {
    NeedMore,
    NotTimecode,
    // `head_len` covers any leading CRC-32 element(s) plus the Timecode element.
    Found { head_len: usize, value: u64 },
}

// Parse a Cluster payload's leading children up to and including its Timecode
// (0xE7). ffmpeg emits an optional CRC-32 (0xBF) child before the Timecode.
pub fn parse_cluster_timecode(prefix: &[u8]) -> TimecodeParse {
    let mut off = 0usize;
    loop {
        if off >= prefix.len() {
            return TimecodeParse::NeedMore;
        }
        let id_len = match vint_len(prefix[off]) {
            Ok(n) if n <= 4 => n,
            _ => return TimecodeParse::NotTimecode,
        };
        if prefix.len() < off + id_len {
            return TimecodeParse::NeedMore;
        }
        let (id, _) = match decode_vint(&prefix[off..off + id_len], true) {
            Ok(v) => v,
            Err(_) => return TimecodeParse::NotTimecode,
        };
        let sz_off = off + id_len;
        if sz_off >= prefix.len() {
            return TimecodeParse::NeedMore;
        }
        let sz_len = match vint_len(prefix[sz_off]) {
            Ok(n) => n,
            Err(_) => return TimecodeParse::NotTimecode,
        };
        if prefix.len() < sz_off + sz_len {
            return TimecodeParse::NeedMore;
        }
        let (size, _) = match decode_vint(&prefix[sz_off..sz_off + sz_len], false) {
            Ok(v) => v,
            Err(_) => return TimecodeParse::NotTimecode,
        };
        if size == (1u64 << (7 * sz_len)) - 1 {
            return TimecodeParse::NotTimecode;
        }
        let body_off = sz_off + sz_len;
        if id as u32 == ID_TIMECODE {
            if size > 8 {
                return TimecodeParse::NotTimecode;
            }
            let head_len = (body_off - off) + size as usize;
            if prefix.len() < off + head_len {
                return TimecodeParse::NeedMore;
            }
            let value = uint(&prefix[body_off..body_off + size as usize]);
            return TimecodeParse::Found {
                head_len: off + head_len,
                value,
            };
        }
        if id as u32 == ID_CRC32 && size <= 64 {
            let elem_len = (body_off - off) + size as usize;
            if prefix.len() < off + elem_len {
                return TimecodeParse::NeedMore;
            }
            off += elem_len;
            continue;
        }
        return TimecodeParse::NotTimecode;
    }
}

fn encode_size_vint_with(v: u64, width: usize) -> Option<Vec<u8>> {
    if !(1..=8).contains(&width) {
        return None;
    }
    let max = if width == 8 {
        u64::MAX >> 8
    } else {
        (1u64 << (7 * width)) - 1
    };
    if v >= max {
        return None; // all-ones is reserved for unknown size
    }
    let bytes = (v | (1u64 << (7 * width))).to_be_bytes();
    Some(bytes[8 - width..].to_vec())
}

fn encode_size_vint(v: u64) -> Option<Vec<u8>> {
    (1..=8).find_map(|w| encode_size_vint_with(v, w))
}

fn encode_uint_minimal(v: u64) -> Vec<u8> {
    if v == 0 {
        return vec![0];
    }
    let n = (64 - v.leading_zeros()).div_ceil(8) as usize;
    v.to_be_bytes()[8 - n..].to_vec()
}

// Rewrite a Cluster's leading Timecode element to `new_tc` (possibly wider),
// adjusting the Cluster header's size vint. Any leading CRC-32 child is
// dropped (the rewritten payload no longer matches it). Returns (new Cluster
// header, new Timecode element, old leading payload bytes consumed).
pub fn rewrite_cluster_timecode(
    header: &[u8],
    payload_prefix: &[u8],
    new_tc: u64,
) -> Option<(Vec<u8>, Vec<u8>, usize)> {
    let TimecodeParse::Found { head_len, .. } = parse_cluster_timecode(payload_prefix) else {
        return None;
    };
    let id_len = vint_len(*header.first()?).ok()?;
    if id_len > 4 || header.len() <= id_len {
        return None;
    }
    let (id, _) = decode_vint(&header[..id_len], true).ok()?;
    if id as u32 != ID_CLUSTER {
        return None;
    }
    let sz_first = *header.get(id_len)?;
    let orig_sz_len = vint_len(sz_first).ok()?;
    if header.len() < id_len + orig_sz_len {
        return None;
    }
    let (orig_size, _) = decode_vint(&header[id_len..], false).ok()?;
    if orig_size == (1u64 << (7 * orig_sz_len)) - 1 {
        return None; // unknown-size Cluster
    }
    if head_len as u64 > orig_size {
        return None;
    }
    let value = encode_uint_minimal(new_tc);
    let mut new_elem = vec![0xE7, 0x80 | value.len() as u8];
    new_elem.extend_from_slice(&value);
    let new_size = orig_size - head_len as u64 + new_elem.len() as u64;
    let new_sz =
        encode_size_vint_with(new_size, orig_sz_len).or_else(|| encode_size_vint(new_size))?;
    let mut new_header = header[..id_len].to_vec();
    new_header.extend_from_slice(&new_sz);
    Some((new_header, new_elem, head_len))
}

#[cfg(test)]
pub mod testmkv {
    // Build minimal live Matroska: EBML header, unknown-size Segment, Info,
    // Tracks (video track 1, audio track 2), then clusters.
    pub fn el(id: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut out = id.to_vec();
        assert!(payload.len() < 127);
        out.push(0x80 | payload.len() as u8);
        out.extend_from_slice(payload);
        out
    }

    pub fn simple_block(track: u8, keyframe: bool, payload: &[u8]) -> Vec<u8> {
        let mut body = vec![0x80 | track, 0, 0, if keyframe { 0x80 } else { 0 }];
        body.extend_from_slice(payload);
        el(&[0xA3], &body)
    }

    pub fn cluster(keyframe: bool, payload: &[u8]) -> Vec<u8> {
        let mut body = el(&[0xE7], &[0, 0]); // Timecode
        body.extend(simple_block(1, keyframe, payload));
        body.extend(simple_block(2, true, b"aud"));
        el(&[0x1F, 0x43, 0xB6, 0x75], &body)
    }

    pub fn init() -> Vec<u8> {
        let mut out = el(&[0x1A, 0x45, 0xDF, 0xA3], &el(&[0x42, 0x82], b"matroska"));
        // Segment, unknown size (8-byte vint all ones)
        out.extend_from_slice(&[
            0x18, 0x53, 0x80, 0x67, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ]);
        out.extend(el(
            &[0x15, 0x49, 0xA9, 0x66],
            &el(&[0x2A, 0xD7, 0xB1], &[0x0F, 0x42, 0x40]),
        ));
        let mut video = Vec::new();
        video.extend(el(&[0xD7], &[1])); // TrackNumber 1
        video.extend(el(&[0x83], &[1])); // TrackType video
        let mut audio = Vec::new();
        audio.extend(el(&[0xD7], &[2]));
        audio.extend(el(&[0x83], &[2])); // TrackType audio
        let mut tracks = el(&[0xAE], &video);
        tracks.extend(el(&[0xAE], &audio));
        out.extend(el(&[0x16, 0x54, 0xAE, 0x6B], &tracks));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ebml::testmkv::*;

    // 5+ byte IDs are invalid in EBML; rejecting them prevents a crafted ID
    // from truncating (aliasing) onto a known 4-byte element ID.
    #[test]
    fn rejects_overlong_element_ids() {
        let alias = [0x08, 0x16, 0x54, 0xAE, 0x6B]; // would alias ID_TRACKS
        assert!(decode_vint(&alias, true).is_err());
        let alias_sb = [0x08, 0x00, 0x00, 0x00, 0xA3]; // would alias ID_SIMPLEBLOCK
        assert!(decode_vint(&alias_sb, true).is_err());
        assert!(decode_vint(&[0x1A, 0x45, 0xDF, 0xA3], true).is_ok());
        // size vints are still allowed up to 8 bytes
        assert!(decode_vint(&[0x01, 0, 0, 0, 0, 0, 1, 0], false).is_ok());
    }

    #[test]
    fn parses_tracks_and_keyframes() {
        let init = init();
        // init = EBML header + Segment header + Info + Tracks; slice out Tracks via children of init? just check directly built tracks
        assert!(init.len() > 20);
        let tracks = el(&[0x16, 0x54, 0xAE, 0x6B], &{
            let mut video = el(&[0xD7], &[1]);
            video.extend(el(&[0x83], &[1]));
            let mut audio = el(&[0xD7], &[2]);
            audio.extend(el(&[0x83], &[2]));
            let mut t = el(&[0xAE], &video);
            t.extend(el(&[0xAE], &audio));
            t
        });
        // strip element header
        let (_, n) = decode_vint(&tracks[4..], false).unwrap();
        let tdata = &tracks[4 + n..];
        let vt = video_track(tdata);
        assert_eq!(vt, Some(1));

        let kf = cluster(true, b"frame");
        let delta = cluster(false, b"frame");
        let strip = |c: &[u8]| {
            let (_, n) = decode_vint(&c[4..], false).unwrap();
            c[4 + n..].to_vec()
        };
        assert_eq!(keyframe_status(&strip(&kf), vt), Some(true));
        assert_eq!(keyframe_status(&strip(&delta), vt), Some(false));
        assert_eq!(
            keyframe_status(&strip(&kf)[..2], vt),
            None,
            "partial cluster undecided"
        );
        assert_eq!(keyframe_status(&strip(&kf), None), None);

        // A 100 KB keyframe SimpleBlock must be decidable from its head alone
        // (large 1080p IDR frames would otherwise blow any prefix cap).
        let mut body = el(&[0xE7], &[0, 0]);
        let len = 100_000usize;
        let mut payload = vec![0x81u8, 0, 0, 0x80];
        payload.resize(len, 0);
        let mut sb = vec![
            0xA3,
            0x20 | (len >> 16) as u8,
            (len >> 8) as u8,
            (len & 0xFF) as u8,
        ];
        sb.extend(payload);
        body.extend(sb);
        assert_eq!(keyframe_status(&body[..32], Some(1)), Some(true));
        // audio block big + incomplete -> undecided, not a wrong Some
        let mut body = el(&[0xE7], &[0, 0]);
        let mut apayload = vec![0x82u8, 0, 0, 0x80];
        apayload.resize(200, 0);
        let mut ab = vec![
            0xA3,
            0x40 | (apayload.len() >> 8) as u8,
            (apayload.len() & 0xFF) as u8,
        ];
        ab.extend(apayload);
        body.extend(ab);
        body.extend(el(&[0xA3], &[0x81, 0, 0, 0x80, 1, 2, 3]));
        assert_eq!(keyframe_status(&body[..60], Some(1)), None); // audio block still incomplete
        assert_eq!(keyframe_status(&body, Some(1)), Some(true));
    }

    // Minimal init whose Tracks/Info fields can be varied per case.
    fn sig_init(date: &[u8], uid: &[u8], codec_private: &[u8], scale: &[u8]) -> Vec<u8> {
        let mut out = el(&[0x1A, 0x45, 0xDF, 0xA3], &el(&[0x42, 0x82], b"matroska"));
        out.extend_from_slice(&[
            0x18, 0x53, 0x80, 0x67, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ]);
        let mut info = el(&[0x2A, 0xD7, 0xB1], scale);
        if !date.is_empty() {
            info.extend(el(&[0x44, 0x61], date)); // DateUTC
        }
        out.extend(el(&[0x15, 0x49, 0xA9, 0x66], &info));
        let mut v = el(&[0xD7], &[1]);
        v.extend(el(&[0x83], &[1]));
        if !uid.is_empty() {
            v.extend(el(&[0x73, 0xC5], uid)); // TrackUID
        }
        v.extend(el(&[0x86], b"V_MPEG4/ISO/AVC"));
        v.extend(el(&[0x63, 0xA2], codec_private)); // CodecPrivate
        out.extend(el(&[0x16, 0x54, 0xAE, 0x6B], &el(&[0xAE], &v)));
        out
    }

    #[test]
    fn stream_signature_ignores_volatile_fields() {
        let a = sig_init(b"2020-01-01", b"uid-1", b"cp", &[0x0F, 0x42, 0x40]);
        let b = sig_init(b"2026-12-21", b"uid-2", b"cp", &[0x0F, 0x42, 0x40]);
        assert!(stream_signature(&a).is_some());
        assert_eq!(stream_signature(&a), stream_signature(&b));
        let c = sig_init(b"2020-01-01", b"uid-1", b"cpx", &[0x0F, 0x42, 0x40]);
        assert_ne!(stream_signature(&a), stream_signature(&c));
        let d = sig_init(b"2020-01-01", b"uid-1", b"cp", &[0x0F, 0x42, 0x41]);
        assert_ne!(stream_signature(&a), stream_signature(&d));
        assert!(stream_signature(b"garbage").is_none());
    }

    #[test]
    fn parses_and_rewrites_cluster_timecode() {
        // Cluster payload whose Timecode is 1 byte (value 0), followed by a keyframe.
        let mut body = el(&[0xE7], &[0]);
        body.extend(simple_block(1, true, b"frame"));
        let cluster = el(&[0x1F, 0x43, 0xB6, 0x75], &body);
        let sz_len = decode_vint(&cluster[4..], false).unwrap().1;
        let (header, payload) = cluster.split_at(4 + sz_len);

        assert_eq!(parse_cluster_timecode(&[]), TimecodeParse::NeedMore);
        assert_eq!(
            parse_cluster_timecode(&payload[..1]),
            TimecodeParse::NeedMore
        );
        assert_eq!(
            parse_cluster_timecode(&payload[..2]),
            TimecodeParse::NeedMore
        );
        assert_eq!(
            parse_cluster_timecode(payload),
            TimecodeParse::Found {
                head_len: 3,
                value: 0
            }
        );

        let mut noisy = simple_block(1, true, b"frame");
        noisy.extend_from_slice(payload);
        assert_eq!(parse_cluster_timecode(&noisy), TimecodeParse::NotTimecode);

        let (new_header, new_elem, old_len) =
            rewrite_cluster_timecode(header, payload, 2050).unwrap();
        assert_eq!(old_len, 3);
        assert_eq!(new_elem, vec![0xE7, 0x82, 0x08, 0x02]);
        let mut new_payload = new_elem.clone();
        new_payload.extend_from_slice(&payload[old_len..]);
        let (new_size, _) = decode_vint(&new_header[4..], false).unwrap();
        assert_eq!(new_size as usize, new_payload.len());
        assert_eq!(
            parse_cluster_timecode(&new_payload),
            TimecodeParse::Found {
                head_len: 4,
                value: 2050
            }
        );
        assert_eq!(keyframe_status(&new_payload, Some(1)), Some(true));

        // ffmpeg puts a CRC-32 (0xBF) child before the Timecode: parse skips
        // it and the rewrite drops it (its checksum is now stale).
        let mut body = el(&[0xBF], &[1, 2, 3, 4]); // CRC-32
        body.extend(el(&[0xE7], &[0, 5]));
        body.extend(simple_block(1, true, b"frame"));
        let cluster = el(&[0x1F, 0x43, 0xB6, 0x75], &body);
        let sz_len = decode_vint(&cluster[4..], false).unwrap().1;
        let (header, payload) = cluster.split_at(4 + sz_len);
        assert_eq!(
            parse_cluster_timecode(&payload[..8]),
            TimecodeParse::NeedMore
        );
        assert_eq!(
            parse_cluster_timecode(payload),
            TimecodeParse::Found {
                head_len: 10,
                value: 5
            }
        );
        let (new_header, new_elem, old_len) =
            rewrite_cluster_timecode(header, payload, 2050).unwrap();
        assert_eq!(old_len, 10);
        assert_eq!(new_elem, vec![0xE7, 0x82, 0x08, 0x02]);
        let mut new_payload = new_elem.clone();
        new_payload.extend_from_slice(&payload[old_len..]);
        assert_eq!(
            decode_vint(&new_header[4..], false).unwrap().0 as usize,
            new_payload.len()
        );
        assert_eq!(
            parse_cluster_timecode(&new_payload),
            TimecodeParse::Found {
                head_len: 4,
                value: 2050
            }
        );
        assert_eq!(keyframe_status(&new_payload, Some(1)), Some(true));

        assert!(rewrite_cluster_timecode(&el(&[0xEC], b""), payload, 1).is_none());
    }
}
