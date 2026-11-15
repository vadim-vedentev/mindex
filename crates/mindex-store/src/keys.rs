use crate::error::StoreError;
use mindex_core::{EdgeKind, MemoryId, MemoryKind, Namespace, RefTarget};
use xxhash_rust::xxh3::xxh3_64;

pub const PREFIX_MEM: u8 = 0x01;
pub const PREFIX_EDGE: u8 = 0x02;
pub const PREFIX_EDGE_OUT: u8 = 0x03;
pub const PREFIX_EDGE_IN: u8 = 0x04;
pub const PREFIX_REF: u8 = 0x05;
pub const PREFIX_NS: u8 = 0x06;
pub const PREFIX_DATE: u8 = 0x07;
pub const PREFIX_TAG: u8 = 0x08;
pub const PREFIX_DEDUP: u8 = 0x09;
pub const PREFIX_META: u8 = 0x0A;
pub const PREFIX_FTS_PENDING: u8 = 0x0C;

pub const META_TANTIVY_WATERMARK: &[u8] = b"\x0Atantivy_watermark";
pub const META_SCHEMA_VERSION: &[u8] = b"\x0Aschema_version";
pub const SCHEMA_VERSION_V2: &[u8] = b"2";

#[must_use]
pub fn mem_key(id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(17);
    buf.push(PREFIX_MEM);
    buf.extend_from_slice(&id.to_bytes());
    buf
}

pub fn decode_ulid_suffix(
    key: &[u8],
    expected_min_len: usize,
    label: &'static str,
) -> Result<MemoryId, StoreError> {
    if key.len() < expected_min_len {
        return Err(StoreError::CorruptKey(label));
    }
    let slice = &key[key.len() - 16..];
    let bytes: [u8; 16] = slice
        .try_into()
        .map_err(|_| StoreError::CorruptKey(label))?;
    Ok(MemoryId::from_bytes(bytes))
}

#[must_use]
pub fn edge_key(edge_id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(17);
    buf.push(PREFIX_EDGE);
    buf.extend_from_slice(&edge_id.to_bytes());
    buf
}

#[must_use]
pub fn edge_out_key(from: MemoryId, kind: EdgeKind, edge_id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(34);
    buf.push(PREFIX_EDGE_OUT);
    buf.extend_from_slice(&from.to_bytes());
    buf.push(kind.to_byte());
    buf.extend_from_slice(&edge_id.to_bytes());
    buf
}

#[must_use]
pub fn edge_in_key(to: MemoryId, kind: EdgeKind, edge_id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(34);
    buf.push(PREFIX_EDGE_IN);
    buf.extend_from_slice(&to.to_bytes());
    buf.push(kind.to_byte());
    buf.extend_from_slice(&edge_id.to_bytes());
    buf
}

#[must_use]
pub fn ref_key(target: &RefTarget, mem_id: MemoryId) -> Vec<u8> {
    let (kind, canon) = target.canonical_index_key();
    let mut buf = Vec::with_capacity(2 + canon.len() + 1 + 16);
    buf.push(PREFIX_REF);
    buf.push(kind);
    buf.extend_from_slice(canon.as_bytes());
    buf.push(0x00);
    buf.extend_from_slice(&mem_id.to_bytes());
    buf
}

#[must_use]
pub fn ref_prefix(kind: Option<u8>, value_prefix: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(2 + value_prefix.len());
    buf.push(PREFIX_REF);
    if let Some(k) = kind {
        buf.push(k);
        buf.extend_from_slice(value_prefix.as_bytes());
    }
    buf
}

#[must_use]
pub fn ns_key(ns: &Namespace, ts_ms: u64, mem_id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + ns.as_str().len() + 1 + 8 + 16);
    buf.push(PREFIX_NS);
    buf.extend_from_slice(ns.as_str().as_bytes());
    buf.push(0x00);
    buf.extend_from_slice(&ts_ms.to_be_bytes());
    buf.extend_from_slice(&mem_id.to_bytes());
    buf
}

#[must_use]
pub fn ns_exact_prefix(ns: &Namespace) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + ns.as_str().len() + 1);
    buf.push(PREFIX_NS);
    buf.extend_from_slice(ns.as_str().as_bytes());
    buf.push(0x00);
    buf
}

#[must_use]
pub fn ns_children_prefix(ns: &Namespace) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + ns.as_str().len() + 1);
    buf.push(PREFIX_NS);
    buf.extend_from_slice(ns.as_str().as_bytes());
    buf.push(b'/');
    buf
}

#[must_use]
pub fn ns_date_bounds(
    ns: &Namespace,
    date_from: Option<u64>,
    date_to: Option<u64>,
) -> (Vec<u8>, Vec<u8>) {
    let exact = ns_exact_prefix(ns);
    let mut start = Vec::with_capacity(exact.len() + 8);
    start.extend_from_slice(&exact);
    if let Some(ts) = date_from {
        start.extend_from_slice(&ts.to_be_bytes());
    }
    let end = match date_to {
        Some(ts) => {
            let mut b = Vec::with_capacity(exact.len() + 24);
            b.extend_from_slice(&exact);
            b.extend_from_slice(&ts.to_be_bytes());
            b.extend_from_slice(&[0xFF; 16]);
            prefix_upper_bound(&b).unwrap_or_else(|| {
                prefix_upper_bound(&exact).unwrap_or_else(|| vec![PREFIX_NS + 1])
            })
        }
        None => prefix_upper_bound(&exact).unwrap_or_else(|| vec![PREFIX_NS + 1]),
    };
    (start, end)
}

#[must_use]
pub fn fts_pending_key(mem_id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(17);
    buf.push(PREFIX_FTS_PENDING);
    buf.extend_from_slice(&mem_id.to_bytes());
    buf
}

#[must_use]
pub fn date_key(ts_ms: u64, mem_id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(25);
    buf.push(PREFIX_DATE);
    buf.extend_from_slice(&ts_ms.to_be_bytes());
    buf.extend_from_slice(&mem_id.to_bytes());
    buf
}

#[must_use]
pub fn date_bounds(date_from: Option<u64>, date_to: Option<u64>) -> (Vec<u8>, Vec<u8>) {
    let start = match date_from {
        Some(ts) => {
            let mut b = Vec::with_capacity(9);
            b.push(PREFIX_DATE);
            b.extend_from_slice(&ts.to_be_bytes());
            b
        }
        None => vec![PREFIX_DATE],
    };
    let end = match date_to {
        Some(ts) => {
            let mut b = Vec::with_capacity(25);
            b.push(PREFIX_DATE);
            b.extend_from_slice(&ts.to_be_bytes());
            b.extend_from_slice(&[0xFF; 16]);
            // Make exclusive upper bound after ts..=ts max ULID
            prefix_upper_bound(&b).unwrap_or_else(|| vec![PREFIX_DATE + 1])
        }
        None => vec![PREFIX_DATE + 1],
    };
    (start, end)
}

#[must_use]
pub fn tag_key(tag: &str, mem_id: MemoryId) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + tag.len() + 1 + 16);
    buf.push(PREFIX_TAG);
    buf.extend_from_slice(tag.as_bytes());
    buf.push(0x00);
    buf.extend_from_slice(&mem_id.to_bytes());
    buf
}

#[must_use]
pub fn tag_prefix(tag: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + tag.len() + 1);
    buf.push(PREFIX_TAG);
    buf.extend_from_slice(tag.as_bytes());
    buf.push(0x00);
    buf
}

#[must_use]
pub fn dedup_key(ns: &Namespace, content_hash: u64, mem_id: MemoryId) -> Vec<u8> {
    let ns_hash = xxh3_64(ns.as_str().as_bytes());
    let mut buf = Vec::with_capacity(1 + 8 + 8 + 16);
    buf.push(PREFIX_DEDUP);
    buf.extend_from_slice(&ns_hash.to_be_bytes());
    buf.extend_from_slice(&content_hash.to_be_bytes());
    buf.extend_from_slice(&mem_id.to_bytes());
    buf
}

#[must_use]
pub fn date_value(ns: &Namespace, kind: MemoryKind) -> [u8; 9] {
    let ns_hash = xxh3_64(ns.as_str().as_bytes()).to_be_bytes();
    let mut out = [0_u8; 9];
    out[..8].copy_from_slice(&ns_hash);
    out[8] = kind.to_byte();
    out
}

/// Computes the exclusive lexicographical upper bound for a byte prefix scan.
#[must_use]
pub fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    for idx in (0..prefix.len()).rev() {
        if prefix[idx] < 0xFF {
            let mut end = prefix[..=idx].to_vec();
            end[idx] += 1;
            return Some(end);
        }
    }
    None
}
