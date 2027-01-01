// SPDX-License-Identifier: Apache-2.0
//! Shared diagnostic metadata codec and helpers for `up-transport-iceoryx2-diag-shm-smoke`.
//!
//! Lives strictly inside the unpublished `verification/diagnostics/shm-smoke/` lane so
//! `safety-bindings/crates/up-transport-iceoryx2` stays wire-agnostic with zero wire crates.

#![deny(unsafe_code)]

use up_core::{
    AuthorityName, EncodingId, EntityId, TopicAddress, UAttributes, UAttributesRef, UMessageType,
    UStatusCode, UUID, UUri, WireCodec, WireFormatId,
};

/// Minimum encoded byte size of a publish [`UAttributes`] with UUIDv7, local topic `UUri`, and
/// `EncodingId` (without optional opaque wire extension bytes).
pub const DIAG_BASE_META_LEN: usize = 29;

/// Maximum encoded byte size supported by [`DiagAttrsCodec`] (`DIAG_BASE_META_LEN + 1 + 64`).
pub const DIAG_MAX_META_LEN: usize = 94;

/// Shared publish topic used across multi-process SHM diagnostic tests.
pub fn diag_topic() -> Result<UUri, String> {
    "/10AB/1/1/8001"
        .parse::<UUri>()
        .map_err(|e| format!("parse diag topic: {e:?}"))
}

/// Deterministic RFC 9562 UUIDv7 derived from `(seed, seq)` for diagnostic frames.
pub const fn diag_uuid(seed: u8, seq: u64) -> UUID {
    let msb: u64 =
        0x0190_e4c3_1a2b_7000 | (u64::from_be_bytes([0, 0, 0, 0, 0, 0, 0, seed]) & 0x0FFF);
    let lsb: u64 = 0x8000_0000_0000_0000 | (seq & 0x3FFF_FFFF_FFFF_FFFF);
    UUID::from_words(msb, lsb)
}

/// Diagnostic lossless binary [`WireCodec`] over `UAttributes<64, 128>` supporting configurable
/// encoded metadata lengths via valid ASCII token bytes.
#[derive(Debug, Clone, Copy)]
pub struct DiagAttrsCodec {
    format: WireFormatId,
}

impl Default for DiagAttrsCodec {
    fn default() -> Self {
        Self {
            format: WireFormatId(1),
        }
    }
}

impl DiagAttrsCodec {
    /// Wire format identifier owned by this diagnostic codec.
    pub const FORMAT: WireFormatId = WireFormatId(1);
}

fn encode_uuri(uri: &UUri, out: &mut [u8], cursor: &mut usize) -> Result<(), UStatusCode> {
    let auth = uri.authority_bytes();
    let auth_len = u8::try_from(auth.len()).map_err(|_| UStatusCode::OUT_OF_RANGE)?;
    let need = 1usize
        .checked_add(auth.len())
        .and_then(|n| n.checked_add(7))
        .ok_or(UStatusCode::OUT_OF_RANGE)?;
    let end = cursor
        .checked_add(need)
        .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
    if end > out.len() {
        return Err(UStatusCode::RESOURCE_EXHAUSTED);
    }
    if let Some(slot) = out.get_mut(*cursor) {
        *slot = auth_len;
    }
    *cursor = cursor.wrapping_add(1);
    if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(auth.len())) {
        dst.copy_from_slice(auth);
    }
    *cursor = cursor.wrapping_add(auth.len());
    if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(2)) {
        dst.copy_from_slice(&uri.uentity_type_id().to_le_bytes());
    }
    *cursor = cursor.wrapping_add(2);
    if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(2)) {
        dst.copy_from_slice(&uri.uentity_instance_id().to_le_bytes());
    }
    *cursor = cursor.wrapping_add(2);
    if let Some(slot) = out.get_mut(*cursor) {
        *slot = uri.uentity_major_version();
    }
    *cursor = cursor.wrapping_add(1);
    if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(2)) {
        dst.copy_from_slice(&uri.resource_id().to_le_bytes());
    }
    *cursor = cursor.wrapping_add(2);
    Ok(())
}

fn decode_uuri(bytes: &[u8], cursor: &mut usize) -> Result<UUri, UStatusCode> {
    let auth_len = usize::from(*bytes.get(*cursor).ok_or(UStatusCode::INVALID_ARGUMENT)?);
    *cursor = cursor.wrapping_add(1);
    let auth_end = cursor
        .checked_add(auth_len)
        .ok_or(UStatusCode::INVALID_ARGUMENT)?;
    let auth_bytes = bytes
        .get(*cursor..auth_end)
        .ok_or(UStatusCode::INVALID_ARGUMENT)?;
    *cursor = auth_end;
    let auth = if auth_bytes == b"*" {
        AuthorityName::wildcard()
    } else {
        AuthorityName::from_valid_bytes(auth_bytes).map_err(|_| UStatusCode::INVALID_ARGUMENT)?
    };
    let tail_end = cursor.checked_add(7).ok_or(UStatusCode::INVALID_ARGUMENT)?;
    let tail = bytes
        .get(*cursor..tail_end)
        .ok_or(UStatusCode::INVALID_ARGUMENT)?;
    *cursor = tail_end;
    let type_id = u16::from_le_bytes(
        tail.get(0..2)
            .and_then(|s| s.try_into().ok())
            .ok_or(UStatusCode::INVALID_ARGUMENT)?,
    );
    let inst_id = u16::from_le_bytes(
        tail.get(2..4)
            .and_then(|s| s.try_into().ok())
            .ok_or(UStatusCode::INVALID_ARGUMENT)?,
    );
    let major = *tail.get(4).ok_or(UStatusCode::INVALID_ARGUMENT)?;
    let res_id = u16::from_le_bytes(
        tail.get(5..7)
            .and_then(|s| s.try_into().ok())
            .ok_or(UStatusCode::INVALID_ARGUMENT)?,
    );
    UUri::new(auth, EntityId::from_parts(type_id, inst_id), major, res_id)
        .map_err(|_| UStatusCode::INVALID_ARGUMENT)
}

impl WireCodec for DiagAttrsCodec {
    type Message = UAttributes<64, 128>;

    fn wire_format(&self) -> WireFormatId {
        self.format
    }

    fn encode(&self, msg: &Self::Message, out: &mut [u8]) -> Result<usize, UStatusCode> {
        let kind_byte: u8 = match msg.kind() {
            None => 0,
            Some(UMessageType::Publish) => 1,
            Some(UMessageType::Request) => 2,
            Some(UMessageType::Response) => 3,
            Some(UMessageType::Notification) => 4,
        };
        let mut flags = 0u8;
        if msg.id().is_some() {
            flags |= 0x01;
        }
        if msg.source().is_some() {
            flags |= 0x02;
        }
        if msg.sink().is_some() {
            flags |= 0x04;
        }
        if msg.encoding().is_some() {
            flags |= 0x08;
        }
        if msg.token().is_some() {
            flags |= 0x10;
        }

        if out.len() < 3 {
            return Err(UStatusCode::RESOURCE_EXHAUSTED);
        }
        if let Some(hdr) = out.get_mut(0..3) {
            hdr.copy_from_slice(&[0xA7, kind_byte, flags]);
        }
        let mut cursor = 3usize;

        if let Some(id) = msg.id() {
            let end = cursor
                .checked_add(16)
                .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
            let dst = out
                .get_mut(cursor..end)
                .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
            dst.copy_from_slice(id.as_bytes());
            cursor = end;
        }
        if let Some(src) = msg.source() {
            encode_uuri(src, out, &mut cursor)?;
        }
        if let Some(sink) = msg.sink() {
            encode_uuri(sink, out, &mut cursor)?;
        }
        if let Some(enc) = msg.encoding() {
            let end = cursor
                .checked_add(2)
                .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
            let dst = out
                .get_mut(cursor..end)
                .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
            dst.copy_from_slice(&enc.0.to_le_bytes());
            cursor = end;
        }
        if let Some(tok) = msg.token() {
            let tok_len = u8::try_from(tok.len()).map_err(|_| UStatusCode::OUT_OF_RANGE)?;
            let end = cursor
                .checked_add(1)
                .and_then(|n| n.checked_add(tok.len()))
                .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
            if end > out.len() {
                return Err(UStatusCode::RESOURCE_EXHAUSTED);
            }
            if let Some(slot) = out.get_mut(cursor) {
                *slot = tok_len;
            }
            cursor = cursor.wrapping_add(1);
            if let Some(dst) = out.get_mut(cursor..end) {
                dst.copy_from_slice(tok);
            }
            cursor = end;
        }
        Ok(cursor)
    }

    fn decode_into(&self, bytes: &[u8], out: &mut Self::Message) -> Result<(), UStatusCode> {
        out.clear();
        if *bytes.first().ok_or(UStatusCode::INVALID_ARGUMENT)? != 0xA7 {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }
        let kind = match *bytes.get(1).ok_or(UStatusCode::INVALID_ARGUMENT)? {
            0 => None,
            1 => Some(UMessageType::Publish),
            2 => Some(UMessageType::Request),
            3 => Some(UMessageType::Response),
            4 => Some(UMessageType::Notification),
            _ => return Err(UStatusCode::INVALID_ARGUMENT),
        };
        let flags = *bytes.get(2).ok_or(UStatusCode::INVALID_ARGUMENT)?;
        if (flags & !0x3F) != 0 {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }
        let mut cursor = 3usize;

        let id = if (flags & 0x01) != 0 {
            let end = cursor
                .checked_add(16)
                .ok_or(UStatusCode::INVALID_ARGUMENT)?;
            let raw: [u8; 16] = bytes
                .get(cursor..end)
                .and_then(|s| s.try_into().ok())
                .ok_or(UStatusCode::INVALID_ARGUMENT)?;
            cursor = end;
            Some(UUID::from_u128(u128::from_be_bytes(raw)))
        } else {
            None
        };
        let source = if (flags & 0x02) != 0 {
            Some(decode_uuri(bytes, &mut cursor)?)
        } else {
            None
        };
        let sink = if (flags & 0x04) != 0 {
            Some(decode_uuri(bytes, &mut cursor)?)
        } else {
            None
        };
        let encoding = if (flags & 0x08) != 0 {
            let end = cursor.checked_add(2).ok_or(UStatusCode::INVALID_ARGUMENT)?;
            let raw: [u8; 2] = bytes
                .get(cursor..end)
                .and_then(|s| s.try_into().ok())
                .ok_or(UStatusCode::INVALID_ARGUMENT)?;
            cursor = end;
            Some(EncodingId(u16::from_le_bytes(raw)))
        } else {
            None
        };
        let token = if (flags & 0x10) != 0 {
            let len = usize::from(*bytes.get(cursor).ok_or(UStatusCode::INVALID_ARGUMENT)?);
            cursor = cursor.wrapping_add(1);
            let end = cursor
                .checked_add(len)
                .ok_or(UStatusCode::INVALID_ARGUMENT)?;
            let slice = bytes
                .get(cursor..end)
                .ok_or(UStatusCode::INVALID_ARGUMENT)?;
            cursor = end;
            Some(slice)
        } else {
            None
        };
        if (flags & 0x20) != 0 {
            let ext_len = usize::from(*bytes.get(cursor).ok_or(UStatusCode::INVALID_ARGUMENT)?);
            cursor = cursor.wrapping_add(1);
            let end = cursor
                .checked_add(ext_len)
                .ok_or(UStatusCode::INVALID_ARGUMENT)?;
            let _ext_slice = bytes
                .get(cursor..end)
                .ok_or(UStatusCode::INVALID_ARGUMENT)?;
            cursor = end;
        }

        if cursor != bytes.len() {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }

        let view = UAttributesRef {
            kind,
            id,
            source: source.as_ref(),
            sink: sink.as_ref(),
            priority: 0,
            ttl: 0,
            permission_level: None,
            token,
            request_id: None,
            commstatus: None,
            traceparent: None,
            encoding,
        };
        out.copy_from_raw_ref(&view)
            .map_err(|_| UStatusCode::RESOURCE_EXHAUSTED)
    }
}

/// Builds deterministic publish attributes and exact `meta_len`-byte encoded metadata using
/// [`DiagAttrsCodec`].
///
/// Requires `meta_len == 29` or `31 <= meta_len <= 94` (appending a tagged opaque wire extension
/// field so the decoded [`UAttributes`] remains a valid `Publish` header while exercising exact
/// byte lengths such as `32`, `37`, or `51` and opaque metadata passthrough).
pub fn build_diag_frame_meta(
    topic: &UUri,
    meta_len: usize,
    seed: u8,
    seq: u64,
) -> Result<(UAttributes<64, 128>, Vec<u8>), String> {
    let ext_len = if meta_len == DIAG_BASE_META_LEN {
        None
    } else if (DIAG_BASE_META_LEN + 2..=DIAG_MAX_META_LEN).contains(&meta_len) {
        Some(meta_len - (DIAG_BASE_META_LEN + 1))
    } else {
        return Err(format!(
            "unsupported diagnostic meta_len={meta_len} (must be {DIAG_BASE_META_LEN} or {}..={DIAG_MAX_META_LEN})",
            DIAG_BASE_META_LEN + 2
        ));
    };

    let topic_addr = TopicAddress::new(topic).map_err(|e| format!("topic addr: {e:?}"))?;
    let view = UAttributesRef::publish(diag_uuid(seed, seq), topic_addr)
        .map_err(|e| format!("publish attrs: {e}"))?
        .with_encoding(EncodingId(1));

    let mut owned = UAttributes::<64, 128>::empty_raw();
    owned
        .copy_from_raw_ref(&view)
        .map_err(|e| format!("copy_from_raw_ref: {e:?}"))?;

    let mut buf = [0u8; 128];
    let base_len = DiagAttrsCodec::default()
        .encode(&owned, &mut buf)
        .map_err(|e| format!("encode diag meta: {e}"))?;
    let mut encoded = buf.get(..base_len).unwrap_or(&[]).to_vec();
    if let Some(ext_count) = ext_len {
        if let Some(flags_slot) = encoded.get_mut(2) {
            *flags_slot |= 0x20;
        }
        let ext_u8 = u8::try_from(ext_count).map_err(|_| "ext_len exceeds u8")?;
        encoded.push(ext_u8);
        let seq_low = u8::try_from(seq & 0x3F).unwrap_or(0);
        for idx in 0..ext_count {
            let step = u8::try_from(idx & 0xFF).unwrap_or(0);
            encoded.push((seed.wrapping_add(step) ^ seq_low) | 0x01);
        }
    }
    if encoded.len() != meta_len {
        return Err(format!(
            "encoded meta length mismatch: expected {meta_len}, got {}",
            encoded.len()
        ));
    }
    Ok((owned, encoded))
}
