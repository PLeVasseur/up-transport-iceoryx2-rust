// SPDX-License-Identifier: Apache-2.0
//! Padding-free 40-byte, 8-byte-aligned `UProtocolShmHeader` user header.

use iceoryx2::prelude::ZeroCopySend;

use crate::crc::Crc64Xz;
use crate::error::FrameError;
use crate::transport::RouteLimits;

/// Magic identifier for uProtocol SHM v1 user headers (`"UPS1"`).
pub const UP_SHM_MAGIC: [u8; 4] = *b"UPS1";

/// Current layout version of [`UProtocolShmHeader`].
pub const UP_SHM_VERSION: u8 = 1;

/// Flag indicating `frame_crc64` holds a CRC-64/XZ digest over header fields and frame bytes.
pub const FLAG_CRC64_XZ: u8 = 0x01;

/// Mask of all flag bits defined in [`UP_SHM_VERSION`].
pub const KNOWN_FLAGS_MASK: u8 = FLAG_CRC64_XZ;

/// Exact byte size of [`UProtocolShmHeader`].
pub const HEADER_SIZE: usize = 40;

/// Exact byte alignment of [`UProtocolShmHeader`].
pub const HEADER_ALIGN: usize = 8;

/// Padding-free 40-byte, 8-aligned user header carried alongside each iceoryx2 `[u8]` sample.
///
/// Field layout (no implicit padding):
/// - `0..4`: `magic` (`[u8; 4]`, expected [`UP_SHM_MAGIC`])
/// - `4..5`: `version` (`u8`, expected [`UP_SHM_VERSION`])
/// - `5..6`: `flags` (`u8`, bitmask of [`KNOWN_FLAGS_MASK`])
/// - `6..8`: `encoding_id` (`u16`, opaque wire/payload encoding identifier)
/// - `8..12`: `metadata_len` (`u32`, metadata prefix length in bytes)
/// - `12..16`: `payload_len` (`u32`, payload length in bytes immediately following metadata)
/// - `16..24`: `frame_seq` (`u64`, monotonic publisher frame sequence number)
/// - `24..32`: `frame_crc64` (`u64`, CRC-64/XZ when [`FLAG_CRC64_XZ`] is set, else `0`)
/// - `32..40`: `reserved` (`u64`, must be `0`)
// SAFETY: `#[derive(ZeroCopySend)]` emits `unsafe impl ZeroCopySend` for this `#[repr(C)]`
// struct. Compile-time assertions below enforce exact size 40, alignment 8, zero implicit
// padding (sum of primitive field sizes equals struct size), and fixed offsets. Every field is
// a plain integer or byte array with no pointers, references, or heap indirection.
#[allow(unsafe_code)]
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[type_name("uprotocol.shm.UProtocolShmHeader.v1")]
pub struct UProtocolShmHeader {
    /// Fixed protocol framing magic ([`UP_SHM_MAGIC`]).
    pub magic: [u8; 4],
    /// Header layout version ([`UP_SHM_VERSION`]).
    pub version: u8,
    /// Feature flags ([`FLAG_CRC64_XZ`]).
    pub flags: u8,
    /// Opaque wire/payload encoding identifier.
    pub encoding_id: u16,
    /// Length in bytes of the metadata prefix at offset 0 of the byte region.
    pub metadata_len: u32,
    /// Length in bytes of the payload immediately following metadata.
    pub payload_len: u32,
    /// Monotonic per-publisher sequence number.
    pub frame_seq: u64,
    /// Optional CRC-64/XZ over immutable header fields and `metadata || payload`.
    pub frame_crc64: u64,
    /// Reserved for future header extensions; must be written and validated as `0`.
    pub reserved: u64,
}

const _: () = assert!(
    core::mem::size_of::<UProtocolShmHeader>() == 40
        && core::mem::align_of::<UProtocolShmHeader>() == 8
);
const _: () = assert!(
    core::mem::size_of::<[u8; 4]>()
        + core::mem::size_of::<u8>()
        + core::mem::size_of::<u8>()
        + core::mem::size_of::<u16>()
        + core::mem::size_of::<u32>()
        + core::mem::size_of::<u32>()
        + core::mem::size_of::<u64>()
        + core::mem::size_of::<u64>()
        + core::mem::size_of::<u64>()
        == core::mem::size_of::<UProtocolShmHeader>()
);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, magic) == 0);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, version) == 4);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, flags) == 5);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, encoding_id) == 6);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, metadata_len) == 8);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, payload_len) == 12);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, frame_seq) == 16);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, frame_crc64) == 24);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, reserved) == 32);

/// Validated byte-region extents derived from a checked [`UProtocolShmHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidatedFrameLayout {
    /// Validated metadata length in bytes (`0..metadata_len`).
    pub metadata_len: usize,
    /// Validated payload length in bytes (`metadata_len..total_len`).
    pub payload_len: usize,
    /// Validated total byte-region length (`metadata_len + payload_len`).
    pub total_len: usize,
}

/// Computes the canonical CRC-64/XZ over immutable header fields and `metadata || payload`.
#[must_use]
pub fn compute_frame_crc64(header: &UProtocolShmHeader, metadata: &[u8], payload: &[u8]) -> u64 {
    let mut hasher = Crc64Xz::new();
    hasher.update(&header.magic);
    hasher.update(&[header.version, header.flags]);
    hasher.update(&header.encoding_id.to_le_bytes());
    hasher.update(&header.metadata_len.to_le_bytes());
    hasher.update(&header.payload_len.to_le_bytes());
    hasher.update(&header.frame_seq.to_le_bytes());
    hasher.update(&header.reserved.to_le_bytes());
    hasher.update(metadata);
    hasher.update(payload);
    hasher.finalize()
}

impl UProtocolShmHeader {
    /// Builds a valid v1 header with [`FLAG_CRC64_XZ`] populated from `metadata` and `payload`.
    #[must_use]
    pub fn with_crc64(
        encoding_id: u16,
        frame_seq: u64,
        metadata: &[u8],
        payload: &[u8],
    ) -> Option<Self> {
        let metadata_len = u32::try_from(metadata.len()).ok()?;
        let payload_len = u32::try_from(payload.len()).ok()?;
        let mut header = Self {
            magic: UP_SHM_MAGIC,
            version: UP_SHM_VERSION,
            flags: FLAG_CRC64_XZ,
            encoding_id,
            metadata_len,
            payload_len,
            frame_seq,
            frame_crc64: 0,
            reserved: 0,
        };
        header.frame_crc64 = compute_frame_crc64(&header, metadata, payload);
        Some(header)
    }

    /// Validates all header fields and length bounds against `slice_len` and `limits`
    /// without reading any byte of the shared-memory byte region.
    pub fn validate_layout(
        &self,
        slice_len: usize,
        limits: &RouteLimits,
    ) -> Result<ValidatedFrameLayout, FrameError> {
        if self.magic != UP_SHM_MAGIC {
            return Err(FrameError::InvalidMagic { actual: self.magic });
        }
        if self.version != UP_SHM_VERSION {
            return Err(FrameError::UnsupportedVersion {
                actual: self.version,
            });
        }
        if (self.flags & !KNOWN_FLAGS_MASK) != 0 {
            return Err(FrameError::InvalidFlags { actual: self.flags });
        }
        if self.reserved != 0 {
            return Err(FrameError::NonZeroReserved {
                actual: self.reserved,
            });
        }

        let max_frame_bytes = limits
            .max_frame_bytes_checked()
            .ok_or(FrameError::LengthOverflow)?;
        if slice_len > max_frame_bytes {
            return Err(FrameError::SliceExceedsRouteMax {
                slice_len,
                max_frame_bytes,
            });
        }

        let metadata_len =
            usize::try_from(self.metadata_len).map_err(|_| FrameError::MetadataExceedsMax {
                metadata_len: usize::MAX,
                max_metadata_len: limits.max_metadata_len,
            })?;
        let payload_len =
            usize::try_from(self.payload_len).map_err(|_| FrameError::PayloadExceedsMax {
                payload_len: usize::MAX,
                max_payload_len: limits.max_payload_len,
            })?;

        if metadata_len > limits.max_metadata_len {
            return Err(FrameError::MetadataExceedsMax {
                metadata_len,
                max_metadata_len: limits.max_metadata_len,
            });
        }
        if payload_len > limits.max_payload_len {
            return Err(FrameError::PayloadExceedsMax {
                payload_len,
                max_payload_len: limits.max_payload_len,
            });
        }

        let total_len = metadata_len
            .checked_add(payload_len)
            .ok_or(FrameError::LengthOverflow)?;
        if total_len != slice_len {
            return Err(FrameError::LengthMismatch {
                declared_total: total_len,
                slice_len,
            });
        }

        Ok(ValidatedFrameLayout {
            metadata_len,
            payload_len,
            total_len,
        })
    }

    /// Validates the byte region integrity after [`Self::validate_layout`] succeeds.
    pub fn verify_bytes(
        &self,
        bytes: &[u8],
        layout: ValidatedFrameLayout,
    ) -> Result<(), FrameError> {
        if bytes.len() != layout.total_len {
            return Err(FrameError::LengthMismatch {
                declared_total: layout.total_len,
                slice_len: bytes.len(),
            });
        }

        let metadata = bytes
            .get(..layout.metadata_len)
            .ok_or(FrameError::LengthOverflow)?;
        let payload = bytes
            .get(layout.metadata_len..layout.total_len)
            .ok_or(FrameError::LengthOverflow)?;

        if (self.flags & FLAG_CRC64_XZ) != 0 {
            let computed = compute_frame_crc64(self, metadata, payload);
            if computed != self.frame_crc64 {
                return Err(FrameError::ChecksumMismatch {
                    expected: self.frame_crc64,
                    actual: computed,
                });
            }
        } else if self.frame_crc64 != 0 {
            return Err(FrameError::UnexpectedChecksum {
                actual: self.frame_crc64,
            });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_limits() -> RouteLimits {
        RouteLimits {
            max_metadata_len: 64,
            max_payload_len: 256,
            payload_alignment: 8,
        }
    }

    #[test]
    fn header_layout_invariants_hold() {
        assert_eq!(core::mem::size_of::<UProtocolShmHeader>(), HEADER_SIZE);
        assert_eq!(core::mem::align_of::<UProtocolShmHeader>(), HEADER_ALIGN);
    }

    #[test]
    fn valid_header_and_bytes_pass_validation() {
        let meta = [0xAAu8; 32];
        let payload = [0x55u8; 96];
        let mut frame = [0u8; 128];
        frame[..32].copy_from_slice(&meta);
        frame[32..].copy_from_slice(&payload);

        let header = UProtocolShmHeader::with_crc64(0x0102, 7, &meta, &payload);
        assert!(header.is_some());
        if let Some(h) = header {
            let layout = h.validate_layout(frame.len(), &test_limits());
            assert_eq!(
                layout,
                Ok(ValidatedFrameLayout {
                    metadata_len: 32,
                    payload_len: 96,
                    total_len: 128,
                })
            );
            if let Ok(valid) = layout {
                assert_eq!(h.verify_bytes(&frame, valid), Ok(()));
            }
        }
    }

    #[test]
    fn corrupted_magic_version_flags_reserved_lengths_and_payload_fail_cleanly(
    ) -> Result<(), &'static str> {
        let meta = [0x11u8; 32];
        let payload = [0x22u8; 96];
        let mut frame = [0u8; 128];
        frame[..32].copy_from_slice(&meta);
        frame[32..].copy_from_slice(&payload);

        let base = UProtocolShmHeader::with_crc64(1, 0, &meta, &payload)
            .ok_or("header construction failed")?;

        let mut bad_magic = base;
        bad_magic.magic[0] ^= 0x01;
        assert_eq!(
            bad_magic.validate_layout(frame.len(), &test_limits()),
            Err(FrameError::InvalidMagic {
                actual: bad_magic.magic
            })
        );

        let mut bad_ver = base;
        bad_ver.version = 2;
        assert_eq!(
            bad_ver.validate_layout(frame.len(), &test_limits()),
            Err(FrameError::UnsupportedVersion { actual: 2 })
        );

        let mut bad_flags = base;
        bad_flags.flags = 0x80;
        assert_eq!(
            bad_flags.validate_layout(frame.len(), &test_limits()),
            Err(FrameError::InvalidFlags { actual: 0x80 })
        );

        let mut bad_reserved = base;
        bad_reserved.reserved = 1;
        assert_eq!(
            bad_reserved.validate_layout(frame.len(), &test_limits()),
            Err(FrameError::NonZeroReserved { actual: 1 })
        );

        let mut too_big_meta = base;
        too_big_meta.metadata_len = 65;
        assert_eq!(
            too_big_meta.validate_layout(161, &test_limits()),
            Err(FrameError::MetadataExceedsMax {
                metadata_len: 65,
                max_metadata_len: 64,
            })
        );

        let mut too_big_payload = base;
        too_big_payload.payload_len = 257;
        assert_eq!(
            too_big_payload.validate_layout(289, &test_limits()),
            Err(FrameError::PayloadExceedsMax {
                payload_len: 257,
                max_payload_len: 256,
            })
        );

        let mut mismatch = base;
        mismatch.payload_len = 95;
        assert_eq!(
            mismatch.validate_layout(frame.len(), &test_limits()),
            Err(FrameError::LengthMismatch {
                declared_total: 127,
                slice_len: 128,
            })
        );

        assert_eq!(
            base.validate_layout(321, &test_limits()),
            Err(FrameError::SliceExceedsRouteMax {
                slice_len: 321,
                max_frame_bytes: 320,
            })
        );

        let layout = base
            .validate_layout(frame.len(), &test_limits())
            .map_err(|_| "expected valid layout")?;

        let mut unexpected_crc = base;
        unexpected_crc.flags = 0;
        assert_eq!(
            unexpected_crc.verify_bytes(&frame, layout),
            Err(FrameError::UnexpectedChecksum {
                actual: base.frame_crc64
            })
        );
        unexpected_crc.frame_crc64 = 0;
        assert_eq!(unexpected_crc.verify_bytes(&frame, layout), Ok(()));

        frame[40] ^= 0x04;
        assert!(matches!(
            base.verify_bytes(&frame, layout),
            Err(FrameError::ChecksumMismatch { .. })
        ));
        Ok(())
    }
}
