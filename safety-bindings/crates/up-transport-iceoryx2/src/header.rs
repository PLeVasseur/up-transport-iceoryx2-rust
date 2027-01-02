// SPDX-License-Identifier: Apache-2.0
//! Padding-free 40-byte, 8-byte-aligned `UProtocolShmHeader` user header (`v0` spec layout).
//!
//! Conforms to `UPProtocol.Spec.Transport.Iceoryx2` (`up-l1/bindings/iceoryx2.adoc`
//! `dsn~up-transport-iceoryx2-header-version~1` and `def~up-transport-iceoryx2-receive-envelope~2`).

use core::sync::atomic::{fence, AtomicU8, Ordering};

use iceoryx2::prelude::ZeroCopySend;

use crate::error::FrameError;
use crate::transport::RouteLimits;

/// Current layout version of [`UProtocolShmHeader`] (`v0`).
pub const UP_SHM_VERSION: u8 = 0;

/// Exact iceoryx2 `ZeroCopySend` type name registered for the `v0` user header layout.
///
/// Distinct from the retired `v1` (`UPS1`) type name so `iceoryx2 0.11.0` rejects incompatible
/// peers at service open time.
pub const UP_SHM_HEADER_TYPE_NAME: &str = "uprotocol.shm.UProtocolShmHeader.v0";

/// Exact byte size of [`UProtocolShmHeader`].
pub const HEADER_SIZE: usize = 40;

/// Exact byte alignment of [`UProtocolShmHeader`].
pub const HEADER_ALIGN: usize = 8;

/// Maximum valid single-object byte offset/extent (`isize::MAX` on Rust targets with signed
/// pointer displacements, matching `Limits.objectMax` in `UPProtocol.Spec.Transport.Iceoryx2`).
const OBJECT_MAX: usize = isize::MAX.unsigned_abs();

/// Maximum representable power-of-two alignment (`2^(W - 1)`, matching `Limits.alignmentMax`
/// in `UPProtocol.Spec.Transport.Iceoryx2`).
const ALIGNMENT_MAX: usize = 1usize << (usize::BITS - 1);

/// Padding-free 40-byte, 8-byte-aligned `v0` user header carried alongside each iceoryx2 `[u8]`
/// sample.
///
/// Native processor byte order (`#[repr(C)]`, zero implicit padding):
/// - `0..1`: `version: u8` (`0`, [`UP_SHM_VERSION`])
/// - `1..8`: `reserved: [u8; 7]` (must be written and validated as `[0; 7]`)
/// - `8..16`: `metadata_len: u64` (native-order unsigned integer; must be `> 0`)
/// - `16..24`: `payload_offset: u64` (native-order unsigned integer; byte offset relative to byte
///   region start, `>= metadata_len`)
/// - `24..32`: `payload_len: u64` (native-order unsigned integer; logical payload byte count)
/// - `32..40`: `alignment: u64` (native-order unsigned integer; power of two `>= 1`)
///
/// `v0` carries no in-hop CRC, encoding ID, or wire sequence number: payload encoding lives in
/// serialized wire metadata, protected routes rely on E2E Profile 1 CRC-64/XZ over the E2E header
/// and payload, and sender-local monotonic telemetry remains local to the publisher.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UProtocolShmHeader {
    /// Header layout version ([`UP_SHM_VERSION`], must be `0`).
    pub version: u8,
    /// Reserved bytes (`1..8`); must be written and validated as `[0; 7]`.
    pub reserved: [u8; 7],
    /// Length in bytes of the metadata prefix at offset `0` of the byte region (must be `> 0`).
    pub metadata_len: u64,
    /// Byte offset of the payload start relative to byte `0` of the byte region.
    pub payload_offset: u64,
    /// Length in bytes of the logical payload starting at `payload_offset`.
    pub payload_len: u64,
    /// Power-of-two payload alignment in bytes (`>= 1`) declared by the writer.
    pub alignment: u64,
}

const _: () = assert!(
    core::mem::size_of::<UProtocolShmHeader>() == HEADER_SIZE
        && core::mem::align_of::<UProtocolShmHeader>() == HEADER_ALIGN
);
const _: () = assert!(
    core::mem::size_of::<u8>()
        + core::mem::size_of::<[u8; 7]>()
        + core::mem::size_of::<u64>()
        + core::mem::size_of::<u64>()
        + core::mem::size_of::<u64>()
        + core::mem::size_of::<u64>()
        == core::mem::size_of::<UProtocolShmHeader>()
);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, version) == 0);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, reserved) == 1);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, metadata_len) == 8);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, payload_offset) == 16);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, payload_len) == 24);
const _: () = assert!(core::mem::offset_of!(UProtocolShmHeader, alignment) == 32);

/// Crate-private wire wrapper around [`UProtocolShmHeader`] implementing
/// `iceoryx2::prelude::ZeroCopySend` so middleware traits never leak into the public API.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct WireShmHeader(pub(crate) UProtocolShmHeader);

const _: () = assert!(
    core::mem::size_of::<WireShmHeader>() == HEADER_SIZE
        && core::mem::align_of::<WireShmHeader>() == HEADER_ALIGN
        && core::mem::size_of::<WireShmHeader>() == core::mem::size_of::<UProtocolShmHeader>()
        && core::mem::align_of::<WireShmHeader>() == core::mem::align_of::<UProtocolShmHeader>()
);

// SAFETY: `WireShmHeader` is `#[repr(transparent)]` over padding-free `#[repr(C)]`
// `UProtocolShmHeader` (exact size 40, alignment 8, plain unsigned integer and byte-array fields
// with no pointers, references, handles, or heap indirection) and registers
// `type_name() == UP_SHM_HEADER_TYPE_NAME` (`"uprotocol.shm.UProtocolShmHeader.v0"`).
#[allow(unsafe_code)]
unsafe impl ZeroCopySend for WireShmHeader {
    unsafe fn type_name() -> &'static str {
        UP_SHM_HEADER_TYPE_NAME
    }
}

/// Subscriber-side atomic byte cell matching `u8`'s exact `iceoryx2` `TypeDetail`.
///
/// `AtomicU8` wraps `UnsafeCell<u8>`, so `&[AtomicByte]` is `!Freeze` and carries no Rust/LLVM
/// immutability assumption over writer-writable shared-memory payload bytes.
#[repr(transparent)]
#[derive(Debug)]
pub(crate) struct AtomicByte(pub(crate) AtomicU8);

const _: () = assert!(
    core::mem::size_of::<AtomicByte>() == core::mem::size_of::<u8>()
        && core::mem::align_of::<AtomicByte>() == core::mem::align_of::<u8>()
);

// SAFETY: `AtomicByte` is `#[repr(transparent)]` over `core::sync::atomic::AtomicU8`, which
// matches `u8` in exact size (1), alignment (1), and representation, contains no pointers,
// references, handles, or heap indirection, and registers `type_name() == "u8"` so subscribers
// interoperate with stock `[u8]` publishers.
#[allow(unsafe_code)]
unsafe impl ZeroCopySend for AtomicByte {
    unsafe fn type_name() -> &'static str {
        "u8"
    }
}

impl AtomicByte {
    /// Performs a relaxed atomic byte load from shared memory.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn load_relaxed(&self) -> u8 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Subscriber-side atomic-cell user header matching [`UProtocolShmHeader`]'s exact 40-byte,
/// 8-byte-aligned `v0` layout and `iceoryx2` `TypeDetail`.
#[repr(C, align(8))]
#[derive(Debug)]
pub(crate) struct AtomicShmHeader {
    bytes: [AtomicU8; HEADER_SIZE],
}

const _: () = assert!(
    core::mem::size_of::<AtomicShmHeader>() == core::mem::size_of::<UProtocolShmHeader>()
        && core::mem::align_of::<AtomicShmHeader>() == core::mem::align_of::<UProtocolShmHeader>()
);

// SAFETY: `AtomicShmHeader` is `#[repr(C, align(8))]` with exact size 40 and alignment 8,
// zero implicit padding, containing only `[AtomicU8; 40]` with no pointers, references,
// handles, or heap indirection, matching `UProtocolShmHeader`'s exact `TypeDetail`
// (`size = 40`, `alignment = 8`, `type_name = "uprotocol.shm.UProtocolShmHeader.v0"`).
#[allow(unsafe_code)]
unsafe impl ZeroCopySend for AtomicShmHeader {
    unsafe fn type_name() -> &'static str {
        UP_SHM_HEADER_TYPE_NAME
    }
}

impl AtomicShmHeader {
    /// Copies all 40 header bytes via `AtomicU8::load(Ordering::Relaxed)` followed by
    /// `core::sync::atomic::fence(Ordering::Acquire)`. Never constructs `&UProtocolShmHeader`
    /// or `&[u8]` over shared memory.
    #[inline(never)]
    pub(crate) fn snapshot_bytes(&self) -> [u8; HEADER_SIZE] {
        let mut out = [0u8; HEADER_SIZE];
        for (dst, src) in out.iter_mut().zip(self.bytes.iter()) {
            *dst = src.load(Ordering::Relaxed);
        }
        fence(Ordering::Acquire);
        out
    }
}

/// Validated byte-region extents derived from a checked [`UProtocolShmHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidatedFrameLayout {
    /// Validated metadata length in bytes (`0..metadata_len`, guaranteed `> 0`).
    pub metadata_len: usize,
    /// Validated payload offset relative to byte `0` of the byte region (`>= metadata_len`).
    pub payload_offset: usize,
    /// Validated logical payload length in bytes (`payload_offset..payload_end`).
    pub payload_len: usize,
    /// Validated power-of-two payload alignment in bytes (`>= route alignment`).
    pub alignment: usize,
    /// Validated occupied byte end offset (`payload_offset + payload_len`, `<= slice_len`).
    pub payload_end: usize,
}

impl UProtocolShmHeader {
    /// Constructs a canonical `v0` header (`version = 0`, `reserved = [0; 7]`).
    #[must_use]
    pub const fn new(
        metadata_len: u64,
        payload_offset: u64,
        payload_len: u64,
        alignment: u64,
    ) -> Self {
        Self {
            version: UP_SHM_VERSION,
            reserved: [0u8; 7],
            metadata_len,
            payload_offset,
            payload_len,
            alignment,
        }
    }

    /// Encodes the header into its exact 40-byte native-order representation without `unsafe`.
    ///
    /// Field offsets and zero implicit padding are compile-time asserted above, so these bytes
    /// match the in-memory `#[repr(C)]` representation on the compilation target.
    #[must_use]
    pub fn to_native_bytes(&self) -> [u8; HEADER_SIZE] {
        let mut out = [0u8; HEADER_SIZE];
        if let Some(slot) = out.first_mut() {
            *slot = self.version;
        }
        if let Some(dst) = out.get_mut(1..8) {
            dst.copy_from_slice(&self.reserved);
        }
        if let Some(dst) = out.get_mut(8..16) {
            dst.copy_from_slice(&self.metadata_len.to_ne_bytes());
        }
        if let Some(dst) = out.get_mut(16..24) {
            dst.copy_from_slice(&self.payload_offset.to_ne_bytes());
        }
        if let Some(dst) = out.get_mut(24..32) {
            dst.copy_from_slice(&self.payload_len.to_ne_bytes());
        }
        if let Some(dst) = out.get_mut(32..40) {
            dst.copy_from_slice(&self.alignment.to_ne_bytes());
        }
        out
    }

    /// Decodes a 40-byte native-order slice into a raw [`UProtocolShmHeader`] without validating
    /// field values (other than exact 40-byte header extent).
    pub fn from_native_bytes(bytes: &[u8]) -> Result<Self, FrameError> {
        let arr: &[u8; HEADER_SIZE] = bytes
            .try_into()
            .map_err(|_| FrameError::InvalidHeaderStorage)?;

        let version = arr
            .first()
            .copied()
            .ok_or(FrameError::InvalidHeaderStorage)?;

        let mut reserved = [0u8; 7];
        let res_slice = arr.get(1..8).ok_or(FrameError::InvalidHeaderStorage)?;
        reserved.copy_from_slice(res_slice);

        let read_u64 = |start: usize| -> Result<u64, FrameError> {
            let end = start
                .checked_add(8)
                .ok_or(FrameError::InvalidHeaderStorage)?;
            let slice = arr
                .get(start..end)
                .ok_or(FrameError::InvalidHeaderStorage)?;
            let word: [u8; 8] = slice
                .try_into()
                .map_err(|_| FrameError::InvalidHeaderStorage)?;
            Ok(u64::from_ne_bytes(word))
        };

        Ok(Self {
            version,
            reserved,
            metadata_len: read_u64(8)?,
            payload_offset: read_u64(16)?,
            payload_len: read_u64(24)?,
            alignment: read_u64(32)?,
        })
    }

    /// Checks header storage invariants (Check 0 of `UPProtocol.Spec.Transport.Iceoryx2`).
    pub(crate) fn validate_header_storage(
        header_base: usize,
        header_byte_len: usize,
    ) -> Result<(), FrameError> {
        if header_byte_len != HEADER_SIZE
            || header_base == 0
            || !header_base.is_multiple_of(HEADER_ALIGN)
            || header_base.checked_add(HEADER_SIZE - 1).is_none()
        {
            return Err(FrameError::InvalidHeaderStorage);
        }
        Ok(())
    }

    /// Validates Checks 1 through 6a against `raw_elements` and `limits` WITHOUT forming or
    /// dereferencing any payload slice.
    pub(crate) fn validate_header_and_extent_raw(
        &self,
        raw_elements: u64,
        limits: &RouteLimits,
    ) -> Result<(ValidatedFrameLayout, usize), FrameError> {
        let max_frame_bytes = limits
            .max_frame_bytes_checked()
            .ok_or(FrameError::WidthExceeded)?;

        // Check 1: version byte must be 0.
        if self.version != UP_SHM_VERSION {
            return Err(FrameError::UnsupportedVersion {
                actual: self.version,
            });
        }

        // Check 2: all seven reserved bytes must be 0.
        if self.reserved != [0u8; 7] {
            return Err(FrameError::NonZeroReserved {
                actual: self.reserved,
            });
        }

        // Check 3: target width, single-object ceiling (`isize::MAX`), and alignment ceiling.
        let metadata_len = usize::try_from(self.metadata_len)
            .ok()
            .filter(|&v| v <= OBJECT_MAX)
            .ok_or(FrameError::WidthExceeded)?;
        let payload_offset = usize::try_from(self.payload_offset)
            .ok()
            .filter(|&v| v <= OBJECT_MAX)
            .ok_or(FrameError::WidthExceeded)?;
        let payload_len = usize::try_from(self.payload_len)
            .ok()
            .filter(|&v| v <= OBJECT_MAX)
            .ok_or(FrameError::WidthExceeded)?;
        let payload_end = payload_offset
            .checked_add(payload_len)
            .filter(|&v| v <= OBJECT_MAX)
            .ok_or(FrameError::WidthExceeded)?;
        let alignment = usize::try_from(self.alignment)
            .ok()
            .filter(|&v| v <= ALIGNMENT_MAX)
            .ok_or(FrameError::WidthExceeded)?;

        // Check 4: alignment must be a non-zero power of two and meet route minimum.
        if !alignment.is_power_of_two() || alignment < limits.payload_alignment {
            return Err(FrameError::InvalidAlignment {
                actual: self.alignment,
                min_alignment: limits.payload_alignment,
            });
        }

        // Check 5: payload must not overlap metadata (`payload_offset >= metadata_len`).
        if payload_offset < metadata_len {
            return Err(FrameError::PayloadOverlapsMetadata {
                metadata_len,
                payload_offset,
            });
        }

        // Check 6a: non-empty metadata, route maxima, and sample slice bounds (checked math).
        if metadata_len == 0 {
            return Err(FrameError::EmptyMetadata);
        }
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

        let slice_len = usize::try_from(raw_elements)
            .map_err(|_| FrameError::SliceLengthUnrepresentable { raw_elements })?;
        if slice_len > max_frame_bytes {
            return Err(FrameError::SliceExceedsRouteMax {
                slice_len,
                max_frame_bytes,
            });
        }
        if payload_end > slice_len {
            return Err(FrameError::ExtentExceedsSlice {
                payload_end,
                slice_len,
            });
        }

        Ok((
            ValidatedFrameLayout {
                metadata_len,
                payload_offset,
                payload_len,
                alignment,
                payload_end,
            },
            slice_len,
        ))
    }

    /// Validates Check 6b (`region_base + payload_end` no address wrap) and Check 7
    /// (`region_base != 0`, `region_base + payload_offset != 0`, and
    /// `(region_base + payload_offset) % alignment == 0`).
    pub(crate) fn validate_mapped_address(
        region_base: usize,
        layout: ValidatedFrameLayout,
    ) -> Result<(), FrameError> {
        // Check 6b: mapped region end must not wrap the target address space.
        if region_base.checked_add(layout.payload_end).is_none() {
            return Err(FrameError::AddressOverflow);
        }

        // Check 7: non-null base/payload address and exact payload alignment modulo `alignment`.
        let payload_addr = region_base
            .checked_add(layout.payload_offset)
            .ok_or(FrameError::AddressOverflow)?;
        if region_base == 0 || payload_addr == 0 || !payload_addr.is_multiple_of(layout.alignment) {
            return Err(FrameError::MisalignedPayload {
                region_base,
                payload_offset: layout.payload_offset,
                alignment: layout.alignment,
            });
        }

        Ok(())
    }

    /// Validates post-Check-7 mapped bounds and half-open disjointness matching `v0.12.4`
    /// `strictMapped`:
    /// - checked `header_base + HEADER_SIZE`,
    /// - checked `region_base + slice_len`,
    /// - half-open disjointness between `[header_base, header_base + HEADER_SIZE)` and
    ///   `[region_base, region_base + slice_len)`.
    pub(crate) fn validate_mapped_bounds_and_disjoint(
        header_base: usize,
        region_base: usize,
        slice_len: usize,
    ) -> Result<(), FrameError> {
        let header_end = header_base
            .checked_add(HEADER_SIZE)
            .ok_or(FrameError::AddressOverflow)?;
        let region_end = region_base
            .checked_add(slice_len)
            .ok_or(FrameError::AddressOverflow)?;
        if header_end <= region_base || region_end <= header_base {
            Ok(())
        } else {
            Err(FrameError::AddressOverflow)
        }
    }

    /// Validates all `v0` header fields, route bounds, and offset alignment assuming the byte
    /// region starts at an address aligned to `self.alignment` (`payload_offset % alignment == 0`).
    ///
    /// Executes Checks 1 through 7 in exact `UPProtocol.Spec.Transport.Iceoryx2` order.
    pub fn validate_layout(
        &self,
        slice_len: usize,
        limits: &RouteLimits,
    ) -> Result<ValidatedFrameLayout, FrameError> {
        let raw_elements = u64::try_from(slice_len).map_err(|_| FrameError::WidthExceeded)?;
        let (layout, _) = self.validate_header_and_extent_raw(raw_elements, limits)?;

        // Check 7 (base-relative): when the byte region base is aligned to `layout.alignment`,
        // `(base + payload_offset) % alignment == 0` holds iff `payload_offset % alignment == 0`.
        if !layout.payload_offset.is_multiple_of(layout.alignment) {
            return Err(FrameError::MisalignedPayload {
                region_base: 0,
                payload_offset: layout.payload_offset,
                alignment: layout.alignment,
            });
        }

        Ok(layout)
    }

    /// Validates all `v0` header storage, field, extent, and mapped-address checks (Checks 0
    /// through 7 in exact `UPProtocol.Spec.Transport.Iceoryx2` order) using explicit mapped
    /// addresses for both the 40-byte user header and byte region.
    pub fn validate_mapped_layout(
        &self,
        header_base: usize,
        region_base: usize,
        slice_len: usize,
        limits: &RouteLimits,
    ) -> Result<ValidatedFrameLayout, FrameError> {
        let _ = limits
            .max_frame_bytes_checked()
            .ok_or(FrameError::WidthExceeded)?;
        Self::validate_header_storage(header_base, HEADER_SIZE)?;
        let raw_elements = u64::try_from(slice_len).map_err(|_| FrameError::WidthExceeded)?;
        let (layout, _) = self.validate_header_and_extent_raw(raw_elements, limits)?;
        Self::validate_mapped_address(region_base, layout)?;
        Self::validate_mapped_bounds_and_disjoint(header_base, region_base, slice_len)?;
        Ok(layout)
    }

    /// Decodes a raw header byte slice and runs Checks 0 through 7 in exact
    /// `UPProtocol.Spec.Transport.Iceoryx2` order.
    pub fn validate_raw_frame(
        header_base: usize,
        header_bytes: &[u8],
        region_base: usize,
        slice_len: usize,
        limits: &RouteLimits,
    ) -> Result<(Self, ValidatedFrameLayout), FrameError> {
        let _ = limits
            .max_frame_bytes_checked()
            .ok_or(FrameError::WidthExceeded)?;
        Self::validate_header_storage(header_base, header_bytes.len())?;
        let header = Self::from_native_bytes(header_bytes)?;
        let raw_elements = u64::try_from(slice_len).map_err(|_| FrameError::WidthExceeded)?;
        let (layout, _) = header.validate_header_and_extent_raw(raw_elements, limits)?;
        Self::validate_mapped_address(region_base, layout)?;
        Self::validate_mapped_bounds_and_disjoint(header_base, region_base, slice_len)?;
        Ok((header, layout))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exact `v0` contiguous golden vector (`v0_contiguous.header.bin`, SHA-256
    /// `eeea6bc6e622ec1c4068962797fa4d9163d9a7886b6e2e0b706e6a022472ebc4`, little-endian native
    /// processor byte order on `x86_64`): `metadata=8, offset=8, payload=4, alignment=8`.
    const GOLDEN_V0_CONTIGUOUS_HEADER_LE: [u8; HEADER_SIZE] = [
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // version=0, reserved=[0; 7]
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // metadata_len=8
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // payload_offset=8
        0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // payload_len=4
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // alignment=8
    ];

    /// Exact `v0` aligned-gap golden vector (`v0_aligned_gap.header.bin`, SHA-256
    /// `0d7c6a36dfdc367a4eb83f23b7ccdafefc527c77e6688d0c4efc18c76b73f1cb`, little-endian native
    /// processor byte order on `x86_64`): `metadata=5, offset=16, payload=6, alignment=16`.
    const GOLDEN_V0_ALIGNED_GAP_HEADER_LE: [u8; HEADER_SIZE] = [
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // version=0, reserved=[0; 7]
        0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // metadata_len=5
        0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // payload_offset=16
        0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // payload_len=6
        0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // alignment=16
    ];

    /// Exact retired `UPS1` (`v1`) golden header vector (`ups1_live.header.bin`,
    /// byte 0 = `b'U'` = `0x55`) used to prove fail-closed Check 1 refusal and progressive
    /// peel-back parity with `UPProtocol.Spec.Transport.Iceoryx2`.
    const LEGACY_UPS1_HEADER_LE: [u8; HEADER_SIZE] = [
        0x55, 0x50, 0x53, 0x31, 0x01, 0x01, 0x02, 0x01, // "UPS1", ver=1, flags=1, enc=0x0102
        0x05, 0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, // meta=5, payload=6
        0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // frame_seq=7
        0xa2, 0x3f, 0x7d, 0xda, 0x72, 0x74, 0xb1, 0x02, // frame_crc64
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // reserved=0
    ];

    fn limits_align_8() -> RouteLimits {
        RouteLimits {
            max_metadata_len: 64,
            max_payload_len: 256,
            payload_alignment: 8,
        }
    }

    fn limits_align_16() -> RouteLimits {
        RouteLimits {
            max_metadata_len: 64,
            max_payload_len: 256,
            payload_alignment: 16,
        }
    }

    #[test]
    fn header_layout_invariants_and_type_name_hold() {
        assert_eq!(core::mem::size_of::<UProtocolShmHeader>(), HEADER_SIZE);
        assert_eq!(core::mem::align_of::<UProtocolShmHeader>(), HEADER_ALIGN);
        assert_eq!(core::mem::size_of::<WireShmHeader>(), HEADER_SIZE);
        assert_eq!(core::mem::align_of::<WireShmHeader>(), HEADER_ALIGN);
        assert_eq!(UP_SHM_VERSION, 0);
        assert_eq!(
            UP_SHM_HEADER_TYPE_NAME,
            "uprotocol.shm.UProtocolShmHeader.v0"
        );
        // SAFETY: `ZeroCopySend::type_name` returns the static `UP_SHM_HEADER_TYPE_NAME` literal
        // implemented on crate-private `WireShmHeader`.
        #[allow(unsafe_code)]
        let wire_name = unsafe { <WireShmHeader as ZeroCopySend>::type_name() };
        assert_eq!(wire_name, UP_SHM_HEADER_TYPE_NAME);
    }

    #[test]
    fn atomic_cell_miri_type_detail_and_layout_parity() -> Result<(), FrameError> {
        use iceoryx2::service::static_config::message_type_details::{TypeDetail, TypeVariant};

        assert_eq!(
            core::mem::size_of::<AtomicByte>(),
            core::mem::size_of::<u8>()
        );
        assert_eq!(
            core::mem::align_of::<AtomicByte>(),
            core::mem::align_of::<u8>()
        );
        assert_eq!(
            core::mem::size_of::<AtomicShmHeader>(),
            core::mem::size_of::<UProtocolShmHeader>()
        );
        assert_eq!(
            core::mem::align_of::<AtomicShmHeader>(),
            core::mem::align_of::<UProtocolShmHeader>()
        );
        assert_eq!(
            core::mem::size_of::<WireShmHeader>(),
            core::mem::size_of::<UProtocolShmHeader>()
        );
        assert_eq!(
            core::mem::align_of::<WireShmHeader>(),
            core::mem::align_of::<UProtocolShmHeader>()
        );

        // SAFETY: `ZeroCopySend::type_name` returns a static string literal for these types.
        #[allow(unsafe_code)]
        let (atomic_byte_name, atomic_hdr_name, wire_hdr_name) = unsafe {
            (
                <AtomicByte as ZeroCopySend>::type_name(),
                <AtomicShmHeader as ZeroCopySend>::type_name(),
                <WireShmHeader as ZeroCopySend>::type_name(),
            )
        };
        assert_eq!(atomic_byte_name, "u8");
        assert_eq!(atomic_hdr_name, wire_hdr_name);
        assert_eq!(
            TypeDetail::new::<AtomicByte>(TypeVariant::Dynamic),
            TypeDetail::new::<u8>(TypeVariant::Dynamic)
        );
        assert_eq!(
            TypeDetail::new::<AtomicShmHeader>(TypeVariant::FixedSize),
            TypeDetail::new::<WireShmHeader>(TypeVariant::FixedSize)
        );

        let sample_hdr = UProtocolShmHeader::new(37, 48, 96, 16);
        let raw = sample_hdr.to_native_bytes();
        let atomic_hdr = AtomicShmHeader {
            bytes: core::array::from_fn(|i| AtomicU8::new(raw.get(i).copied().unwrap_or(0))),
        };
        let snap = atomic_hdr.snapshot_bytes();
        assert_eq!(snap, raw);
        assert_eq!(UProtocolShmHeader::from_native_bytes(&snap)?, sample_hdr);
        Ok(())
    }

    #[test]
    fn golden_v0_contiguous_and_aligned_gap_vectors_match_native_le_layout(
    ) -> Result<(), FrameError> {
        // The two inlined `v0` golden vectors encode `u64` fields in little-endian native
        // processor byte order (`x86_64-unknown-linux-gnu`).
        #[cfg(target_endian = "little")]
        {
            let contig = UProtocolShmHeader::new(8, 8, 4, 8);
            assert_eq!(contig.to_native_bytes(), GOLDEN_V0_CONTIGUOUS_HEADER_LE);
            let (decoded_contig, contig_layout) = UProtocolShmHeader::validate_raw_frame(
                0x1000,
                &GOLDEN_V0_CONTIGUOUS_HEADER_LE,
                0x2000,
                12,
                &limits_align_8(),
            )?;
            assert_eq!(decoded_contig, contig);
            assert_eq!(
                contig_layout,
                ValidatedFrameLayout {
                    metadata_len: 8,
                    payload_offset: 8,
                    payload_len: 4,
                    alignment: 8,
                    payload_end: 12,
                }
            );

            let gap = UProtocolShmHeader::new(5, 16, 6, 16);
            assert_eq!(gap.to_native_bytes(), GOLDEN_V0_ALIGNED_GAP_HEADER_LE);
            let (decoded_gap, gap_layout) = UProtocolShmHeader::validate_raw_frame(
                0x1000,
                &GOLDEN_V0_ALIGNED_GAP_HEADER_LE,
                0x2000,
                22,
                &limits_align_16(),
            )?;
            assert_eq!(decoded_gap, gap);
            assert_eq!(
                gap_layout,
                ValidatedFrameLayout {
                    metadata_len: 5,
                    payload_offset: 16,
                    payload_len: 6,
                    alignment: 16,
                    payload_end: 22,
                }
            );

            // Unaligned region base compensated by gap + trailing tail bytes (`v0_base_gap_tail`:
            // base=0x2004, meta=3, offset=12, payload=4, align=16, tail=5 => slice_len=21).
            let base_gap = UProtocolShmHeader::new(3, 12, 4, 16);
            let base_gap_layout =
                base_gap.validate_mapped_layout(0x1000, 0x2004, 21, &limits_align_16())?;
            assert_eq!(
                base_gap_layout,
                ValidatedFrameLayout {
                    metadata_len: 3,
                    payload_offset: 12,
                    payload_len: 4,
                    alignment: 16,
                    payload_end: 16,
                }
            );
        }

        Ok(())
    }

    #[test]
    fn legacy_ups1_header_refused_at_check1_and_progressive_peelback_matches_lean() {
        let limits = limits_align_16();

        // Check 1: byte 0 is `0x55` ('U'), refused immediately before checking reserved or layout.
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(
                0x1000,
                &LEGACY_UPS1_HEADER_LE,
                0x2000,
                11,
                &limits
            ),
            Err(FrameError::UnsupportedVersion { actual: 0x55 })
        );

        // Progressive peel-back 1: zero byte 0 -> refused at Check 2 (non-zero reserved bytes 1..8).
        let mut peel1 = LEGACY_UPS1_HEADER_LE;
        if let Some(b0) = peel1.first_mut() {
            *b0 = 0;
        }
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(0x1000, &peel1, 0x2000, 11, &limits),
            Err(FrameError::NonZeroReserved {
                actual: [0x50, 0x53, 0x31, 0x01, 0x01, 0x02, 0x01]
            })
        );

        // Progressive peel-back 2: zero bytes 0..8 -> UPS1's `reserved=0` sits in v0's `alignment`
        // slot -> refused at Check 4 (`InvalidAlignment`).
        let mut peel2 = LEGACY_UPS1_HEADER_LE;
        if let Some(prefix) = peel2.get_mut(..8) {
            prefix.fill(0);
        }
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(0x1000, &peel2, 0x2000, 11, &limits),
            Err(FrameError::InvalidAlignment {
                actual: 0,
                min_alignment: 16,
            })
        );

        // Progressive peel-back 3 (64-bit LE): patch alignment=16 -> UPS1 packs payload_len=6
        // in the upper 32 bits of v0's metadata_len word -> `offset (7) < metadata (0x6_0000_0005)`
        // -> refused at Check 5 (`PayloadOverlapsMetadata`).
        #[cfg(all(target_pointer_width = "64", target_endian = "little"))]
        {
            let mut peel3 = peel2;
            if let Some(align_slot) = peel3.get_mut(32..40) {
                align_slot.copy_from_slice(&16u64.to_ne_bytes());
            }
            assert_eq!(
                UProtocolShmHeader::validate_raw_frame(0x1000, &peel3, 0x2000, 11, &limits),
                Err(FrameError::PayloadOverlapsMetadata {
                    metadata_len: 0x0000_0006_0000_0005,
                    payload_offset: 7,
                })
            );
        }
    }

    #[test]
    fn ordered_seven_checks_and_precedence_match_lean() -> Result<(), FrameError> {
        let limits = limits_align_16();
        let valid = UProtocolShmHeader::new(5, 16, 6, 16);
        let valid_bytes = valid.to_native_bytes();
        assert!(valid.validate_layout(22, &limits).is_ok());
        assert!(valid
            .validate_mapped_layout(0x1000, 0x2000, 22, &limits)
            .is_ok());

        // Check 0: header storage length, null/unaligned/overflowing header_base.
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(
                0x1000,
                valid_bytes.get(..39).unwrap_or(&[]),
                0x2000,
                22,
                &limits
            ),
            Err(FrameError::InvalidHeaderStorage)
        );
        assert_eq!(
            valid.validate_mapped_layout(0, 0x2000, 22, &limits),
            Err(FrameError::InvalidHeaderStorage)
        );
        assert_eq!(
            valid.validate_mapped_layout(0x1004, 0x2000, 22, &limits),
            Err(FrameError::InvalidHeaderStorage)
        );
        assert_eq!(
            valid.validate_mapped_layout(usize::MAX - 31, 0x2000, 22, &limits),
            Err(FrameError::InvalidHeaderStorage)
        );

        // Check 1: bad version.
        let mut bad_ver = valid;
        bad_ver.version = 1;
        assert_eq!(
            bad_ver.validate_layout(22, &limits),
            Err(FrameError::UnsupportedVersion { actual: 1 })
        );

        // Check 2: any of the 7 reserved bytes non-zero.
        for idx in 0..7 {
            let mut bad_res = valid;
            if let Some(slot) = bad_res.reserved.get_mut(idx) {
                *slot = if idx == 6 { 0x80 } else { 0x01 };
            }
            assert_eq!(
                bad_res.validate_layout(22, &limits),
                Err(FrameError::NonZeroReserved {
                    actual: bad_res.reserved
                })
            );
        }

        // Check 3: width / single-object cap exceeded (`payload_offset = 1 << 63` > `isize::MAX`)
        // or incoherent route limits.
        let mut bad_width = valid;
        bad_width.payload_offset = u64::try_from(OBJECT_MAX)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        assert_eq!(
            bad_width.validate_layout(22, &limits),
            Err(FrameError::WidthExceeded)
        );
        let mut sum_overflow = valid;
        sum_overflow.payload_offset = u64::try_from(OBJECT_MAX).unwrap_or(u64::MAX);
        sum_overflow.payload_len = 1;
        assert_eq!(
            sum_overflow.validate_layout(22, &limits),
            Err(FrameError::WidthExceeded)
        );
        let incoherent_limits = RouteLimits {
            max_metadata_len: 64,
            max_payload_len: 256,
            payload_alignment: 0,
        };
        assert_eq!(
            valid.validate_layout(22, &incoherent_limits),
            Err(FrameError::WidthExceeded)
        );

        // Check 4: alignment zero, non-power-of-two, or below route minimum.
        for bad_align in [0u64, 12u64, 8u64] {
            let mut bad = valid;
            bad.alignment = bad_align;
            assert_eq!(
                bad.validate_layout(22, &limits),
                Err(FrameError::InvalidAlignment {
                    actual: bad_align,
                    min_alignment: 16,
                })
            );
        }

        // Check 5: payload overlaps metadata (`payload_offset < metadata_len`).
        let mut overlap = valid;
        overlap.payload_offset = 4;
        assert_eq!(
            overlap.validate_layout(22, &limits),
            Err(FrameError::PayloadOverlapsMetadata {
                metadata_len: 5,
                payload_offset: 4,
            })
        );

        // Check 6: empty metadata, metadata/payload exceeds max, slice exceeds max, extent exceeds
        // slice, address wrap.
        let mut empty_meta = valid;
        empty_meta.metadata_len = 0;
        assert_eq!(
            empty_meta.validate_layout(22, &limits),
            Err(FrameError::EmptyMetadata)
        );

        let mut big_meta = UProtocolShmHeader::new(65, 80, 6, 16);
        assert_eq!(
            big_meta.validate_layout(86, &limits),
            Err(FrameError::MetadataExceedsMax {
                metadata_len: 65,
                max_metadata_len: 64,
            })
        );
        big_meta.metadata_len = 5;
        big_meta.payload_len = 257;
        assert_eq!(
            big_meta.validate_layout(335, &limits),
            Err(FrameError::PayloadExceedsMax {
                payload_len: 257,
                max_payload_len: 256,
            })
        );

        assert!(valid.validate_layout(335, &limits).is_ok());
        assert_eq!(
            valid.validate_layout(336, &limits),
            Err(FrameError::SliceExceedsRouteMax {
                slice_len: 336,
                max_frame_bytes: 335,
            })
        );
        assert_eq!(
            valid.validate_layout(21, &limits),
            Err(FrameError::ExtentExceedsSlice {
                payload_end: 22,
                slice_len: 21,
            })
        );
        assert_eq!(
            valid.validate_mapped_layout(0x1000, usize::MAX - 10, 22, &limits),
            Err(FrameError::AddressOverflow)
        );

        // Check 7: null base or misaligned mapped payload address / offset.
        assert_eq!(
            valid.validate_mapped_layout(0x1000, 0, 22, &limits),
            Err(FrameError::MisalignedPayload {
                region_base: 0,
                payload_offset: 16,
                alignment: 16,
            })
        );
        assert_eq!(
            valid.validate_mapped_layout(0x1000, 0x2008, 22, &limits),
            Err(FrameError::MisalignedPayload {
                region_base: 0x2008,
                payload_offset: 16,
                alignment: 16,
            })
        );
        let mut misaligned_offset = valid;
        misaligned_offset.payload_offset = 12;
        assert_eq!(
            misaligned_offset.validate_layout(22, &limits),
            Err(FrameError::MisalignedPayload {
                region_base: 0,
                payload_offset: 12,
                alignment: 16,
            })
        );

        // Precedence: Check 1 beats Check 5; Check 2 beats Check 4; Check 6 beats Check 7.
        let mut prec_1_vs_5 = valid;
        prec_1_vs_5.version = 0x55;
        prec_1_vs_5.payload_offset = 4;
        assert_eq!(
            prec_1_vs_5.validate_layout(22, &limits),
            Err(FrameError::UnsupportedVersion { actual: 0x55 })
        );

        let mut prec_2_vs_4 = valid;
        prec_2_vs_4.reserved = [0, 0, 0, 0, 0, 0, 1];
        prec_2_vs_4.alignment = 0;
        assert_eq!(
            prec_2_vs_4.validate_layout(22, &limits),
            Err(FrameError::NonZeroReserved {
                actual: [0, 0, 0, 0, 0, 0, 1]
            })
        );

        let mut prec_6_vs_7 = valid;
        prec_6_vs_7.payload_offset = 12;
        prec_6_vs_7.payload_len = 11; // 12 + 11 = 23 > slice_len 22
        assert_eq!(
            prec_6_vs_7.validate_layout(22, &limits),
            Err(FrameError::ExtentExceedsSlice {
                payload_end: 23,
                slice_len: 22,
            })
        );

        // Tail bytes (`slice_len > payload_end`) are permitted and ignored.
        let layout_with_tail = valid.validate_layout(40, &limits)?;
        assert_eq!(layout_with_tail.payload_end, 22);

        Ok(())
    }

    #[test]
    fn profile_enclosing_ceiling_matches_lean_m_plus_p_plus_a_minus_1() -> Result<(), FrameError> {
        // Route (M=5, P=6, A=16) -> Lean `profileLimits` ceiling = 5 + 6 + 16 - 1 = 26.
        let limits_small = RouteLimits {
            max_metadata_len: 5,
            max_payload_len: 6,
            payload_alignment: 16,
        };
        assert_eq!(limits_small.max_frame_bytes_checked(), Some(26));

        // Aligned base (0x2000), offset=16, payload=6, tail=4 => slice_len=26 accepted; 27 rejected.
        let hdr_16 = UProtocolShmHeader::new(5, 16, 6, 16);
        let layout_16 = hdr_16.validate_mapped_layout(0x1000, 0x2000, 26, &limits_small)?;
        assert_eq!(
            layout_16,
            ValidatedFrameLayout {
                metadata_len: 5,
                payload_offset: 16,
                payload_len: 6,
                alignment: 16,
                payload_end: 22,
            }
        );
        assert!(hdr_16.validate_layout(26, &limits_small).is_ok());
        assert_eq!(
            hdr_16.validate_mapped_layout(0x1000, 0x2000, 27, &limits_small),
            Err(FrameError::SliceExceedsRouteMax {
                slice_len: 27,
                max_frame_bytes: 26,
            })
        );
        assert_eq!(
            hdr_16.validate_layout(27, &limits_small),
            Err(FrameError::SliceExceedsRouteMax {
                slice_len: 27,
                max_frame_bytes: 26,
            })
        );

        // Worst-case unaligned base (0x200C + 20 == 0x2020, 16-aligned), gap=15 (A - 1),
        // offset=20, payload=6 => slice_len=26 accepted; 27 rejected.
        let hdr_20 = UProtocolShmHeader::new(5, 20, 6, 16);
        let layout_20 = hdr_20.validate_mapped_layout(0x1000, 0x200C, 26, &limits_small)?;
        assert_eq!(
            layout_20,
            ValidatedFrameLayout {
                metadata_len: 5,
                payload_offset: 20,
                payload_len: 6,
                alignment: 16,
                payload_end: 26,
            }
        );
        assert_eq!(
            hdr_20.validate_mapped_layout(0x1000, 0x200C, 27, &limits_small),
            Err(FrameError::SliceExceedsRouteMax {
                slice_len: 27,
                max_frame_bytes: 26,
            })
        );

        // Route (M=64, P=256, A=16) -> Lean `profileLimits` ceiling = 64 + 256 + 16 - 1 = 335.
        let limits_large = limits_align_16();
        assert_eq!(limits_large.max_frame_bytes_checked(), Some(335));

        // Aligned base (0x2000), meta=64, offset=64, payload=256, tail=15 => slice_len=335 accepted;
        // slice_len=336 rejected.
        let hdr_64 = UProtocolShmHeader::new(64, 64, 256, 16);
        let layout_64 = hdr_64.validate_mapped_layout(0x1000, 0x2000, 335, &limits_large)?;
        assert_eq!(layout_64.payload_end, 320);
        assert!(hdr_64.validate_layout(335, &limits_large).is_ok());
        assert_eq!(
            hdr_64.validate_layout(336, &limits_large),
            Err(FrameError::SliceExceedsRouteMax {
                slice_len: 336,
                max_frame_bytes: 335,
            })
        );

        // Worst-case unaligned base (0x2001 + 79 == 0x2050, 16-aligned), gap=15 (A - 1),
        // offset=79, payload=256 => slice_len=335 accepted; 336 rejected.
        let hdr_79 = UProtocolShmHeader::new(64, 79, 256, 16);
        let layout_79 = hdr_79.validate_mapped_layout(0x1000, 0x2001, 335, &limits_large)?;
        assert_eq!(
            layout_79,
            ValidatedFrameLayout {
                metadata_len: 64,
                payload_offset: 79,
                payload_len: 256,
                alignment: 16,
                payload_end: 335,
            }
        );
        assert_eq!(
            hdr_79.validate_mapped_layout(0x1000, 0x2001, 336, &limits_large),
            Err(FrameError::SliceExceedsRouteMax {
                slice_len: 336,
                max_frame_bytes: 335,
            })
        );

        // Zero max_metadata_len is incoherent under mandatory `v0` profile limits.
        let zero_meta_limits = RouteLimits {
            max_metadata_len: 0,
            max_payload_len: 256,
            payload_alignment: 16,
        };
        assert_eq!(zero_meta_limits.max_frame_bytes_checked(), None);
        assert_eq!(
            hdr_16.validate_layout(22, &zero_meta_limits),
            Err(FrameError::WidthExceeded)
        );

        Ok(())
    }

    #[test]
    fn post_check7_mapped_bounds_and_disjointness_checks() -> Result<(), FrameError> {
        let limits = limits_align_16();
        let valid = UProtocolShmHeader::new(5, 16, 6, 16);
        let valid_bytes = valid.to_native_bytes();

        // Check 0 stays at `HEADER_SIZE - 1`: `usize::MAX - 39` is 8-aligned and passes Check 0,
        // so a bad version fails at Check 1 (`UnsupportedVersion`) rather than Check 0.
        let mut bad_ver = valid;
        bad_ver.version = 1;
        let bad_ver_bytes = bad_ver.to_native_bytes();
        assert_eq!(
            bad_ver.validate_mapped_layout(usize::MAX - 39, 0x2000, 22, &limits),
            Err(FrameError::UnsupportedVersion { actual: 1 })
        );
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(
                usize::MAX - 39,
                &bad_ver_bytes,
                0x2000,
                22,
                &limits
            ),
            Err(FrameError::UnsupportedVersion { actual: 1 })
        );

        // `usize::MAX - 39` with a valid header passes Checks 0..7 and is rejected post-Check-7
        // because `header_base + 40` overflows `usize`.
        assert_eq!(
            valid.validate_mapped_layout(usize::MAX - 39, 0x2000, 22, &limits),
            Err(FrameError::AddressOverflow)
        );
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(
                usize::MAX - 39,
                &valid_bytes,
                0x2000,
                22,
                &limits
            ),
            Err(FrameError::AddressOverflow)
        );

        // `usize::MAX - 47` is the largest 8-aligned address with `header_base + 40 <= usize::MAX`
        // and is accepted.
        let accepted_max_47 = valid.validate_mapped_layout(usize::MAX - 47, 0x2000, 22, &limits)?;
        assert_eq!(accepted_max_47.payload_end, 22);
        let (raw_hdr_47, raw_layout_47) = UProtocolShmHeader::validate_raw_frame(
            usize::MAX - 47,
            &valid_bytes,
            0x2000,
            22,
            &limits,
        )?;
        assert_eq!(raw_hdr_47, valid);
        assert_eq!(raw_layout_47, accepted_max_47);

        // Tail wrap WITH payload: `region_base = usize::MAX - 31` is 16-aligned; `payload_end = 22`
        // passes Check 6b/7, `slice_len = 31` fits (`MAX`), `slice_len = 32` wraps post-Check-7.
        let tail_base = usize::MAX - 31;
        assert!(valid
            .validate_mapped_layout(0x1000, tail_base, 31, &limits)
            .is_ok());
        assert!(UProtocolShmHeader::validate_raw_frame(
            0x1000,
            &valid_bytes,
            tail_base,
            31,
            &limits
        )
        .is_ok());
        assert_eq!(
            valid.validate_mapped_layout(0x1000, tail_base, 32, &limits),
            Err(FrameError::AddressOverflow)
        );
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(0x1000, &valid_bytes, tail_base, 32, &limits),
            Err(FrameError::AddressOverflow)
        );

        // Tail wrap WITHOUT payload (`payload_len = 0`): `payload_end = 16` passes Check 6b/7,
        // `slice_len = 31` fits (`MAX`), `slice_len = 32` wraps post-Check-7.
        let no_payload = UProtocolShmHeader::new(5, 16, 0, 16);
        let no_payload_bytes = no_payload.to_native_bytes();
        assert!(no_payload
            .validate_mapped_layout(0x1000, tail_base, 31, &limits)
            .is_ok());
        assert!(UProtocolShmHeader::validate_raw_frame(
            0x1000,
            &no_payload_bytes,
            tail_base,
            31,
            &limits
        )
        .is_ok());
        assert_eq!(
            no_payload.validate_mapped_layout(0x1000, tail_base, 32, &limits),
            Err(FrameError::AddressOverflow)
        );
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(
                0x1000,
                &no_payload_bytes,
                tail_base,
                32,
                &limits
            ),
            Err(FrameError::AddressOverflow)
        );

        // Side 1 (header before region): `[0x2000, 0x2028)` touching `[0x2028, 0x2036)` accepted;
        // 1-byte overlap `[0x2027, 0x2036)` rejected with `AddressOverflow` after Check 7 passes.
        let touch_after_hdr = UProtocolShmHeader::new(5, 8, 6, 16);
        let touch_after_bytes = touch_after_hdr.to_native_bytes();
        assert!(touch_after_hdr
            .validate_mapped_layout(0x2000, 0x2028, 14, &limits)
            .is_ok());
        assert!(UProtocolShmHeader::validate_raw_frame(
            0x2000,
            &touch_after_bytes,
            0x2028,
            14,
            &limits
        )
        .is_ok());

        let overlap_after_hdr = UProtocolShmHeader::new(5, 9, 6, 16);
        let overlap_after_bytes = overlap_after_hdr.to_native_bytes();
        assert_eq!(
            overlap_after_hdr.validate_mapped_layout(0x2000, 0x2027, 15, &limits),
            Err(FrameError::AddressOverflow)
        );
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(
                0x2000,
                &overlap_after_bytes,
                0x2027,
                15,
                &limits
            ),
            Err(FrameError::AddressOverflow)
        );

        // Side 2 (region before header): `[0x2020, 0x2040)` touching `[0x2040, 0x2068)` accepted
        // (both exact payload and tail-extended); 1-byte overlap rejected on both tail and payload.
        let touch_before_exact = UProtocolShmHeader::new(8, 16, 16, 16);
        let touch_before_exact_bytes = touch_before_exact.to_native_bytes();
        assert!(touch_before_exact
            .validate_mapped_layout(0x2040, 0x2020, 32, &limits)
            .is_ok());
        assert!(UProtocolShmHeader::validate_raw_frame(
            0x2040,
            &touch_before_exact_bytes,
            0x2020,
            32,
            &limits
        )
        .is_ok());
        assert!(valid
            .validate_mapped_layout(0x2040, 0x2020, 32, &limits)
            .is_ok());

        // 1-byte overlap via tail byte (`[0x2020, 0x2041)` vs `[0x2040, 0x2068)`).
        assert_eq!(
            valid.validate_mapped_layout(0x2040, 0x2020, 33, &limits),
            Err(FrameError::AddressOverflow)
        );
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(0x2040, &valid_bytes, 0x2020, 33, &limits),
            Err(FrameError::AddressOverflow)
        );

        // 1-byte overlap via payload byte (`[0x2021, 0x2041)` with 16-aligned payload at `0x2030`).
        let overlap_before_payload = UProtocolShmHeader::new(5, 15, 16, 16);
        let overlap_before_payload_bytes = overlap_before_payload.to_native_bytes();
        assert_eq!(
            overlap_before_payload.validate_mapped_layout(0x2040, 0x2021, 32, &limits),
            Err(FrameError::AddressOverflow)
        );
        assert_eq!(
            UProtocolShmHeader::validate_raw_frame(
                0x2040,
                &overlap_before_payload_bytes,
                0x2021,
                32,
                &limits
            ),
            Err(FrameError::AddressOverflow)
        );

        Ok(())
    }
}
