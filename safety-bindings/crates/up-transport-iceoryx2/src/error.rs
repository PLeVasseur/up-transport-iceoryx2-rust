// SPDX-License-Identifier: Apache-2.0
//! Typed error definitions for `up-transport-iceoryx2`.
//!
//! No `iceoryx2` error types are re-exported across this crate's public API boundary.

use core::fmt;

/// Validation failures detected on a received shared-memory frame before exposing bytes.
///
/// Variants correspond directly to the ordered validation stages of
/// `UPProtocol.Spec.Transport.Iceoryx2` (`v0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// Check 0: header storage length is not 40 bytes, or `header_base` is null, unaligned
    /// (not 8-byte aligned), or overflows the addressable range.
    InvalidHeaderStorage,
    /// Check 1: header version byte (byte 0) does not equal [`crate::UP_SHM_VERSION`] (`0`).
    UnsupportedVersion {
        /// Observed version byte at offset 0 of the header.
        actual: u8,
    },
    /// Check 2: one or more reserved bytes (bytes `1..8`) were non-zero.
    NonZeroReserved {
        /// Observed 7-byte reserved field at offsets `1..8`.
        actual: [u8; 7],
    },
    /// Check 3: route limits are incoherent or a header field (`metadata_len`, `payload_offset`,
    /// `payload_len`, `payload_offset + payload_len`, or `alignment`) exceeds target width,
    /// single-object (`isize::MAX`), or implementation alignment ceilings.
    WidthExceeded,
    /// Check 4: declared `alignment` is zero, not a power of two, or smaller than the route's
    /// required minimum payload alignment.
    InvalidAlignment {
        /// Declared alignment field in the received header.
        actual: u64,
        /// Minimum power-of-two alignment required by the receiving route.
        min_alignment: usize,
    },
    /// Check 5: declared `payload_offset` is less than `metadata_len` (payload overlaps metadata).
    PayloadOverlapsMetadata {
        /// Header metadata length in bytes.
        metadata_len: usize,
        /// Header payload start offset in bytes.
        payload_offset: usize,
    },
    /// Check 6: middleware element count does not fit into `usize`.
    SliceLengthUnrepresentable {
        /// Raw element count reported by the iceoryx2 payload header.
        raw_elements: u64,
    },
    /// Check 6: header declared `metadata_len == 0` on a route requiring non-empty metadata.
    EmptyMetadata,
    /// Check 6: header metadata length exceeds the receiving route's metadata limit.
    MetadataExceedsMax {
        /// Header metadata length in bytes.
        metadata_len: usize,
        /// Route maximum metadata length in bytes.
        max_metadata_len: usize,
    },
    /// Check 6: header payload length exceeds the receiving route's payload limit.
    PayloadExceedsMax {
        /// Header payload length in bytes.
        payload_len: usize,
        /// Route maximum payload length in bytes.
        max_payload_len: usize,
    },
    /// Check 6: middleware slice length exceeds the receiving route's maximum frame size.
    SliceExceedsRouteMax {
        /// Reported slice length in bytes.
        slice_len: usize,
        /// Route maximum frame length in bytes.
        max_frame_bytes: usize,
    },
    /// Check 6: `payload_offset + payload_len` exceeds the actual received sample payload length.
    ExtentExceedsSlice {
        /// Checked `payload_offset + payload_len` byte end offset.
        payload_end: usize,
        /// Actual byte slice length reported by the transport.
        slice_len: usize,
    },
    /// Check 6: `region_base + payload_offset + payload_len` overflowed the target address space.
    AddressOverflow,
    /// Check 7: `region_base` is null, `region_base + payload_offset` is null, or
    /// `(region_base + payload_offset) % alignment != 0`.
    MisalignedPayload {
        /// Mapped start address of byte 0 of the sample byte region (`0` when unmapped).
        region_base: usize,
        /// Header payload offset in bytes.
        payload_offset: usize,
        /// Validated power-of-two alignment in bytes.
        alignment: usize,
    },
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHeaderStorage => {
                write!(f, "invalid SHM header storage length or alignment")
            }
            Self::UnsupportedVersion { actual } => {
                write!(f, "unsupported SHM header version: 0x{actual:02x}")
            }
            Self::NonZeroReserved { actual } => {
                write!(f, "non-zero SHM header reserved bytes: {actual:02x?}")
            }
            Self::WidthExceeded => {
                write!(f, "SHM header field or route limit exceeds target width")
            }
            Self::InvalidAlignment {
                actual,
                min_alignment,
            } => write!(
                f,
                "invalid SHM payload alignment {actual} (route minimum {min_alignment})"
            ),
            Self::PayloadOverlapsMetadata {
                metadata_len,
                payload_offset,
            } => write!(
                f,
                "SHM payload offset {payload_offset} overlaps metadata length {metadata_len}"
            ),
            Self::SliceLengthUnrepresentable { raw_elements } => write!(
                f,
                "SHM slice element count unrepresentable as usize: {raw_elements}"
            ),
            Self::EmptyMetadata => write!(f, "SHM header metadata_len must be greater than zero"),
            Self::MetadataExceedsMax {
                metadata_len,
                max_metadata_len,
            } => write!(
                f,
                "SHM metadata length {metadata_len} exceeds route maximum {max_metadata_len}"
            ),
            Self::PayloadExceedsMax {
                payload_len,
                max_payload_len,
            } => write!(
                f,
                "SHM payload length {payload_len} exceeds route maximum {max_payload_len}"
            ),
            Self::SliceExceedsRouteMax {
                slice_len,
                max_frame_bytes,
            } => write!(
                f,
                "SHM slice length {slice_len} exceeds route maximum {max_frame_bytes}"
            ),
            Self::ExtentExceedsSlice {
                payload_end,
                slice_len,
            } => write!(
                f,
                "SHM payload end {payload_end} exceeds received slice length {slice_len}"
            ),
            Self::AddressOverflow => write!(f, "SHM mapped frame end address overflow"),
            Self::MisalignedPayload {
                region_base,
                payload_offset,
                alignment,
            } => write!(
                f,
                "SHM payload address (base=0x{region_base:x}, offset={payload_offset}) not aligned to {alignment}"
            ),
        }
    }
}

impl core::error::Error for FrameError {}

/// Errors returned by `Iceoryx2ShmPublisher` and `Iceoryx2ShmSubscriber` operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportError {
    /// Service or route configuration violated a static constraint.
    InvalidConfig(&'static str),
    /// Service name could not be represented as a valid iceoryx2 `ServiceName`.
    InvalidServiceName,
    /// Optional root path could not be represented as a valid iceoryx2 `Path`.
    InvalidRootPath,
    /// Creating the underlying iceoryx2 IPC node failed.
    NodeCreateFailed,
    /// Opening or creating the publish-subscribe IPC service failed.
    ServiceOpenOrCreateFailed,
    /// Creating the publisher port failed.
    PublisherCreateFailed,
    /// Creating the subscriber port failed.
    SubscriberCreateFailed,
    /// Explicit connection update failed.
    ConnectionUpdateFailed,
    /// Transmit metadata length was zero (`v0` requires non-empty metadata).
    EmptyMetadata,
    /// Transmit metadata length exceeded the route limit.
    MetadataExceedsMax {
        /// Requested metadata length in bytes.
        metadata_len: usize,
        /// Route maximum metadata length in bytes.
        max_metadata_len: usize,
    },
    /// Transmit payload length exceeded the route limit.
    PayloadExceedsMax {
        /// Requested payload length in bytes.
        payload_len: usize,
        /// Route maximum payload length in bytes.
        max_payload_len: usize,
    },
    /// Computing aligned offset or transmit byte-region length overflowed.
    LengthOverflow,
    /// Sender-local monotonic frame sequence counter reached `u64::MAX` and cannot wrap.
    SequenceExhausted,
    /// Loaning a shared-memory slice from the publisher failed.
    LoanFailed,
    /// Sending a loaned sample through iceoryx2 failed.
    SendFailed,
    /// Receiving a sample from iceoryx2 failed.
    ReceiveFailed,
    /// A frame failed `v0` header or layout validation.
    InvalidFrame(FrameError),
}

impl From<FrameError> for TransportError {
    fn from(value: FrameError) -> Self {
        Self::InvalidFrame(value)
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(reason) => write!(f, "invalid SHM service config: {reason}"),
            Self::InvalidServiceName => write!(f, "invalid iceoryx2 service name"),
            Self::InvalidRootPath => write!(f, "invalid iceoryx2 root path"),
            Self::NodeCreateFailed => write!(f, "failed to create iceoryx2 IPC node"),
            Self::ServiceOpenOrCreateFailed => {
                write!(
                    f,
                    "failed to open or create iceoryx2 publish-subscribe service"
                )
            }
            Self::PublisherCreateFailed => write!(f, "failed to create iceoryx2 publisher port"),
            Self::SubscriberCreateFailed => write!(f, "failed to create iceoryx2 subscriber port"),
            Self::ConnectionUpdateFailed => write!(f, "failed to update iceoryx2 port connections"),
            Self::EmptyMetadata => {
                write!(f, "transmit metadata length must be greater than zero")
            }
            Self::MetadataExceedsMax {
                metadata_len,
                max_metadata_len,
            } => write!(
                f,
                "transmit metadata length {metadata_len} exceeds max {max_metadata_len}"
            ),
            Self::PayloadExceedsMax {
                payload_len,
                max_payload_len,
            } => write!(
                f,
                "transmit payload length {payload_len} exceeds max {max_payload_len}"
            ),
            Self::LengthOverflow => write!(f, "transmit frame length overflow"),
            Self::SequenceExhausted => write!(f, "sender-local frame sequence counter exhausted"),
            Self::LoanFailed => write!(f, "failed to loan iceoryx2 shared-memory slice"),
            Self::SendFailed => write!(f, "failed to send loaned iceoryx2 sample"),
            Self::ReceiveFailed => write!(f, "failed to receive sample from iceoryx2 subscriber"),
            Self::InvalidFrame(err) => write!(f, "invalid SHM frame: {err}"),
        }
    }
}

impl core::error::Error for TransportError {}
