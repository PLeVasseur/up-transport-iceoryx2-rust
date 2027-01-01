// SPDX-License-Identifier: Apache-2.0
//! Typed error definitions for `up-transport-iceoryx2`.
//!
//! No `iceoryx2` error types are re-exported across this crate's public API boundary.

use core::fmt;

/// Validation failures detected on a received shared-memory frame before exposing bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// Header magic bytes do not match [`crate::UP_SHM_MAGIC`].
    InvalidMagic {
        /// Observed magic bytes from the received header.
        actual: [u8; 4],
    },
    /// Header layout version does not match [`crate::UP_SHM_VERSION`].
    UnsupportedVersion {
        /// Observed version byte.
        actual: u8,
    },
    /// Unknown flag bits were set in the header flags field.
    InvalidFlags {
        /// Observed flags byte.
        actual: u8,
    },
    /// Reserved bytes in the header were non-zero.
    NonZeroReserved {
        /// Observed reserved field value.
        actual: u64,
    },
    /// Middleware element count does not fit into `usize`.
    SliceLengthUnrepresentable {
        /// Raw element count reported by the transport header.
        raw_elements: u64,
    },
    /// Middleware slice length exceeds the receiving route's maximum frame size.
    SliceExceedsRouteMax {
        /// Reported slice length in bytes.
        slice_len: usize,
        /// Route maximum frame length in bytes.
        max_frame_bytes: usize,
    },
    /// Header metadata length exceeds the receiving route's metadata limit.
    MetadataExceedsMax {
        /// Header metadata length in bytes.
        metadata_len: usize,
        /// Route maximum metadata length in bytes.
        max_metadata_len: usize,
    },
    /// Header payload length exceeds the receiving route's payload limit.
    PayloadExceedsMax {
        /// Header payload length in bytes.
        payload_len: usize,
        /// Route maximum payload length in bytes.
        max_payload_len: usize,
    },
    /// Adding `metadata_len` and `payload_len` overflowed `usize`.
    LengthOverflow,
    /// `metadata_len + payload_len` does not equal the received byte slice length.
    LengthMismatch {
        /// Sum of header metadata and payload lengths.
        declared_total: usize,
        /// Actual byte slice length reported by the transport.
        slice_len: usize,
    },
    /// CRC-64/XZ over the header and byte region does not match `frame_crc64`.
    ChecksumMismatch {
        /// Checksum recorded in the received header.
        expected: u64,
        /// Checksum computed over the received header and bytes.
        actual: u64,
    },
    /// `FLAG_CRC64_XZ` was clear, yet `frame_crc64` was non-zero.
    UnexpectedChecksum {
        /// Non-zero checksum value observed when checksum flag was unset.
        actual: u64,
    },
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidMagic { actual } => {
                write!(f, "invalid SHM header magic: {actual:02x?}")
            }
            Self::UnsupportedVersion { actual } => {
                write!(f, "unsupported SHM header version: {actual}")
            }
            Self::InvalidFlags { actual } => {
                write!(f, "invalid SHM header flags: 0x{actual:02x}")
            }
            Self::NonZeroReserved { actual } => {
                write!(f, "non-zero SHM header reserved field: 0x{actual:016x}")
            }
            Self::SliceLengthUnrepresentable { raw_elements } => {
                write!(
                    f,
                    "SHM slice element count unrepresentable as usize: {raw_elements}"
                )
            }
            Self::SliceExceedsRouteMax {
                slice_len,
                max_frame_bytes,
            } => write!(
                f,
                "SHM slice length {slice_len} exceeds route maximum {max_frame_bytes}"
            ),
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
            Self::LengthOverflow => write!(f, "SHM metadata_len + payload_len overflow"),
            Self::LengthMismatch {
                declared_total,
                slice_len,
            } => write!(
                f,
                "SHM header total length {declared_total} does not match slice length {slice_len}"
            ),
            Self::ChecksumMismatch { expected, actual } => write!(
                f,
                "SHM frame CRC-64/XZ mismatch: header=0x{expected:016x}, computed=0x{actual:016x}"
            ),
            Self::UnexpectedChecksum { actual } => write!(
                f,
                "SHM header carried non-zero frame_crc64 0x{actual:016x} without CRC flag"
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
    /// Adding transmit metadata and payload lengths overflowed.
    LengthOverflow,
    /// Frame sequence counter reached `u64::MAX` and cannot wrap.
    SequenceExhausted,
    /// Loaning a shared-memory slice from the publisher failed.
    LoanFailed,
    /// Sending a loaned sample through iceoryx2 failed.
    SendFailed,
    /// Receiving a sample from iceoryx2 failed.
    ReceiveFailed,
    /// A received sample failed header or integrity validation.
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
            Self::SequenceExhausted => write!(f, "frame sequence counter exhausted"),
            Self::LoanFailed => write!(f, "failed to loan iceoryx2 shared-memory slice"),
            Self::SendFailed => write!(f, "failed to send loaned iceoryx2 sample"),
            Self::ReceiveFailed => write!(f, "failed to receive sample from iceoryx2 subscriber"),
            Self::InvalidFrame(err) => write!(f, "invalid received SHM frame: {err}"),
        }
    }
}

impl core::error::Error for TransportError {}
