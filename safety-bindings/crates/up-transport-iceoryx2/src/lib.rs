// SPDX-License-Identifier: Apache-2.0
//! Eclipse uProtocol safety-bindings shared-memory transport over exact-pinned
//! `iceoryx2 = "=0.11.0"` (`default-features = false`).
//!
//! # Standing Disclosures
//!
//! - `PRODUCTION = NO-GO`
//! - `SILICON_QUALIFICATION = NO-GO`
//! - `ASIL-B = NO-GO`
//! - `QEMU_EMULATED_ONLY`
//! - `PRODUCT_QUALIFICATION_PASS = false`
//! - `UNPROVED_IN_AENEAS`
//!
//! # Safety-Crate Boundary and AoU/SEooC Summary
//!
//! - This library crate is `#![no_std]` (Edition 2021, MSRV 1.89) and never re-exports
//!   any `iceoryx2` types or traits in its public API.
//! - `iceoryx2 0.11.0` internally uses `extern crate alloc;` and Linux POSIX bindings
//!   (`iceoryx2-pal-posix` via `libc`).
//! - `iceoryx2::service::ipc::Service` ports and samples are single-threaded (`!Send`, `!Sync`)
//!   and must remain confined to one worker thread.
//! - Dropping a [`ReceivedSample`] invokes stock `iceoryx2::sample::Sample::drop`; returning from
//!   `Drop` does not establish physical return-queue completion or independent return guarantees.
//! - [`UProtocolShmHeader::frame_crc64`] provides CRC-64/XZ framing corruption detection only;
//!   it does not provide sender authentication, confidentiality, or AUTOSAR E2E qualification.

#![no_std]
#![deny(unsafe_code)]

pub mod crc;
pub mod error;
pub mod header;
pub mod transport;

pub use crc::{crc64_xz, Crc64Xz};
pub use error::{FrameError, TransportError};
pub use header::{
    compute_frame_crc64, UProtocolShmHeader, ValidatedFrameLayout, FLAG_CRC64_XZ, HEADER_ALIGN,
    HEADER_SIZE, KNOWN_FLAGS_MASK, UP_SHM_MAGIC, UP_SHM_VERSION,
};
pub use transport::{
    Iceoryx2ShmPublisher, Iceoryx2ShmSubscriber, LoanedFrame, PublishReceipt, ReceivedSample,
    RouteLimits, ShmServiceConfig,
};
