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
//! - [`UProtocolShmHeader`] implements the `v0` 40-byte native header layout
//!   (`#[type_name("uprotocol.shm.UProtocolShmHeader.v0")]`) with no in-hop CRC, no encoding ID,
//!   and no wire sequence counter. Accepted residual: random in-hop corruption of Plain payloads
//!   or non-source outer metadata is not detected by this SHM binding; protected routes rely on
//!   E2E Profile 1 CRC-64/XZ over the E2E header and payload, payload encoding lives in wire
//!   metadata, and sender-local monotonic telemetry stays local to [`Iceoryx2ShmPublisher`].

#![no_std]
#![deny(unsafe_code)]

pub mod error;
pub mod header;
pub mod transport;

pub use error::{FrameError, TransportError};
pub use header::{
    UProtocolShmHeader, ValidatedFrameLayout, HEADER_ALIGN, HEADER_SIZE, UP_SHM_HEADER_TYPE_NAME,
    UP_SHM_VERSION,
};
pub use transport::{
    Iceoryx2ShmPublisher, Iceoryx2ShmSubscriber, LoanedFrame, PublishReceipt, ReceivedSample,
    RouteLimits, ShmServiceConfig,
};
