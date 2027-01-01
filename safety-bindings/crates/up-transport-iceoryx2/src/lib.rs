// SPDX-License-Identifier: Apache-2.0
//! Eclipse uProtocol safety-bindings shared-memory transport over exact-pinned
//! `iceoryx2 = "=0.11.0"` (`default-features = false`) implementing [`up_core::Tx`]
//! and [`up_core::Rx`].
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
//! - This library crate is `#![no_std]` (Edition 2021, MSRV 1.89), depends only on
//!   exact-pinned `iceoryx2 = "=0.11.0"` (`default-features = false`) and first-party
//!   `up-core` (`default-features = false`), and never re-exports any `iceoryx2` types
//!   or traits in its public API.
//! - `iceoryx2 0.11.0` internally uses `extern crate alloc;` and Linux POSIX bindings
//!   (`iceoryx2-pal-posix` via `libc`).
//! - `iceoryx2::service::ipc::Service` ports and samples are single-threaded (`!Send`, `!Sync`)
//!   and must remain confined to one worker thread.
//! - Callers drive transmit and receive exclusively through [`up_core::Tx`] on
//!   [`Iceoryx2ShmPublisher`] and [`up_core::Rx`] on [`Iceoryx2ShmSubscriber`].
//! - [`up_core::Rx::release`] drops stock `iceoryx2::sample::Sample` without mutating shared
//!   memory and honestly reports [`up_core::ReleaseOutcome::SharedRelinquished`]; returning from
//!   `Sample::drop` (`release_offset`) does not establish physical return-queue completion.
//! - [`up_core::Tx::commit`] reports [`up_core::CommitExposure::Uncertain`] whenever
//!   `iceoryx2::sample_mut::SampleMut::send` returns an error (upstream `Sender::deliver_offset`
//!   may fail after partial delivery to earlier subscribers). Unsent loans aborted via
//!   [`up_core::Tx::abort`], rejected before send, or dropped while reserved volatile-zero the
//!   entire loaned byte slice and all 40 bytes of [`UProtocolShmHeader`].
//! - **Upstream `iceoryx2 0.11.0` `SourceAccess` observation boundary:** On
//!   [`up_core::LoanAccessClass::SourceAccess`] routes, [`up_core::Rx::payload`] (and therefore
//!   [`up_core::Rx::message`] / [`up_core::Rx::recv`]) refuses direct `&[u8]` borrows with
//!   [`up_core::UStatusCode::FAILED_PRECONDITION`], and [`up_core::Rx::copy_payload_into`]
//!   copies out via byte-wise `core::ptr::read_volatile` plus `compiler_fence(Ordering::Acquire)`.
//!   Stock `iceoryx2 0.11.0` keeps `Sample::chunk` `pub(crate)` and exposes no slice-free raw
//!   pointer method (`iceoryx2/src/sample.rs:116-124,186-188,198-205`): calling
//!   `sample.payload()` transiently constructs `&[u8]` inside upstream `iceoryx2` before this
//!   binding extracts `as_ptr()`, and `read_volatile` prevents compiler elision or re-reads
//!   after copy-out without synchronizing a concurrently mutating untrusted writer.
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
pub use transport::{Iceoryx2ShmPublisher, Iceoryx2ShmSubscriber, RouteLimits, ShmServiceConfig};
