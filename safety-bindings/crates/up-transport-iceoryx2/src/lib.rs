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
//! - [`up_core::Tx::commit`] returning `Ok(())` indicates handoff acceptance by
//!   `iceoryx2::sample_mut::SampleMut::send`, not lossless delivery or a zero-drop guarantee: the
//!   delivered subscriber count returned by `send()` is discarded, and full-queue discard
//!   (`BackpressureStrategy::DiscardData` with `enable_safe_overflow = false`) or oldest-sample
//!   eviction (`enable_safe_overflow = true`) can drop frames without error. Whenever
//!   `SampleMut::send` returns an error, [`up_core::Tx::commit`] reports
//!   [`up_core::lease::CommitExposure::Uncertain`] (upstream `Sender::deliver_offset` may fail
//!   after partial delivery to earlier subscribers). Unsent loans aborted via [`up_core::Tx::abort`],
//!   rejected before send, or dropped while reserved volatile-zero the entire loaned byte slice
//!   and all 40 bytes of [`UProtocolShmHeader`].
//! - **Warm-connection hot-path allocation qualification (transmit and receive):** Zero heap
//!   allocation on the transmit and receive hot paths holds only once peer connections are
//!   established. The first [`up_core::Tx::commit`] after a subscriber attaches without explicit
//!   [`Iceoryx2ShmPublisher::update_connections`] warmup incurs upstream `iceoryx2 = "=0.11.0"`
//!   connection-setup allocations (41 allocator calls observed), and the first cold
//!   [`up_core::Rx::poll`] (or [`Iceoryx2ShmSubscriber::has_samples`] / [`up_core::Rx::retire_rx`])
//!   after a publisher attaches without explicit [`Iceoryx2ShmSubscriber::update_connections`]
//!   warmup invokes `Subscriber::update_connections` (`force_update_connections`), incurring
//!   upstream connection-setup allocations and POSIX SHM segment opens/mappings. Any later peer
//!   attachment or reconnection repeats connection setup on the next commit or poll.
//! - **Abrupt process-kill (`SIGKILL`) AoU:** Nodes are opened with
//!   `SignalHandlingMode::Disabled` and `Config::default()`, which enables upstream
//!   `iceoryx2 0.11.0` automatic dead-node cleanup hooks on node creation, destruction, and
//!   service open (`cleanup_dead_nodes_on_creation`, `cleanup_dead_nodes_on_destruction`,
//!   `cleanup_dead_nodes_on_open = true`). However, no background supervisor thread runs inside
//!   this crate while ports remain idle/open, and this crate does not directly invoke
//!   `Node::list`, `DeadNodeView::blocking_remove_stale_resources`, or
//!   `DeadNodeView::try_remove_stale_resources`. On abrupt termination (`SIGKILL` / crash),
//!   Rust `Drop` does not run, so unsent-loan volatile scrubbing does not execute and stale SHM
//!   segments, loaned/borrowed slots, and root-path files require a subsequent node/service
//!   lifecycle event or external supervisor/OS lifecycle recovery.
//! - **Distinct `TransportOrigin` caller AoU:** Assigning a distinct
//!   [`up_core::frame::TransportOrigin`] to every [`Iceoryx2ShmPublisher`] and
//!   [`Iceoryx2ShmSubscriber`] instance is a caller assumption of use; duplicate origins cannot
//!   distinguish tokens passed to the wrong port instance.
//! - **History refusal (`history_size == 0`):** Service open configures `.history_size(0)` and
//!   fails closed with [`TransportError::InvalidConfig`] if an externally created service reports
//!   `history_size != 0`, preventing pre-open history frames from entering a newly attached
//!   subscriber.
//! - **`SourceAccess` atomic-cell observation boundary, header colocation, and residual trusted
//!   control-plane AoU:** [`Iceoryx2ShmSubscriber`] opens the `iceoryx2` subscriber with payload
//!   `[AtomicByte]` (`#[repr(transparent)]` over `AtomicU8`, `type_name = "u8"`) and 40-byte
//!   8-aligned user header `AtomicShmHeader` (`#[repr(C, align(8))]`, `[AtomicU8; 40]`,
//!   `type_name = "uprotocol.shm.UProtocolShmHeader.v0"`), wire-compatible with stock `v0`
//!   publishers (`[u8]` + crate-private `WireShmHeader`). On
//!   [`up_core::LoanAccessClass::SourceAccess`] routes, [`up_core::Rx::payload`] (and therefore
//!   [`up_core::Rx::message`] / [`up_core::Rx::recv`]) refuses direct `&[u8]` borrows with
//!   [`up_core::UStatusCode::FAILED_PRECONDITION`], and neither [`up_core::Rx::poll`] nor
//!   [`up_core::Rx::copy_payload_into`] ever forms `&[u8]` or `&UProtocolShmHeader` over
//!   writer-writable shared memory (header, metadata, and payload bytes are read exclusively via
//!   `AtomicU8::load(Ordering::Relaxed)` + `core::sync::atomic::fence(Ordering::Acquire)`).
//!   [`up_core::LoanAccessClass::Held`] routes remain zero-copy via [`up_core::Rx::payload`].
//!   **Header-colocation and control-plane AoU:** stock `iceoryx2 = "=0.11.0"` colocates the
//!   middleware `PublishSubscribeHeader`, the 40-byte `v0` user header, and the byte region in
//!   the same publisher-owned writer-writable SHM chunk (disjoint byte ranges within one mapping,
//!   not separate MMU-isolated segments), and keeps its control plane (`submission_queue`
//!   `PointerOffset` pops, unchecked segment offset translation, allocator metadata, and plain
//!   non-atomic `&PublishSubscribeHeader` / `Header::number_of_elements`) non-atomic. Validation
//!   operates on a point-in-time snapshot; protected `SourceAccess` routes therefore require E2E
//!   Profile 1 CRC-64/XZ to reject torn snapshots (and OS/MMU separation where header integrity
//!   against writer tampering is required), while `Held` routes assume no concurrent writer
//!   mutation after handoff.
//! - [`up_core::Rx::retire_rx`] discards unread queued frames across both active and expired
//!   publisher connections up to `(max_publishers + expired_connection_buffer) * buffer_size`
//!   (where `expired_connection_buffer` matches upstream `Subscriber::new`'s
//!   `max(subscriber_expired_connection_buffer, subscriber_max_borrowed_samples)`) before
//!   committing retirement. If caller-held [`up_core::lease::RxLease`] tokens saturate a
//!   connection's `subscriber_max_borrowed_samples` while unread frames remain queued behind it,
//!   `retire_rx` fails closed with [`up_core::UStatusCode::RESOURCE_EXHAUSTED`] without retiring
//!   the active route so the caller can release held leases and retry `retire_rx`; any other
//!   upstream receive/connection failure returns [`up_core::UStatusCode::INTERNAL`], and reaching
//!   the drain bound while samples remain queued returns
//!   [`up_core::UStatusCode::RESOURCE_EXHAUSTED`] without committing retirement. (When all queues
//!   are empty, held leases do not block retirement.)
//! - **Monotonic `DrainMark` retirement and fail-closed exhaustion:** [`up_core::Rx::drain_mark`]
//!   issues monotonically increasing epochs `1..=u64::MAX`, and [`up_core::Rx::retire_rx`]
//!   permanently retires every previously issued mark inclusively through `u64::MAX`. Once
//!   `u64::MAX` has been issued, further [`up_core::Rx::drain_mark`] calls fail closed without
//!   wrapping or reusing `u64::MAX` (returning the permanently rejected sentinel `DrainMark(0)`),
//!   leaving queued samples untouched on [`up_core::Rx::poll`]; recovery after epoch exhaustion
//!   requires constructing a fresh [`Iceoryx2ShmSubscriber`] with a fresh
//!   [`up_core::frame::TransportOrigin`].
//! - [`UProtocolShmHeader`] implements the `v0` 40-byte native header layout
//!   (registered via crate-private `WireShmHeader` with `type_name = "uprotocol.shm.UProtocolShmHeader.v0"`,
//!   keeping `iceoryx2::prelude::ZeroCopySend` out of the public API) with no in-hop CRC, no encoding ID,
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
