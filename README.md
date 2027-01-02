[//]: # (SPDX-License-Identifier: Apache-2.0)
> `PRODUCTION = NO-GO` · `SILICON_QUALIFICATION = NO-GO` · `ASIL-B = NO-GO` · `QEMU_EMULATED_ONLY` · `PRODUCT_QUALIFICATION_PASS = false`

# `up-transport-iceoryx2-rust`

Safety-only Eclipse uProtocol shared-memory transport binding over exact-pinned `iceoryx2 = "=0.11.0"` implementing `up_core::Tx` and `up_core::Rx` (`safety-bindings/` only; no `qm/` shell).

## Open Gaps and Unverified Items

- `UNPROVED_IN_AENEAS`: No Lean 4 or Aeneas proofs cover `up-transport-iceoryx2` or upstream `iceoryx2 = "=0.11.0"`.
- Residual upstream `iceoryx2 0.11.0` control-plane AoU on `SourceAccess` routes: `Iceoryx2ShmSubscriber` opens the wire-compatible `[AtomicByte]` + `AtomicShmHeader` subscriber view (`#[repr(transparent)]` over `AtomicU8`, `type_name = "u8"`, and `#[repr(C, align(8))]` `[AtomicU8; 40]`, `type_name = "uprotocol.shm.UProtocolShmHeader.v0"`). On `LoanAccessClass::SourceAccess` routes, `Rx::payload` (and therefore `Rx::message` / `Rx::recv`) refuses direct `&[u8]` borrows with `UStatusCode::FAILED_PRECONDITION`, and neither `Rx::poll` nor `Rx::copy_payload_into` ever constructs `&[u8]` or `&UProtocolShmHeader` over writer-writable shared memory (the 40-byte user header, metadata prefix, and payload bytes are read exclusively via `AtomicU8::load(Ordering::Relaxed)` + `core::sync::atomic::fence(Ordering::Acquire)`). `LoanAccessClass::Held` routes remain zero-copy via `Rx::payload`. However, stock `iceoryx2 = "=0.11.0"`'s middleware control plane (`submission_queue` `PointerOffset` pops, unchecked segment offset translation, allocator metadata, and plain non-atomic `&PublishSubscribeHeader` / `Header::number_of_elements`) still requires a trusted middleware control plane; concurrent non-atomic writers in the Rust/C++20 abstract machine remain an explicit AoU boundary, and protected routes pair `SourceAccess` copy-out with E2E Profile 1 CRC-64/XZ to reject torn snapshots.
- Cold-commit connection allocations: zero heap allocation on the transmit hot path holds once subscriber connections are established. The first `Tx::commit` after a subscriber attaches without an explicit `Iceoryx2ShmPublisher::update_connections()` warmup incurs upstream `iceoryx2 0.11.0` connection-setup allocations (41 allocator calls observed); any later subscriber attachment repeats connection setup on the next commit.
- Non-lossless `Tx::commit` handoff semantics: `Tx::commit` returning `Ok(())` indicates handoff acceptance by `SampleMut::send`, not lossless delivery or a zero-drop guarantee. The delivered subscriber count is discarded, and full-queue discard (`BackpressureStrategy::DiscardData` with `enable_safe_overflow = false`) or oldest-sample eviction (`enable_safe_overflow = true`) can drop frames without error.
- Distinct `TransportOrigin` caller AoU: callers must assign a distinct `TransportOrigin` to every `Iceoryx2ShmPublisher` and `Iceoryx2ShmSubscriber` instance within a process/domain; duplicate origins cannot distinguish tokens handed to the wrong port instance.
- `Rx::retire_rx` borrow-limited drain boundary: `retire_rx` drains queued unread frames across publisher connections until `Ok(None)` up to `max_publishers * buffer_size`. If caller-held `RxLease` tokens saturate a connection's `subscriber_max_borrowed_samples`, upstream `Subscriber::receive()` stops with `ExceedsMaxBorrows` on borrow-limited connections and cannot dequeue remaining samples behind them until those leases are released.
- Accepted residual (`v0` header without in-hop CRC): `UProtocolShmHeader` (`v0`) carries no in-hop CRC, no encoding identifier, and no wire sequence counter. Random in-hop corruption of Plain payloads or non-source outer metadata is not detected by this SHM binding. Protected routes rely on E2E Profile 1 CRC-64/XZ over the E2E header and payload; payload encoding lives in wire metadata; sender-local monotonic sequence telemetry stays local to `Iceoryx2ShmPublisher`.
- Independent physical sample return is unverified and unsupported on stock `iceoryx2 0.11.0`: `Rx::release` drops stock `iceoryx2::sample::Sample` in place without mutating shared memory (`release_offset` can skip a stale connection or log a full return queue without returning an error to the caller), and therefore honestly reports `ReleaseOutcome::SharedRelinquished` (never `ExclusiveScrubbed` or `PhysicallyReturned`).
- Bare-metal ELF, QEMU, Kani, and ASan/TSan have not been executed on this crate. Miri (Stacked Borrows and Tree Borrows) is exercised on the pure-Rust `AtomicByte` + `AtomicShmHeader` snapshot/copy-out helpers, while OS-dependent `iceoryx2` IPC calls are covered by native Linux x86_64 debug and `--release` unit and multi-process SHM tests (`fmt`, `check --no-default-features`, `clippy`, `test`, `doc`, CLI `bench`, and `cargo deny check`).
- `up-transport-iceoryx2` is verified only on little-endian Linux x86_64 POSIX shared memory (`x86_64-unknown-linux-gnu`); big-endian targets, `aarch64-unknown-linux-gnu`, QNX, and non-POSIX targets are unverified.

## Architecture and Layout

- `safety-bindings/crates/up-transport-iceoryx2/`: Edition 2021 (`rust-version = "1.89"`), `no_std` library crate with `deny(unsafe_code)` (narrowly scoped `#[allow(unsafe_code)]` only for `ZeroCopySend` on crate-private `WireShmHeader` / `AtomicByte` / `AtomicShmHeader`, audited `core::ptr::write_volatile` unsent-slot scrubbing, and `atomic_copy_out` / `Held` slice construction in `transport.rs`, zero `extern crate alloc;` in crate code, zero re-exports of `iceoryx2`).
- Public surface is narrowed strictly to route/service setup (`RouteLimits`, `ShmServiceConfig`), the `v0` header/error vocabulary (`UProtocolShmHeader`, `ValidatedFrameLayout`, `FrameError`, `TransportError`), and the trait adapters (`Iceoryx2ShmPublisher` implementing `up_core::Tx` and `Iceoryx2ShmSubscriber` implementing `up_core::Rx`).
- `safety-bindings/rust-toolchain.toml`: exact toolchain pin `1.100.1`.
- `verification/diagnostics/shm-smoke/`: standalone unpublished Edition 2024 diagnostic workspace containing a diagnostic `WireCodec`, the `up-iox2-bench` CLI helper, and multi-process OS + `/dev/shm` integration tests (`tests/two_process_shm.rs`, `tests/unsent_scrub.rs`).
- Zero `qm/` workspace, zero wire crates, zero `up-streamer-core`, zero `tokio`, zero `prost`, zero `zenoh`, zero `paho-mqtt`, and zero `rumqttc`.

### `UProtocolShmHeader` Wire Layout (`v0`)

40-byte, 8-byte-aligned `#[repr(C)]` native-order user header conforming to `UPProtocol.Spec.Transport.Iceoryx2` (`up-l1/bindings/iceoryx2.adoc` `dsn~up-transport-iceoryx2-header-version~1`), registered via crate-private `WireShmHeader` with exact `type_name = "uprotocol.shm.UProtocolShmHeader.v0"` (distinct from retired `.v1` / `UPS1` so `iceoryx2 0.11.0` rejects incompatible peers at service open time). Compile-time assertions enforce `size_of == 40`, `align_of == 8`, zero implicit padding, and exact field offsets:

| Offset | Size | Field | Description |
| --- | --- | --- | --- |
| `0..1` | 1 | `version: u8` | Layout version (`0`, `UP_SHM_VERSION`); any non-zero value is refused at Check 1 |
| `1..8` | 7 | `reserved: [u8; 7]` | Must be written and validated as `[0; 7]` (refused at Check 2) |
| `8..16` | 8 | `metadata_len: u64` | Native-order metadata prefix length in bytes (`0..metadata_len`; must be `> 0`) |
| `16..24` | 8 | `payload_offset: u64` | Native-order payload byte offset relative to byte `0` of the byte region (`>= metadata_len`) |
| `24..32` | 8 | `payload_len: u64` | Native-order logical payload length in bytes (`payload_offset..payload_offset + payload_len`) |
| `32..40` | 8 | `alignment: u64` | Native-order power-of-two payload alignment in bytes (`>= 1`, `>= route payload_alignment`) |

- **Receive validation order (`Iceoryx2.lean` Checks 0..7):** (0) header extent/alignment (`len == 40`, non-null 8-aligned `header_base`, no address wrap) -> (1) `version == 0` -> (2) `reserved == [0; 7]` -> (3) width / `isize::MAX` single-object & alignment ceilings -> (4) `alignment` non-zero power of two `>= route alignment` -> (5) `payload_offset >= metadata_len` -> (6) `metadata_len > 0`, route maxima, `actual_sample_payload_bytes <= M + P + A - 1` (`profileLimits` enclosing ceiling), `payload_offset + payload_len <= actual_sample_payload_bytes` (checked arithmetic, tail bytes ignored), no address wrap -> (7) non-null mapped base and `(region_base + payload_offset) % alignment == 0`.
- **Transmit placement and gap zeroing:** Default serialized routes (`ShmServiceConfig::new`) use `payload_alignment = 1` (`payload_offset == metadata_len`, zero gap). When `payload_alignment > 1`, `Tx::reserve` computes `payload_offset = checked_align_up(metadata_len, alignment)`, loans `payload_offset + payload_cap` bytes, verifies decoded agreement for opaque `encoded_meta: Some(..)` (or encodes `None` via `WireCodec`), and `Tx::commit` zeroes any alignment gap `[metadata_len..payload_offset)` and trailing tail bytes and verifies `payload_offset % alignment == 0` and `(region_base + payload_offset) % alignment == 0` before send.

## AoU / SEooC Boundary

1. **Exact middleware pin and toolchain:** Links `iceoryx2 = { version = "=0.11.0", default-features = false }` and first-party `up-core` (`default-features = false`) on Rust `1.100.1` (`rust-version = "1.89"`). No `iceoryx2` type or trait is re-exported in the public API.
2. **`no_std`, allocation, and Linux POSIX platform facts:** `up-transport-iceoryx2` compiles as `no_std` without `extern crate alloc;`. Upstream `iceoryx2 0.11.0` with `default-features = false` compiles as `no_std` on Linux while internally declaring `extern crate alloc;` (`iceoryx2/src/lib.rs`) and binding Linux POSIX shared memory through `iceoryx2-pal-posix 0.11.0` (`libc 0.2.192`, `default-features = false`). Its build scripts (`iceoryx2-pal-posix`, `flatbuffers`) are the sole build-time exception, with locked transitive closure in `safety-bindings/Cargo.lock`.
3. **Single-threaded confinement:** `iceoryx2::service::ipc::Service` uses a single-threaded reference-count policy. Ports and adapters (`Iceoryx2ShmPublisher`, `Iceoryx2ShmSubscriber`) are non-`Send` and non-`Sync` and must remain confined to one worker thread.
4. **Release disposition, handoff semantics, uncertain commit exposure, and unsent scrub:** `Rx::release` drops stock `iceoryx2::sample::Sample` in place without mutating shared memory and reports `ReleaseOutcome::SharedRelinquished`. `Tx::commit` returning `Ok(())` indicates handoff acceptance by `SampleMut::send`, not lossless delivery or a zero-drop guarantee (the delivered subscriber count is discarded, and full-queue discard or safe-overflow eviction can drop frames without error); whenever `SampleMut::send` returns an error, `Tx::commit` reports `CommitExposure::Uncertain` (upstream `Sender::deliver_offset` can fail after partial delivery to earlier subscribers). Unsent reservations released via `Tx::abort`, rejected prior to send in `Tx::commit`, or dropped with the publisher volatile-zero (`core::ptr::write_volatile` + `compiler_fence(Ordering::SeqCst)`) their entire loaned byte slice and all 40 bytes of `UProtocolShmHeader`; sent and received frames are never mutated.
5. **`SourceAccess` atomic-cell boundary and trusted control-plane AoU:** `Iceoryx2ShmSubscriber` opens the wire-compatible `[AtomicByte]` + `AtomicShmHeader` view against stock `v0` (`[u8]` + `UProtocolShmHeader`) publishers. On `LoanAccessClass::SourceAccess` routes, `Rx::payload` returns `Err(UStatusCode::FAILED_PRECONDITION)`, and neither `Rx::poll` nor `Rx::copy_payload_into` forms `&[u8]` or `&UProtocolShmHeader` over writer-writable shared memory (40-byte header, metadata, and payload bytes are read exclusively via `AtomicU8::load(Ordering::Relaxed)` + `fence(Ordering::Acquire)`). `LoanAccessClass::Held` routes remain zero-copy via `Rx::payload`. Stock `iceoryx2 = "=0.11.0"`'s middleware control plane (`submission_queue` offsets, segment address translation, allocator metadata, and plain `&PublishSubscribeHeader` / `number_of_elements`) still requires a trusted middleware control plane; protected routes rely on E2E Profile 1 CRC-64/XZ to detect torn snapshots.
6. **Warm-connection allocations, distinct `TransportOrigin`, and `history_size == 0`:** Zero heap allocation on the transmit hot path holds once subscriber connections exist; the first commit without an explicit `update_connections()` warmup incurs upstream connection-setup allocations (41 observed), and any subsequent subscriber attachment repeats connection setup on the next commit. Assigning a distinct `TransportOrigin` to every publisher and subscriber instance is a caller assumption of use. Service open configures `.history_size(0)` and refuses any externally created service with `history_size != 0` so pre-open history frames cannot enter a newly attached subscriber.
7. **Integrity scope (accepted `v0` residual):** `v0` carries no in-hop CRC, no encoding ID, and no wire sequence counter. Random in-hop corruption of Plain payloads or non-source outer metadata is not detected by the SHM binding; protected routes rely on E2E Profile 1 CRC-64/XZ over the E2E header and payload, payload encoding lives in wire metadata, and sender-local monotonic telemetry stays local to the publisher. Peer authorization relies on OS process/filesystem/SHM domain separation (writer integrity level `>=` reader, else copy route + E2E).
8. **Signal handling and backpressure:** Nodes are created with `SignalHandlingMode::Disabled`, publishers use `AllocationStrategy::Static` and `BackpressureStrategy::DiscardData`, and both publisher and subscriber ports install a `DegradationAction::DegradeAndFail` handler.

## Reproducible Verification Commands

```sh
# 1. Safety-bindings library workspace (Edition 2021, no_std, Rust 1.100.1)
cd safety-bindings
cargo +1.100.1 fmt --check
cargo +1.100.1 check --no-default-features --offline --locked
cargo +1.100.1 clippy --all-targets --offline --locked -- -D warnings
cargo +1.100.1 test --offline --locked -- --nocapture
cargo +1.100.1 test --release --offline --locked -- --nocapture
RUSTDOCFLAGS="-D warnings" cargo +1.100.1 doc --offline --locked --no-deps
cargo deny --config ../deny.toml --locked check

# 2. Real multi-process SHM integration tests and CLI helper
cd ../verification/diagnostics/shm-smoke
cargo +1.100.1 fmt --check
cargo +1.100.1 check --offline --locked
cargo +1.100.1 clippy --all-targets --offline --locked -- -D warnings
cargo +1.100.1 test --offline --locked -- --nocapture
cargo +1.100.1 test --release --offline --locked -- --nocapture
cargo +1.100.1 run --offline --locked -- bench --frames 64 --meta-len 32 --payload-len 96
cargo deny --config ../../../deny.toml --locked check
```
