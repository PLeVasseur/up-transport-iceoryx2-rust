[//]: # (SPDX-License-Identifier: Apache-2.0)
> `PRODUCTION = NO-GO` · `SILICON_QUALIFICATION = NO-GO` · `ASIL-B = NO-GO` · `QEMU_EMULATED_ONLY` · `PRODUCT_QUALIFICATION_PASS = false`

# `up-transport-iceoryx2-rust`

Safety-only Eclipse uProtocol shared-memory transport binding over exact-pinned `iceoryx2 = "=0.11.0"` (`safety-bindings/` only; no `qm/` shell).

## Open Gaps and Unverified Items

- `UNPROVED_IN_AENEAS`: No Lean 4 or Aeneas proofs cover `up-transport-iceoryx2` or upstream `iceoryx2 = "=0.11.0"`.
- Accepted residual (`v0` header without in-hop CRC): `UProtocolShmHeader` (`v0`) carries no in-hop CRC, no encoding identifier, and no wire sequence counter. Random in-hop corruption of Plain payloads or non-source outer metadata is not detected by this SHM binding. Protected routes rely on E2E Profile 1 CRC-64/XZ over the E2E header and payload; payload encoding lives in wire metadata; sender-local monotonic sequence telemetry stays local to `Iceoryx2ShmPublisher`.
- Independent physical sample return is unverified and unsupported on stock `iceoryx2 0.11.0`: dropping `ReceivedSample` calls stock `iceoryx2::sample::Sample::drop` (`release_offset`), which can skip a stale connection or log a full return queue without returning an error to the caller. Routes requiring proven independent return completion must be refused until exact build and design evidence exists.
- Bare-metal ELF, QEMU, Kani, Miri, and ASan/TSan have not been executed on this crate (Linux x86_64 hosted GitHub Actions CI runs `fmt`, `check --no-default-features` on `safety-bindings`, `check` on `shm-smoke`, `clippy`, debug and `--release` unit and multi-process SHM tests, `doc`, CLI `bench`, and `cargo deny check`).
- `up-transport-iceoryx2` is verified only on little-endian Linux x86_64 POSIX shared memory (`x86_64-unknown-linux-gnu`); big-endian targets, `aarch64-unknown-linux-gnu`, QNX, and non-POSIX targets are unverified.

## Architecture and Layout

- `safety-bindings/crates/up-transport-iceoryx2/`: Edition 2021 (`rust-version = "1.89"`), `no_std` library crate with `deny(unsafe_code)` (narrowly scoped `#[allow(unsafe_code)]` only for `#[derive(ZeroCopySend)]` on `UProtocolShmHeader` and audited `core::ptr::write_volatile` unsent-loan scrubbing helpers in `transport.rs`, zero `extern crate alloc;` in crate code, zero re-exports of `iceoryx2`).
- `safety-bindings/rust-toolchain.toml`: exact toolchain pin `1.100.1`.
- `verification/diagnostics/shm-smoke/`: standalone unpublished Edition 2024 diagnostic workspace containing the `up-iox2-bench` CLI helper and multi-process OS integration tests (`tests/two_process_shm.rs`, `tests/unsent_scrub.rs`).
- Zero `qm/` workspace, zero `tokio`, zero `prost`, zero `zenoh`, zero `paho-mqtt`, zero `rumqttc`, and zero duplicated middleware refcount registry (`Iceoryx2ShmPublisher`, `Iceoryx2ShmSubscriber`, `LoanedFrame`, and `ReceivedSample` directly own the underlying `iceoryx2` ports and samples).

### `UProtocolShmHeader` Wire Layout (`v0`)

40-byte, 8-byte-aligned `#[repr(C)]` native-order user header conforming to `UPProtocol.Spec.Transport.Iceoryx2` (`up-l1/bindings/iceoryx2.adoc` `dsn~up-transport-iceoryx2-header-version~1`), registered with exact `#[type_name("uprotocol.shm.UProtocolShmHeader.v0")]` (distinct from retired `.v1` / `UPS1` so `iceoryx2 0.11.0` rejects incompatible peers at service open time). Compile-time assertions enforce `size_of == 40`, `align_of == 8`, zero implicit padding, and exact field offsets:

| Offset | Size | Field | Description |
| --- | --- | --- | --- |
| `0..1` | 1 | `version: u8` | Layout version (`0`, `UP_SHM_VERSION`); any non-zero value is refused at Check 1 |
| `1..8` | 7 | `reserved: [u8; 7]` | Must be written and validated as `[0; 7]` (refused at Check 2) |
| `8..16` | 8 | `metadata_len: u64` | Native-order metadata prefix length in bytes (`0..metadata_len`; must be `> 0`) |
| `16..24` | 8 | `payload_offset: u64` | Native-order payload byte offset relative to byte `0` of the byte region (`>= metadata_len`) |
| `24..32` | 8 | `payload_len: u64` | Native-order logical payload length in bytes (`payload_offset..payload_offset + payload_len`) |
| `32..40` | 8 | `alignment: u64` | Native-order power-of-two payload alignment in bytes (`>= 1`, `>= route payload_alignment`) |

- **Receive validation order (`Iceoryx2.lean` Checks 0..7):** (0) header extent/alignment (`len == 40`, non-null 8-aligned `header_base`, no address wrap) -> (1) `version == 0` -> (2) `reserved == [0; 7]` -> (3) width / `isize::MAX` single-object & alignment ceilings -> (4) `alignment` non-zero power of two `>= route alignment` -> (5) `payload_offset >= metadata_len` -> (6) `metadata_len > 0`, route maxima, `actual_sample_payload_bytes <= M + P + A - 1` (`profileLimits` enclosing ceiling), `payload_offset + payload_len <= actual_sample_payload_bytes` (checked arithmetic, tail bytes ignored), no address wrap -> (7) non-null mapped base and `(region_base + payload_offset) % alignment == 0`.
- **Transmit placement and gap zeroing:** Default serialized routes (`ShmServiceConfig::new`) use `payload_alignment = 1` (`payload_offset == metadata_len`, zero gap). When `payload_alignment > 1`, `Iceoryx2ShmPublisher::loan_frame` computes `payload_offset = checked_align_up(metadata_len, alignment)`, loans `payload_offset + payload_len` bytes, zeroes any alignment gap `[metadata_len..payload_offset)` and trailing tail bytes in `LoanedFrame::send`, and verifies `payload_offset % alignment == 0` and `(region_base + payload_offset) % alignment == 0` before send.

## AoU / SEooC Boundary

1. **Exact middleware pin and toolchain:** Links `iceoryx2 = { version = "=0.11.0", default-features = false }` on Rust `1.100.1` (`rust-version = "1.89"`). No `iceoryx2` type or trait is re-exported in the public API.
2. **`no_std`, allocation, and Linux POSIX platform facts:** `up-transport-iceoryx2` compiles as `no_std` without `extern crate alloc;`. Upstream `iceoryx2 0.11.0` with `default-features = false` compiles as `no_std` on Linux while internally declaring `extern crate alloc;` (`iceoryx2/src/lib.rs`) and binding Linux POSIX shared memory through `iceoryx2-pal-posix 0.11.0` (`libc 0.2.192`, `default-features = false`). Its build scripts (`iceoryx2-pal-posix`, `flatbuffers`) are the sole build-time exception, with locked transitive closure in `safety-bindings/Cargo.lock`.
3. **Single-threaded confinement:** `iceoryx2::service::ipc::Service` uses a single-threaded reference-count policy. Ports and samples (`Iceoryx2ShmPublisher`, `Iceoryx2ShmSubscriber`, `LoanedFrame`, `ReceivedSample`) are non-`Send` and non-`Sync` and must remain confined to one worker thread.
4. **Drop return limitation and unsent scrub:** Dropping `ReceivedSample` calls stock `iceoryx2::sample::Sample::drop`. Return from `Drop` does not prove physical slot return to the publisher return queue. Unsent `LoanedFrame` instances volatile-zero (`core::ptr::write_volatile` + `compiler_fence(Ordering::SeqCst)`) their entire loaned byte slice and all 40 bytes of `UProtocolShmHeader` in `Drop`; sent frames and received frames are never mutated.
5. **Integrity scope (accepted `v0` residual):** `v0` carries no in-hop CRC, no encoding ID, and no wire sequence counter. Random in-hop corruption of Plain payloads or non-source outer metadata is not detected by the SHM binding; protected routes rely on E2E Profile 1 CRC-64/XZ over the E2E header and payload, payload encoding lives in wire metadata, and sender-local monotonic telemetry stays local to the publisher. Peer authorization relies on OS process/filesystem/SHM domain separation (writer integrity level `>=` reader, else copy route + E2E).
6. **Signal handling and backpressure:** Nodes are created with `SignalHandlingMode::Disabled`, publishers use `AllocationStrategy::Static` and `BackpressureStrategy::DiscardData`, and both publisher and subscriber ports install a `DegradationAction::DegradeAndFail` handler.

## Dependency Graph Summary (`cargo tree --locked`)

Verified against `safety-bindings/Cargo.lock` with `rustc 1.100.1`:

- Direct dependencies of `up-transport-iceoryx2`: `1` (`iceoryx2 v0.11.0 []`, zero features enabled).
- Unique crates in `cargo tree --locked --offline --no-dedupe --prefix none -e normal | sort -u | wc -l`: `51` (`up-transport-iceoryx2` + `50` transitive crates in `iceoryx2 0.11.0`).
- Unique crates in `cargo tree --locked --offline --no-dedupe --prefix none -e normal,build | sort -u | wc -l`: `74` (`up-transport-iceoryx2` + `73` transitive normal/build crates).
- Total `[[package]]` entries in `safety-bindings/Cargo.lock`: `105` (includes inactive platform targets declared in upstream manifests).
- Three locked transitive duplicate versions inside upstream `iceoryx2 0.11.0` are explicitly recorded in `deny.toml` (`shlex@1.3.0`, `syn@2.0.119`, `winnow@0.7.15`), along with SHA-256-pinned bypasses for two unused Windows test fixtures (`tests/nagisa32.dll`, `tests/nagisa64.dll`) packaged in upstream `libloading@0.8.9`.

## Reproducible Verification Commands

```sh
# 1. Safety-bindings library workspace (Edition 2021, no_std, Rust 1.100.1)
cd safety-bindings
cargo fmt --check
cargo check --no-default-features --offline --locked
cargo clippy --all-targets --offline --locked -- -D warnings
cargo test --offline --locked -- --nocapture
cargo test --release --offline --locked -- --nocapture
RUSTDOCFLAGS="-D warnings" cargo doc --offline --locked --no-deps
cargo deny --config ../deny.toml --locked check

# 2. Real multi-process SHM integration tests and CLI helper
cd ../verification/diagnostics/shm-smoke
cargo fmt --check
cargo check --offline --locked
cargo clippy --all-targets --offline --locked -- -D warnings
cargo test --offline --locked -- --nocapture
cargo test --release --offline --locked -- --nocapture
cargo run --offline --locked -- bench --frames 64 --meta-len 32 --payload-len 96
cargo deny --config ../../../deny.toml --locked check
```
