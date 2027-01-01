[//]: # (SPDX-License-Identifier: Apache-2.0)
> `PRODUCTION = NO-GO` · `SILICON_QUALIFICATION = NO-GO` · `ASIL-B = NO-GO` · `QEMU_EMULATED_ONLY` · `PRODUCT_QUALIFICATION_PASS = false`

# `up-transport-iceoryx2-rust`

Safety-only Eclipse uProtocol shared-memory transport binding over exact-pinned `iceoryx2 = "=0.11.0"` (`safety-bindings/` only; no `qm/` shell).

## Open Gaps and Unverified Items

- `UNPROVED_IN_AENEAS`: No Lean 4 or Aeneas proofs cover `up-transport-iceoryx2` or upstream `iceoryx2 = "=0.11.0"`.
- Independent physical sample return is unverified and unsupported on stock `iceoryx2 0.11.0`: dropping `ReceivedSample` calls stock `iceoryx2::sample::Sample::drop` (`release_offset`), which can skip a stale connection or log a full return queue without returning an error to the caller. Routes requiring proven independent return completion must be refused until exact build and design evidence exists.
- Bare-metal ELF, QEMU, Kani, Miri, ASan/TSan, and remote GitHub Actions CI runs have not been executed on this crate.
- `up-transport-iceoryx2` is verified only on Linux x86_64 POSIX shared memory (`x86_64-unknown-linux-gnu`); `aarch64-unknown-linux-gnu`, QNX, and non-POSIX targets are unverified.
- `up boundary` (from the host verification harness) currently expects a `dual-workspace` layout with `rust-version = "1.88"` and zero external deps for `up-transport-iceoryx2-rust`; its profile registry has not yet been updated for the safety-only `safety-bindings/` exception (`rust-version = "1.89"`, exact-pinned `iceoryx2 = "=0.11.0"`).

## Architecture and Layout

- `safety-bindings/crates/up-transport-iceoryx2/`: Edition 2021 (`rust-version = "1.89"`), `no_std` library crate with `deny(unsafe_code)` (one scoped `#[allow(unsafe_code)]` solely for `#[derive(ZeroCopySend)]` on `UProtocolShmHeader`, zero hand-written `unsafe` blocks, zero `extern crate alloc;` in crate code, zero re-exports of `iceoryx2`).
- `safety-bindings/rust-toolchain.toml`: exact toolchain pin `1.100.1`.
- `verification/diagnostics/shm-smoke/`: standalone unpublished Edition 2024 diagnostic workspace containing the `up-iox2-bench` CLI helper and multi-process OS integration tests (`tests/two_process_shm.rs`).
- Zero `qm/` workspace, zero `tokio`, zero `prost`, zero `zenoh`, zero `paho-mqtt`, zero `rumqttc`, and zero duplicated middleware refcount registry (`Iceoryx2ShmPublisher`, `Iceoryx2ShmSubscriber`, `LoanedFrame`, and `ReceivedSample` directly own the underlying `iceoryx2` ports and samples).

### `UProtocolShmHeader` Wire Layout

40-byte, 8-byte-aligned `#[repr(C)]` user header (`#[type_name("uprotocol.shm.UProtocolShmHeader.v1")]`) with compile-time assertions verifying `size_of == 40`, `align_of == 8`, zero implicit padding, and exact field offsets:

| Offset | Size | Field | Description |
| --- | --- | --- | --- |
| `0..4` | 4 | `magic: [u8; 4]` | Fixed framing magic (`*b"UPS1"`) |
| `4..5` | 1 | `version: u8` | Layout version (`1`) |
| `5..6` | 1 | `flags: u8` | Bit 0 (`0x01`) = `FLAG_CRC64_XZ`; all other bits must be `0` |
| `6..8` | 2 | `encoding_id: u16` | Opaque wire/payload encoding identifier |
| `8..12` | 4 | `metadata_len: u32` | Metadata prefix length in bytes (`0..metadata_len`) |
| `12..16` | 4 | `payload_len: u32` | Payload length in bytes (`metadata_len..metadata_len + payload_len`) |
| `16..24` | 8 | `frame_seq: u64` | Monotonic per-publisher frame sequence counter |
| `24..32` | 8 | `frame_crc64: u64` | CRC-64/XZ over immutable header fields and `metadata || payload` when `FLAG_CRC64_XZ` is set, else `0` |
| `32..40` | 8 | `reserved: u64` | Must be written and validated as `0` |

## AoU / SEooC Boundary

1. **Exact middleware pin and toolchain:** Links `iceoryx2 = { version = "=0.11.0", default-features = false }` on Rust `1.100.1` (`rust-version = "1.89"`). No `iceoryx2` type or trait is re-exported in the public API.
2. **`no_std`, allocation, and Linux POSIX platform facts:** `up-transport-iceoryx2` compiles as `no_std` without `extern crate alloc;`. Upstream `iceoryx2 0.11.0` with `default-features = false` compiles as `no_std` on Linux while internally declaring `extern crate alloc;` (`iceoryx2/src/lib.rs`) and binding Linux POSIX shared memory through `iceoryx2-pal-posix 0.11.0` (`libc 0.2.192`, `default-features = false`). Its build scripts (`iceoryx2-pal-posix`, `flatbuffers`) are the sole build-time exception, with locked transitive closure in `safety-bindings/Cargo.lock`.
3. **Single-threaded confinement:** `iceoryx2::service::ipc::Service` uses a single-threaded reference-count policy. Ports and samples (`Iceoryx2ShmPublisher`, `Iceoryx2ShmSubscriber`, `LoanedFrame`, `ReceivedSample`) are non-`Send` and non-`Sync` and must remain confined to one worker thread.
4. **Drop return limitation:** Dropping `ReceivedSample` calls stock `iceoryx2::sample::Sample::drop`. Return from `Drop` does not prove physical slot return to the publisher return queue. Unsent `LoanedFrame` instances zero their loaned bytes and user header in `Drop`; sent frames and received frames are never mutated.
5. **Integrity scope:** `frame_crc64` (CRC-64/XZ) detects accidental framing or shared-memory corruption only. It provides no sender authentication, confidentiality, replay protection, or AUTOSAR E2E compliance. Peer authorization relies on OS process/filesystem/SHM domain separation.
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
cargo clippy --all-targets --offline --locked -- -D warnings
cargo test --offline --locked -- --nocapture
RUSTDOCFLAGS="-D warnings" cargo doc --offline --locked --no-deps
cargo deny --offline --config ../deny.toml --locked check bans licenses sources

# 2. Real multi-process SHM integration tests and CLI helper
cd ../verification/diagnostics/shm-smoke
cargo fmt --check
cargo clippy --all-targets --offline --locked -- -D warnings
cargo test --offline --locked -- --nocapture
cargo run --offline --locked -- bench --frames 64 --meta-len 32 --payload-len 96
cargo deny --offline --config ../../../deny.toml --locked check bans licenses sources
```
