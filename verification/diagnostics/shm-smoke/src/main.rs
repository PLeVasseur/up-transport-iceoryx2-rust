// SPDX-License-Identifier: Apache-2.0
//! Real multi-process shared-memory CLI helper (`up-iox2-bench`) for `up-transport-iceoryx2`.
//!
//! Subcommands:
//! - `pub`: publishes deterministic serialized `v0` frames over `Iceoryx2ShmPublisher`.
//! - `sub`: attaches an `Iceoryx2ShmSubscriber`, signals readiness, receives and prints frames.
//! - `faulty-pub`: independent raw `iceoryx2 = "=0.11.0"` peer injecting malformed `v0` headers
//!   (including retired `UPS1` byte 0 = `0x55`) and verifying typed fail-closed refusals.
//! - `bench`: spawns real separate publisher and subscriber OS processes for a live SHM smoke run.

#![deny(unsafe_code)]

use std::env;
use std::fs;
use std::io::Write;
use std::path::Path as FsPath;
use std::process::{Command, ExitCode};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use iceoryx2::config::Config;
use iceoryx2::node::NodeBuilder;
use iceoryx2::port::update_connections::UpdateConnections;
use iceoryx2::prelude::{
    Alignment, AllocationStrategy, Path as IoxPath, PortFactory as _, SemanticString, ServiceName,
    SignalHandlingMode, ZeroCopySend, ipc,
};
use up_transport_iceoryx2::{
    FrameError, Iceoryx2ShmPublisher, Iceoryx2ShmSubscriber, RouteLimits, ShmServiceConfig,
    TransportError, UProtocolShmHeader,
};

const DEFAULT_META_LEN: usize = 32;
const DEFAULT_PAYLOAD_LEN: usize = 96;
const DEFAULT_MAX_META: usize = 64;
const DEFAULT_MAX_PAYLOAD: usize = 256;
const DEFAULT_ALIGNMENT: usize = 1;
const DEFAULT_TIMEOUT_MS: u64 = 3000;

/// Independent wire-compatible 40-byte `v0` header used ONLY by `faulty-pub` to simulate a
/// separate peer process writing malformed headers over raw `iceoryx2` IPC.
// SAFETY: `#[derive(ZeroCopySend)]` emits `unsafe impl ZeroCopySend` for this `#[repr(C)]`
// POD struct matching `UProtocolShmHeader`'s exact 40-byte, 8-aligned `v0` layout and type name.
#[allow(unsafe_code)]
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[type_name("uprotocol.shm.UProtocolShmHeader.v0")]
struct FaultyPeerHeader {
    version: u8,
    reserved: [u8; 7],
    metadata_len: u64,
    payload_offset: u64,
    payload_len: u64,
    alignment: u64,
}

const _: () = assert!(
    core::mem::size_of::<FaultyPeerHeader>() == core::mem::size_of::<UProtocolShmHeader>()
        && core::mem::align_of::<FaultyPeerHeader>() == core::mem::align_of::<UProtocolShmHeader>()
);
const _: () = assert!(core::mem::offset_of!(FaultyPeerHeader, version) == 0);
const _: () = assert!(core::mem::offset_of!(FaultyPeerHeader, reserved) == 1);
const _: () = assert!(core::mem::offset_of!(FaultyPeerHeader, metadata_len) == 8);
const _: () = assert!(core::mem::offset_of!(FaultyPeerHeader, payload_offset) == 16);
const _: () = assert!(core::mem::offset_of!(FaultyPeerHeader, payload_len) == 24);
const _: () = assert!(core::mem::offset_of!(FaultyPeerHeader, alignment) == 32);

impl From<UProtocolShmHeader> for FaultyPeerHeader {
    fn from(h: UProtocolShmHeader) -> Self {
        Self {
            version: h.version,
            reserved: h.reserved,
            metadata_len: h.metadata_len,
            payload_offset: h.payload_offset,
            payload_len: h.payload_len,
            alignment: h.alignment,
        }
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let mut args = env::args();
    let _prog = args.next();
    let subcmd = args
        .next()
        .ok_or_else(|| "usage: up-iox2-bench <pub|sub|faulty-pub|bench> [options]".to_string())?;
    let rest: Vec<String> = args.collect();

    match subcmd.as_str() {
        "pub" => cmd_pub(&rest),
        "sub" => cmd_sub(&rest),
        "faulty-pub" => cmd_faulty_pub(&rest),
        "bench" => cmd_bench(&rest),
        other => Err(format!("unknown subcommand: {other}")),
    }
}

fn parse_flag_value<'a>(args: &'a [String], key: &str) -> Result<Option<&'a str>, String> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == key {
            let val = iter
                .next()
                .ok_or_else(|| format!("missing value for {key}"))?;
            return Ok(Some(val.as_str()));
        }
    }
    Ok(None)
}

fn parse_flag_values<'a>(args: &'a [String], key: &str) -> Result<Vec<&'a str>, String> {
    let mut out = Vec::new();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == key {
            let val = iter
                .next()
                .ok_or_else(|| format!("missing value for {key}"))?;
            out.push(val.as_str());
        }
    }
    Ok(out)
}

fn parse_usize(args: &[String], key: &str, default: usize) -> Result<usize, String> {
    match parse_flag_value(args, key)? {
        Some(raw) => raw
            .parse::<usize>()
            .map_err(|_| format!("invalid usize for {key}: {raw}")),
        None => Ok(default),
    }
}

fn parse_u64(args: &[String], key: &str, default: u64) -> Result<u64, String> {
    match parse_flag_value(args, key)? {
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|_| format!("invalid u64 for {key}: {raw}")),
        None => Ok(default),
    }
}

fn parse_u8(args: &[String], key: &str, default: u8) -> Result<u8, String> {
    match parse_flag_value(args, key)? {
        Some(raw) => raw
            .parse::<u8>()
            .map_err(|_| format!("invalid u8 for {key}: {raw}")),
        None => Ok(default),
    }
}

fn make_frame_bytes(meta_len: usize, payload_len: usize, seed: u8, seq: u64) -> (Vec<u8>, Vec<u8>) {
    let seq_low = u8::try_from(seq & 0xFF).unwrap_or(0);
    let mut meta = vec![0u8; meta_len];
    for (idx, byte) in meta.iter_mut().enumerate() {
        let i = u8::try_from(idx & 0xFF).unwrap_or(0);
        *byte = seed.wrapping_add(i) ^ seq_low;
    }
    let mut payload = vec![0u8; payload_len];
    for (idx, byte) in payload.iter_mut().enumerate() {
        let i = u8::try_from(idx & 0xFF).unwrap_or(0);
        *byte = seed.wrapping_mul(3).wrapping_add(i.wrapping_mul(5)) ^ seq_low.wrapping_add(0xA5);
    }
    (meta, payload)
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for &b in bytes {
        let hi = usize::from(b >> 4);
        let lo = usize::from(b & 0x0F);
        if let (Some(&c1), Some(&c2)) = (HEX.get(hi), HEX.get(lo)) {
            out.push(char::from(c1));
            out.push(char::from(c2));
        }
    }
    out
}

fn write_marker_file(path: &str, content: &str) -> Result<(), String> {
    let target = FsPath::new(path);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create_dir_all failed: {e}"))?;
    }
    let tmp = format!("{path}.tmp.{}", std::process::id());
    fs::write(&tmp, content).map_err(|e| format!("write marker temp failed: {e}"))?;
    fs::rename(&tmp, target).map_err(|e| format!("rename marker failed: {e}"))?;
    Ok(())
}

fn wait_for_files(paths: &[&str], timeout_ms: u64) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if paths.iter().all(|p| FsPath::new(p).exists()) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for marker files: {paths:?}"));
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn classify_frame_error(err: FrameError) -> &'static str {
    match err {
        FrameError::InvalidHeaderStorage => "InvalidHeaderStorage",
        FrameError::UnsupportedVersion { .. } => "UnsupportedVersion",
        FrameError::NonZeroReserved { .. } => "NonZeroReserved",
        FrameError::WidthExceeded => "WidthExceeded",
        FrameError::InvalidAlignment { .. } => "InvalidAlignment",
        FrameError::PayloadOverlapsMetadata { .. } => "PayloadOverlapsMetadata",
        FrameError::SliceLengthUnrepresentable { .. } => "SliceLengthUnrepresentable",
        FrameError::EmptyMetadata => "EmptyMetadata",
        FrameError::MetadataExceedsMax { .. } => "MetadataExceedsMax",
        FrameError::PayloadExceedsMax { .. } => "PayloadExceedsMax",
        FrameError::SliceExceedsRouteMax { .. } => "SliceExceedsRouteMax",
        FrameError::ExtentExceedsSlice { .. } => "ExtentExceedsSlice",
        FrameError::AddressOverflow => "AddressOverflow",
        FrameError::MisalignedPayload { .. } => "MisalignedPayload",
    }
}

fn cmd_pub(args: &[String]) -> Result<(), String> {
    let root = parse_flag_value(args, "--root")?.ok_or("--root required")?;
    let service = parse_flag_value(args, "--service")?.ok_or("--service required")?;
    let count = parse_usize(args, "--count", 1)?;
    let meta_len = parse_usize(args, "--meta-len", DEFAULT_META_LEN)?;
    let payload_len = parse_usize(args, "--payload-len", DEFAULT_PAYLOAD_LEN)?;
    let max_meta = parse_usize(args, "--max-meta", DEFAULT_MAX_META)?;
    let max_payload = parse_usize(args, "--max-payload", DEFAULT_MAX_PAYLOAD)?;
    let alignment = parse_usize(args, "--alignment", DEFAULT_ALIGNMENT)?;
    let buffer_size = parse_usize(args, "--buffer-size", 16)?;
    let seed = parse_u8(args, "--seed", 0x2A)?;
    let timeout_ms = parse_u64(args, "--timeout-ms", DEFAULT_TIMEOUT_MS)?;
    let wait_ready = parse_flag_values(args, "--wait-ready")?;
    let wait_done = parse_flag_values(args, "--wait-done")?;

    if !wait_ready.is_empty() {
        wait_for_files(&wait_ready, timeout_ms)?;
    }

    let cfg = ShmServiceConfig::new(service, max_meta, max_payload)
        .with_root_path(root)
        .with_payload_alignment(alignment)
        .with_subscriber_max_buffer_size(buffer_size);
    let mut publisher =
        Iceoryx2ShmPublisher::open_or_create(&cfg).map_err(|e| format!("publisher open: {e}"))?;
    publisher
        .update_connections()
        .map_err(|e| format!("publisher update_connections: {e}"))?;

    let pid = std::process::id();
    for idx in 0..count {
        let seq = u64::try_from(idx).map_err(|_| "frame count exceeds u64")?;
        let (meta, payload) = make_frame_bytes(meta_len, payload_len, seed, seq);
        let receipt = publisher
            .publish(&meta, &payload)
            .map_err(|e| format!("publish seq={seq} failed: {e}"))?;

        let offset = usize::try_from(receipt.header.payload_offset)
            .map_err(|_| "payload_offset exceeds usize")?;
        let gap = offset.saturating_sub(meta.len());
        let mut combined = Vec::with_capacity(offset.saturating_add(payload.len()));
        combined.extend_from_slice(&meta);
        combined.resize(meta.len().saturating_add(gap), 0u8);
        combined.extend_from_slice(&payload);

        println!(
            "PUB pid={pid} seq={} delivered={} version={} reserved_zero={} meta_len={} payload_offset={} payload_len={} alignment={} meta_hex={} payload_hex={} hex={}",
            receipt.frame_seq,
            receipt.delivered_subscribers,
            receipt.header.version,
            receipt.header.reserved == [0u8; 7],
            receipt.header.metadata_len,
            receipt.header.payload_offset,
            receipt.header.payload_len,
            receipt.header.alignment,
            encode_hex(&meta),
            encode_hex(&payload),
            encode_hex(&combined),
        );
    }
    let _ = std::io::stdout().flush();

    if !wait_done.is_empty() {
        // Keep publisher alive until subscriber processes confirm receipt (or timeout cleanly).
        let _ = wait_for_files(&wait_done, timeout_ms);
    }

    Ok(())
}

fn cmd_sub(args: &[String]) -> Result<(), String> {
    let root = parse_flag_value(args, "--root")?.ok_or("--root required")?;
    let service = parse_flag_value(args, "--service")?.ok_or("--service required")?;
    let expect_valid = parse_usize(args, "--expect-valid", 1)?;
    let expect_errors = parse_usize(args, "--expect-errors", 0)?;
    let max_meta = parse_usize(args, "--max-meta", DEFAULT_MAX_META)?;
    let max_payload = parse_usize(args, "--max-payload", DEFAULT_MAX_PAYLOAD)?;
    let alignment = parse_usize(args, "--alignment", DEFAULT_ALIGNMENT)?;
    let buffer_size = parse_usize(args, "--buffer-size", 16)?;
    let timeout_ms = parse_u64(args, "--timeout-ms", DEFAULT_TIMEOUT_MS)?;
    let ready_file = parse_flag_value(args, "--ready-file")?;
    let done_file = parse_flag_value(args, "--done-file")?;

    let cfg = ShmServiceConfig::new(service, max_meta, max_payload)
        .with_root_path(root)
        .with_payload_alignment(alignment)
        .with_subscriber_max_buffer_size(buffer_size);
    let subscriber =
        Iceoryx2ShmSubscriber::open_or_create(&cfg).map_err(|e| format!("subscriber open: {e}"))?;

    let pid = std::process::id();
    if let Some(rf) = ready_file {
        write_marker_file(rf, &format!("{pid}\n"))?;
    }

    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let mut valid_seen = 0usize;
    let mut errors_seen = 0usize;

    let outcome = loop {
        if valid_seen >= expect_valid && errors_seen >= expect_errors {
            break Ok(());
        }
        if Instant::now() >= deadline {
            break Err(format!(
                "subscriber pid={pid} timed out: valid={valid_seen}/{expect_valid}, errors={errors_seen}/{expect_errors}"
            ));
        }

        let _ = subscriber.update_connections();
        match subscriber.receive() {
            Ok(Some(sample)) => {
                valid_seen = valid_seen.saturating_add(1);
                let h = sample.header();
                println!(
                    "SUB_OK pid={pid} origin={:032x} version={} reserved_zero={} meta_len={} payload_offset={} payload_len={} alignment={} meta_hex={} payload_hex={} frame_hex={}",
                    sample.origin_publisher_id(),
                    h.version,
                    h.reserved == [0u8; 7],
                    h.metadata_len,
                    h.payload_offset,
                    h.payload_len,
                    h.alignment,
                    encode_hex(sample.metadata()),
                    encode_hex(sample.payload()),
                    encode_hex(sample.frame_bytes()),
                );
            }
            Ok(None) => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(TransportError::InvalidFrame(fe)) => {
                errors_seen = errors_seen.saturating_add(1);
                println!(
                    "SUB_ERR pid={pid} kind={} detail=\"{fe}\"",
                    classify_frame_error(fe)
                );
            }
            Err(other) => {
                break Err(format!("unexpected subscriber transport error: {other}"));
            }
        }
    };

    let _ = std::io::stdout().flush();
    if let Some(df) = done_file {
        let _ = write_marker_file(df, &format!("{pid}\n"));
    }
    outcome
}

fn validate_faulty_pub_segment_bounds(
    payload_alignment: usize,
    max_frame_bytes: usize,
    max_subscribers: usize,
    subscriber_max_buffer_size: usize,
    subscriber_max_borrowed_samples: usize,
    history_size: usize,
    max_loaned_samples: usize,
) -> Result<(), String> {
    const MAX_LAYOUT_SIZE: usize = isize::MAX.unsigned_abs();
    const STORAGE_HEADROOM: usize = 4096;

    let per_subscriber = subscriber_max_buffer_size
        .checked_add(subscriber_max_borrowed_samples)
        .ok_or("faulty-pub static sample count overflow")?;
    let sample_count = max_subscribers
        .checked_mul(per_subscriber)
        .and_then(|n| n.checked_add(history_size))
        .and_then(|n| n.checked_add(max_loaned_samples))
        .ok_or("faulty-pub static sample count overflow")?;
    if sample_count == 0 {
        return Err("faulty-pub static sample count must be non-zero".to_string());
    }

    let payload_bytes = max_frame_bytes
        .checked_mul(payload_alignment)
        .ok_or("faulty-pub chunk payload size overflow")?;
    let chunk_upper_bound = payload_bytes
        .checked_add(core::mem::size_of::<FaultyPeerHeader>())
        .and_then(|n| n.checked_add(payload_alignment))
        .and_then(|n| n.checked_add(STORAGE_HEADROOM))
        .ok_or("faulty-pub chunk layout size overflow")?;
    let segment_upper_bound = chunk_upper_bound
        .checked_mul(sample_count)
        .and_then(|n| n.checked_add(STORAGE_HEADROOM))
        .ok_or("faulty-pub static segment size overflow")?;
    if segment_upper_bound > MAX_LAYOUT_SIZE {
        return Err("faulty-pub static segment size exceeds maximum Layout bounds".to_string());
    }
    Ok(())
}

fn cmd_faulty_pub(args: &[String]) -> Result<(), String> {
    let root = parse_flag_value(args, "--root")?.ok_or("--root required")?;
    let service_name_str = parse_flag_value(args, "--service")?.ok_or("--service required")?;
    let max_meta = parse_usize(args, "--max-meta", DEFAULT_MAX_META)?;
    let max_payload = parse_usize(args, "--max-payload", DEFAULT_MAX_PAYLOAD)?;
    let alignment_val = parse_usize(args, "--alignment", 16)?;
    let timeout_ms = parse_u64(args, "--timeout-ms", DEFAULT_TIMEOUT_MS)?;
    let wait_ready = parse_flag_values(args, "--wait-ready")?;
    let wait_done = parse_flag_values(args, "--wait-done")?;

    let cfg = ShmServiceConfig::new(service_name_str, max_meta, max_payload)
        .with_root_path(root)
        .with_payload_alignment(alignment_val);
    if cfg.service_name.is_empty() {
        return Err("faulty-pub service_name must not be empty".to_string());
    }
    let max_frame_bytes = cfg
        .limits
        .validate()
        .map_err(|e| format!("faulty-pub invalid route limits: {e}"))?;
    validate_faulty_pub_segment_bounds(
        cfg.limits.payload_alignment,
        max_frame_bytes,
        cfg.max_subscribers,
        cfg.subscriber_max_buffer_size,
        cfg.subscriber_max_borrowed_samples,
        0,
        cfg.max_loaned_samples,
    )?;

    if !wait_ready.is_empty() {
        wait_for_files(&wait_ready, timeout_ms)?;
    }

    let mut iox_cfg = Config::default();
    let root_path = IoxPath::new(root.as_bytes()).map_err(|e| format!("bad root path: {e:?}"))?;
    iox_cfg.global.set_root_path(&root_path);

    let node = NodeBuilder::new()
        .config(&iox_cfg)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .map_err(|e| format!("faulty-pub node create: {e:?}"))?;

    let service_name =
        ServiceName::new(cfg.service_name).map_err(|e| format!("bad service name: {e:?}"))?;
    let alignment = Alignment::new(cfg.limits.payload_alignment).ok_or("invalid alignment")?;

    let service = node
        .service_builder(&service_name)
        .publish_subscribe::<[u8]>()
        .user_header::<FaultyPeerHeader>()
        .payload_alignment(alignment)
        .max_publishers(cfg.max_publishers)
        .max_subscribers(cfg.max_subscribers)
        .subscriber_max_buffer_size(cfg.subscriber_max_buffer_size)
        .subscriber_max_borrowed_samples(cfg.subscriber_max_borrowed_samples)
        .enable_safe_overflow(cfg.enable_safe_overflow)
        .open_or_create()
        .map_err(|e| format!("faulty-pub service open: {e:?}"))?;

    let static_cfg = service.static_config();
    let effective_align = static_cfg.message_type_details().payload.alignment();
    if effective_align < cfg.limits.payload_alignment {
        return Err(
            "faulty-pub existing service payload_alignment is smaller than requested".to_string(),
        );
    }
    let effective_limits = RouteLimits {
        payload_alignment: effective_align,
        ..cfg.limits
    };
    let _ = effective_limits
        .validate()
        .map_err(|e| format!("faulty-pub invalid effective service alignment: {e}"))?;
    validate_faulty_pub_segment_bounds(
        effective_align,
        max_frame_bytes,
        static_cfg.max_subscribers(),
        static_cfg.subscriber_max_buffer_size(),
        static_cfg.subscriber_max_borrowed_samples(),
        static_cfg.history_size(),
        cfg.max_loaned_samples,
    )?;

    let publisher = service
        .publisher_builder()
        .initial_max_slice_len(max_frame_bytes)
        .allocation_strategy(AllocationStrategy::Static)
        .max_loaned_samples(cfg.max_loaned_samples)
        .create()
        .map_err(|e| format!("faulty-pub publisher create: {e:?}"))?;
    publisher
        .update_connections()
        .map_err(|e| format!("faulty-pub update_connections: {e:?}"))?;

    let pid = std::process::id();
    let faults = [
        "ups1-bad-version",
        "nonzero-reserved",
        "bad-alignment-nonpow2",
        "bad-alignment-below-min",
        "payload-overlaps-metadata",
        "empty-metadata",
        "extent-exceeds-slice",
        "misaligned-payload-offset",
        "valid-sentinel",
    ];

    for (idx, fault) in faults.iter().enumerate() {
        let seq = u64::try_from(idx).map_err(|_| "seq overflow")?;
        let (hdr, region) = match *fault {
            "ups1-bad-version" => {
                // Retired UPS1 byte 0 = 0x55 ('U'), refused at Check 1 (`UnsupportedVersion`).
                let (meta, payload) =
                    make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
                let mut combined = Vec::with_capacity(meta.len() + payload.len());
                combined.extend_from_slice(&meta);
                combined.extend_from_slice(&payload);
                let hdr = FaultyPeerHeader {
                    version: b'U',
                    reserved: [b'P', b'S', b'1', 0x01, 0x01, 0x02, 0x01],
                    metadata_len: 32,
                    payload_offset: 32,
                    payload_len: 96,
                    alignment: 16,
                };
                (hdr, combined)
            }
            "nonzero-reserved" => {
                let (meta, payload) =
                    make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
                let mut combined = Vec::with_capacity(meta.len() + payload.len());
                combined.extend_from_slice(&meta);
                combined.extend_from_slice(&payload);
                let hdr = FaultyPeerHeader {
                    version: 0,
                    reserved: [0, 0, 0, 0, 0, 0, 0x01],
                    metadata_len: 32,
                    payload_offset: 32,
                    payload_len: 96,
                    alignment: 16,
                };
                (hdr, combined)
            }
            "bad-alignment-nonpow2" => {
                let (meta, payload) =
                    make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
                let mut combined = Vec::with_capacity(meta.len() + payload.len());
                combined.extend_from_slice(&meta);
                combined.extend_from_slice(&payload);
                let hdr = FaultyPeerHeader::from(UProtocolShmHeader::new(32, 32, 96, 12));
                (hdr, combined)
            }
            "bad-alignment-below-min" => {
                let (meta, payload) =
                    make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
                let mut combined = Vec::with_capacity(meta.len() + payload.len());
                combined.extend_from_slice(&meta);
                combined.extend_from_slice(&payload);
                let hdr = FaultyPeerHeader::from(UProtocolShmHeader::new(32, 32, 96, 8));
                (hdr, combined)
            }
            "payload-overlaps-metadata" => {
                let (meta, payload) =
                    make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
                let mut combined = Vec::with_capacity(meta.len() + payload.len());
                combined.extend_from_slice(&meta);
                combined.extend_from_slice(&payload);
                let hdr = FaultyPeerHeader::from(UProtocolShmHeader::new(32, 16, 96, 16));
                (hdr, combined)
            }
            "empty-metadata" => {
                let (meta, payload) =
                    make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
                let mut combined = Vec::with_capacity(meta.len() + payload.len());
                combined.extend_from_slice(&meta);
                combined.extend_from_slice(&payload);
                let hdr = FaultyPeerHeader::from(UProtocolShmHeader::new(0, 16, 96, 16));
                (hdr, combined)
            }
            "extent-exceeds-slice" => {
                let (meta, payload) =
                    make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
                let mut combined = Vec::with_capacity(meta.len() + payload.len());
                combined.extend_from_slice(&meta);
                combined.extend_from_slice(&payload);
                // 32 + 97 = 129 > 128 actual slice bytes.
                let hdr = FaultyPeerHeader::from(UProtocolShmHeader::new(32, 32, 97, 16));
                (hdr, combined)
            }
            "misaligned-payload-offset" => {
                // Service has alignment=16 (`base % 16 == 0`), so offset=12 fails Check 7.
                let region = vec![0xAAu8; 22];
                let hdr = FaultyPeerHeader::from(UProtocolShmHeader::new(5, 12, 6, 16));
                (hdr, region)
            }
            "valid-sentinel" => {
                // Exact `proto1` `v0_aligned_gap` frame (meta=5, gap=11 zeroes, payload=6, align=16).
                let region = vec![
                    0x4D, 0x45, 0x54, 0x41, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                    0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE,
                ];
                let hdr = FaultyPeerHeader::from(UProtocolShmHeader::new(5, 16, 6, 16));
                (hdr, region)
            }
            other => return Err(format!("unknown fault case: {other}")),
        };

        let mut sample = publisher
            .loan_slice(region.len())
            .map_err(|e| format!("faulty-pub loan_slice ({fault}): {e:?}"))?;
        sample.payload_mut().copy_from_slice(&region);
        *sample.user_header_mut() = hdr;
        let delivered = sample
            .send()
            .map_err(|e| format!("faulty-pub send ({fault}): {e:?}"))?;

        println!("FAULTY_PUB pid={pid} case={fault} seq={seq} delivered={delivered}");
    }
    let _ = std::io::stdout().flush();

    if !wait_done.is_empty() {
        let _ = wait_for_files(&wait_done, timeout_ms);
    }

    Ok(())
}

fn cmd_bench(args: &[String]) -> Result<(), String> {
    let frames = parse_usize(args, "--frames", 32)?;
    let meta_len = parse_usize(args, "--meta-len", DEFAULT_META_LEN)?;
    let payload_len = parse_usize(args, "--payload-len", DEFAULT_PAYLOAD_LEN)?;
    let alignment = parse_usize(args, "--alignment", DEFAULT_ALIGNMENT)?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let base = format!("/tmp/up-iox2-bench-{}-{nanos}", std::process::id());
    let root = format!("{base}/shm");
    let ready = format!("{base}/sync/sub.ready");
    let done = format!("{base}/sync/sub.done");
    let exe = env::current_exe().map_err(|e| format!("current_exe: {e}"))?;

    let start = Instant::now();
    let buffer_size = frames.max(16).to_string();
    let align_str = alignment.to_string();
    let sub_child = Command::new(&exe)
        .args([
            "sub",
            "--root",
            &root,
            "--service",
            "uprotocol/v0/bench/smoke",
            "--expect-valid",
            &frames.to_string(),
            "--max-meta",
            &meta_len.max(DEFAULT_MAX_META).to_string(),
            "--max-payload",
            &payload_len.max(DEFAULT_MAX_PAYLOAD).to_string(),
            "--alignment",
            &align_str,
            "--buffer-size",
            &buffer_size,
            "--ready-file",
            &ready,
            "--done-file",
            &done,
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn sub: {e}"))?;

    let pub_child = Command::new(&exe)
        .args([
            "pub",
            "--root",
            &root,
            "--service",
            "uprotocol/v0/bench/smoke",
            "--count",
            &frames.to_string(),
            "--meta-len",
            &meta_len.to_string(),
            "--payload-len",
            &payload_len.to_string(),
            "--max-meta",
            &meta_len.max(DEFAULT_MAX_META).to_string(),
            "--max-payload",
            &payload_len.max(DEFAULT_MAX_PAYLOAD).to_string(),
            "--alignment",
            &align_str,
            "--buffer-size",
            &buffer_size,
            "--wait-ready",
            &ready,
            "--wait-done",
            &done,
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn pub: {e}"))?;

    let sub_out = sub_child
        .wait_with_output()
        .map_err(|e| format!("wait sub: {e}"))?;
    let pub_out = pub_child
        .wait_with_output()
        .map_err(|e| format!("wait pub: {e}"))?;
    let elapsed_us = start.elapsed().as_micros();
    let _ = fs::remove_dir_all(&base);

    if !sub_out.status.success() {
        return Err(format!(
            "bench sub failed: {}",
            String::from_utf8_lossy(&sub_out.stderr)
        ));
    }
    if !pub_out.status.success() {
        return Err(format!(
            "bench pub failed: {}",
            String::from_utf8_lossy(&pub_out.stderr)
        ));
    }

    println!(
        "BENCH_OK frames={frames} frame_bytes={} elapsed_us={elapsed_us}",
        meta_len.saturating_add(payload_len)
    );
    Ok(())
}
