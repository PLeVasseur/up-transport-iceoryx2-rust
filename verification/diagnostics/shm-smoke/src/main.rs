// SPDX-License-Identifier: Apache-2.0
//! Real multi-process shared-memory CLI helper (`up-iox2-bench`) for `up-transport-iceoryx2`.
//!
//! Subcommands:
//! - `pub`: publishes deterministic serialized frames over `Iceoryx2ShmPublisher`.
//! - `sub`: attaches an `Iceoryx2ShmSubscriber`, signals readiness, receives and prints frames.
//! - `faulty-pub`: independent raw `iceoryx2 = "=0.11.0"` peer injecting corrupted headers/payloads.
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
    Alignment, AllocationStrategy, Path as IoxPath, SemanticString, ServiceName,
    SignalHandlingMode, ZeroCopySend, ipc,
};
use up_transport_iceoryx2::{
    FLAG_CRC64_XZ, FrameError, Iceoryx2ShmPublisher, Iceoryx2ShmSubscriber, ShmServiceConfig,
    TransportError, UP_SHM_MAGIC, UP_SHM_VERSION, UProtocolShmHeader, compute_frame_crc64,
};

const DEFAULT_META_LEN: usize = 32;
const DEFAULT_PAYLOAD_LEN: usize = 96;
const DEFAULT_MAX_META: usize = 64;
const DEFAULT_MAX_PAYLOAD: usize = 256;
const DEFAULT_TIMEOUT_MS: u64 = 3000;

/// Independent wire-compatible 40-byte header used ONLY by `faulty-pub` to simulate a separate
/// peer process writing corrupted headers or corrupted payload bytes over raw `iceoryx2` IPC.
// SAFETY: `#[derive(ZeroCopySend)]` emits `unsafe impl ZeroCopySend` for this `#[repr(C)]`
// POD struct matching `UProtocolShmHeader`'s exact 40-byte, 8-aligned layout and type name.
#[allow(unsafe_code)]
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[type_name("uprotocol.shm.UProtocolShmHeader.v1")]
struct FaultyPeerHeader {
    magic: [u8; 4],
    version: u8,
    flags: u8,
    encoding_id: u16,
    metadata_len: u32,
    payload_len: u32,
    frame_seq: u64,
    frame_crc64: u64,
    reserved: u64,
}

const _: () = assert!(
    core::mem::size_of::<FaultyPeerHeader>() == core::mem::size_of::<UProtocolShmHeader>()
        && core::mem::align_of::<FaultyPeerHeader>() == core::mem::align_of::<UProtocolShmHeader>()
);

impl From<UProtocolShmHeader> for FaultyPeerHeader {
    fn from(h: UProtocolShmHeader) -> Self {
        Self {
            magic: h.magic,
            version: h.version,
            flags: h.flags,
            encoding_id: h.encoding_id,
            metadata_len: h.metadata_len,
            payload_len: h.payload_len,
            frame_seq: h.frame_seq,
            frame_crc64: h.frame_crc64,
            reserved: h.reserved,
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

fn parse_u16(args: &[String], key: &str, default: u16) -> Result<u16, String> {
    match parse_flag_value(args, key)? {
        Some(raw) => raw
            .parse::<u16>()
            .map_err(|_| format!("invalid u16 for {key}: {raw}")),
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
        FrameError::InvalidMagic { .. } => "InvalidMagic",
        FrameError::UnsupportedVersion { .. } => "UnsupportedVersion",
        FrameError::InvalidFlags { .. } => "InvalidFlags",
        FrameError::NonZeroReserved { .. } => "NonZeroReserved",
        FrameError::SliceLengthUnrepresentable { .. } => "SliceLengthUnrepresentable",
        FrameError::SliceExceedsRouteMax { .. } => "SliceExceedsRouteMax",
        FrameError::MetadataExceedsMax { .. } => "MetadataExceedsMax",
        FrameError::PayloadExceedsMax { .. } => "PayloadExceedsMax",
        FrameError::LengthOverflow => "LengthOverflow",
        FrameError::LengthMismatch { .. } => "LengthMismatch",
        FrameError::ChecksumMismatch { .. } => "ChecksumMismatch",
        FrameError::UnexpectedChecksum { .. } => "UnexpectedChecksum",
    }
}

fn cmd_pub(args: &[String]) -> Result<(), String> {
    let root = parse_flag_value(args, "--root")?.ok_or("--root required")?;
    let service = parse_flag_value(args, "--service")?.ok_or("--service required")?;
    let count = parse_usize(args, "--count", 1)?;
    let encoding_id = parse_u16(args, "--encoding", 0x0001)?;
    let meta_len = parse_usize(args, "--meta-len", DEFAULT_META_LEN)?;
    let payload_len = parse_usize(args, "--payload-len", DEFAULT_PAYLOAD_LEN)?;
    let max_meta = parse_usize(args, "--max-meta", DEFAULT_MAX_META)?;
    let max_payload = parse_usize(args, "--max-payload", DEFAULT_MAX_PAYLOAD)?;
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
            .publish(encoding_id, &meta, &payload)
            .map_err(|e| format!("publish seq={seq} failed: {e}"))?;

        let mut combined = Vec::with_capacity(meta_len.saturating_add(payload_len));
        combined.extend_from_slice(&meta);
        combined.extend_from_slice(&payload);

        println!(
            "PUB pid={pid} seq={} delivered={} encoding={} meta_len={} payload_len={} crc64={:016x} flags={} version={} reserved={} hex={}",
            receipt.frame_seq,
            receipt.delivered_subscribers,
            receipt.header.encoding_id,
            receipt.header.metadata_len,
            receipt.header.payload_len,
            receipt.header.frame_crc64,
            receipt.header.flags,
            receipt.header.version,
            receipt.header.reserved,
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
    let buffer_size = parse_usize(args, "--buffer-size", 16)?;
    let timeout_ms = parse_u64(args, "--timeout-ms", DEFAULT_TIMEOUT_MS)?;
    let ready_file = parse_flag_value(args, "--ready-file")?;
    let done_file = parse_flag_value(args, "--done-file")?;

    let cfg = ShmServiceConfig::new(service, max_meta, max_payload)
        .with_root_path(root)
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
                    "SUB_OK pid={pid} seq={} origin={:032x} encoding={} meta_len={} payload_len={} crc64={:016x} flags={} version={} reserved={} meta_hex={} payload_hex={} frame_hex={}",
                    h.frame_seq,
                    sample.origin_publisher_id(),
                    h.encoding_id,
                    h.metadata_len,
                    h.payload_len,
                    h.frame_crc64,
                    h.flags,
                    h.version,
                    h.reserved,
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

fn cmd_faulty_pub(args: &[String]) -> Result<(), String> {
    let root = parse_flag_value(args, "--root")?.ok_or("--root required")?;
    let service_name_str = parse_flag_value(args, "--service")?.ok_or("--service required")?;
    let max_meta = parse_usize(args, "--max-meta", DEFAULT_MAX_META)?;
    let max_payload = parse_usize(args, "--max-payload", DEFAULT_MAX_PAYLOAD)?;
    let timeout_ms = parse_u64(args, "--timeout-ms", DEFAULT_TIMEOUT_MS)?;
    let wait_ready = parse_flag_values(args, "--wait-ready")?;
    let wait_done = parse_flag_values(args, "--wait-done")?;

    if !wait_ready.is_empty() {
        wait_for_files(&wait_ready, timeout_ms)?;
    }

    let max_frame_bytes = max_meta
        .checked_add(max_payload)
        .ok_or("max frame bytes overflow")?;

    let mut iox_cfg = Config::default();
    let root_path = IoxPath::new(root.as_bytes()).map_err(|e| format!("bad root path: {e:?}"))?;
    iox_cfg.global.set_root_path(&root_path);

    let node = NodeBuilder::new()
        .config(&iox_cfg)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .map_err(|e| format!("faulty-pub node create: {e:?}"))?;

    let service_name =
        ServiceName::new(service_name_str).map_err(|e| format!("bad service name: {e:?}"))?;
    let alignment = Alignment::new(8).ok_or("invalid alignment")?;

    let service = node
        .service_builder(&service_name)
        .publish_subscribe::<[u8]>()
        .user_header::<FaultyPeerHeader>()
        .payload_alignment(alignment)
        .max_publishers(4)
        .max_subscribers(8)
        .subscriber_max_buffer_size(16)
        .subscriber_max_borrowed_samples(4)
        .enable_safe_overflow(false)
        .open_or_create()
        .map_err(|e| format!("faulty-pub service open: {e:?}"))?;

    let publisher = service
        .publisher_builder()
        .initial_max_slice_len(max_frame_bytes)
        .allocation_strategy(AllocationStrategy::Static)
        .max_loaned_samples(4)
        .create()
        .map_err(|e| format!("faulty-pub publisher create: {e:?}"))?;
    publisher
        .update_connections()
        .map_err(|e| format!("faulty-pub update_connections: {e:?}"))?;

    let pid = std::process::id();
    let faults = [
        "bad-magic",
        "bad-version",
        "bad-flags",
        "nonzero-reserved",
        "payload-exceeds-max",
        "length-mismatch",
        "flip-payload-bit",
        "valid-sentinel",
    ];

    for (idx, fault) in faults.iter().enumerate() {
        let seq = u64::try_from(idx).map_err(|_| "seq overflow")?;
        let (meta, payload) = make_frame_bytes(DEFAULT_META_LEN, DEFAULT_PAYLOAD_LEN, 0x51, seq);
        let mut combined = Vec::with_capacity(DEFAULT_META_LEN + DEFAULT_PAYLOAD_LEN);
        combined.extend_from_slice(&meta);
        combined.extend_from_slice(&payload);

        let mut hdr = UProtocolShmHeader {
            magic: UP_SHM_MAGIC,
            version: UP_SHM_VERSION,
            flags: FLAG_CRC64_XZ,
            encoding_id: 0x0009,
            metadata_len: u32::try_from(meta.len()).map_err(|_| "meta len")?,
            payload_len: u32::try_from(payload.len()).map_err(|_| "payload len")?,
            frame_seq: seq,
            frame_crc64: 0,
            reserved: 0,
        };
        hdr.frame_crc64 = compute_frame_crc64(&hdr, &meta, &payload);

        match *fault {
            "bad-magic" => hdr.magic[0] ^= 0x01,
            "bad-version" => hdr.version = 99,
            "bad-flags" => hdr.flags = 0x80,
            "nonzero-reserved" => hdr.reserved = 0xDEAD_BEEF,
            "payload-exceeds-max" => {
                hdr.payload_len = u32::try_from(max_payload.saturating_add(16))
                    .map_err(|_| "payload_len overflow")?;
            }
            "length-mismatch" => {
                hdr.payload_len = hdr.payload_len.saturating_sub(1);
            }
            "flip-payload-bit" => {
                if let Some(b) = combined.get_mut(DEFAULT_META_LEN) {
                    *b ^= 0x01;
                }
            }
            "valid-sentinel" => {}
            _ => {}
        }

        let mut sample = publisher
            .loan_slice(combined.len())
            .map_err(|e| format!("faulty-pub loan_slice ({fault}): {e:?}"))?;
        sample.payload_mut().copy_from_slice(&combined);
        *sample.user_header_mut() = FaultyPeerHeader::from(hdr);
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
    let sub_child = Command::new(&exe)
        .args([
            "sub",
            "--root",
            &root,
            "--service",
            "uprotocol/v1/bench/smoke",
            "--expect-valid",
            &frames.to_string(),
            "--max-meta",
            &meta_len.max(DEFAULT_MAX_META).to_string(),
            "--max-payload",
            &payload_len.max(DEFAULT_MAX_PAYLOAD).to_string(),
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
            "uprotocol/v1/bench/smoke",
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
