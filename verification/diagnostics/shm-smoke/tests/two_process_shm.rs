// SPDX-License-Identifier: Apache-2.0
//! Real multi-process shared-memory integration tests over `iceoryx2 = "=0.11.0"`.
//!
//! Every test spawns separate OS child processes (`up-iox2-bench`) communicating over a fresh
//! temporary iceoryx2 POSIX shared-memory namespace, verifying distinct OS PIDs, exact `v0`
//! layout and byte equality (both default `alignment = 1` with odd metadata and `alignment = 16`
//! with zeroed gap), 2-subscriber `M16` fan-out, and fail-closed typed refusals for malformed
//! `v0` headers (including retired `UPS1` byte 0 = `0x55`).

#![deny(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

const BIN: &str = env!("CARGO_BIN_EXE_up-iox2-bench");

struct TempShmDir {
    base: String,
    shm: String,
}

impl TempShmDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let base = format!("/tmp/up-iox2-it-{label}-{}-{nanos}", std::process::id());
        let shm = format!("{base}/shm");
        Self { base, shm }
    }

    fn sync_file(&self, name: &str) -> String {
        format!("{}/sync/{name}", self.base)
    }
}

impl Drop for TempShmDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.base);
    }
}

fn parse_kv_line(line: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for token in line.split_whitespace().skip(1) {
        if let Some((k, v)) = token.split_once('=') {
            map.insert(k.to_string(), v.to_string());
        }
    }
    map
}

fn get_field<'a>(map: &'a BTreeMap<String, String>, key: &str) -> Result<&'a str, String> {
    map.get(key)
        .map(String::as_str)
        .ok_or_else(|| format!("missing field `{key}` in {map:?}"))
}

#[test]
fn two_process_byte_identical_delivery() -> Result<(), String> {
    let dir = TempShmDir::new("2proc");
    let ready = dir.sync_file("sub.ready");
    let done = dir.sync_file("sub.done");
    let service = "uprotocol/v0/shm/two_process_delivery";

    // Default serialized route (`alignment = 1`) with odd 51-byte metadata (`REC-02` Defect #2)
    // and 77-byte payload (128 bytes total, zero gap).
    let sub = Command::new(BIN)
        .args([
            "sub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--expect-valid",
            "1",
            "--ready-file",
            &ready,
            "--done-file",
            &done,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn sub: {e}"))?;

    let pub_proc = Command::new(BIN)
        .args([
            "pub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--count",
            "1",
            "--meta-len",
            "51",
            "--payload-len",
            "77",
            "--seed",
            "19",
            "--wait-ready",
            &ready,
            "--wait-done",
            &done,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn pub: {e}"))?;

    let sub_out = sub
        .wait_with_output()
        .map_err(|e| format!("wait sub: {e}"))?;
    let pub_out = pub_proc
        .wait_with_output()
        .map_err(|e| format!("wait pub: {e}"))?;

    assert!(
        sub_out.status.success(),
        "subscriber process failed: stdout={} stderr={}",
        String::from_utf8_lossy(&sub_out.stdout),
        String::from_utf8_lossy(&sub_out.stderr),
    );
    assert!(
        pub_out.status.success(),
        "publisher process failed: stdout={} stderr={}",
        String::from_utf8_lossy(&pub_out.stdout),
        String::from_utf8_lossy(&pub_out.stderr),
    );

    let pub_stdout = String::from_utf8_lossy(&pub_out.stdout);
    let sub_stdout = String::from_utf8_lossy(&sub_out.stdout);
    let pub_line = pub_stdout
        .lines()
        .find(|l| l.starts_with("PUB "))
        .ok_or_else(|| format!("missing PUB line in {pub_stdout}"))?;
    let sub_line = sub_stdout
        .lines()
        .find(|l| l.starts_with("SUB_OK "))
        .ok_or_else(|| format!("missing SUB_OK line in {sub_stdout}"))?;

    let pub_kv = parse_kv_line(pub_line);
    let sub_kv = parse_kv_line(sub_line);

    let parent_pid = std::process::id().to_string();
    let pub_pid = get_field(&pub_kv, "pid")?;
    let sub_pid = get_field(&sub_kv, "pid")?;
    assert_ne!(
        pub_pid, sub_pid,
        "publisher and subscriber must be distinct OS processes"
    );
    assert_ne!(pub_pid, parent_pid);
    assert_ne!(sub_pid, parent_pid);
    println!("VERIFIED_2PROC parent_pid={parent_pid} pub_pid={pub_pid} sub_pid={sub_pid}");

    assert_eq!(get_field(&pub_kv, "delivered")?, "1");
    assert_eq!(get_field(&pub_kv, "seq")?, "0");
    assert_eq!(get_field(&sub_kv, "version")?, "0");
    assert_eq!(get_field(&sub_kv, "reserved_zero")?, "true");
    assert_eq!(get_field(&sub_kv, "meta_len")?, "51");
    assert_eq!(get_field(&sub_kv, "payload_offset")?, "51");
    assert_eq!(get_field(&sub_kv, "payload_len")?, "77");
    assert_eq!(get_field(&sub_kv, "alignment")?, "1");

    let pub_hex = get_field(&pub_kv, "hex")?;
    let sub_frame_hex = get_field(&sub_kv, "frame_hex")?;
    assert_eq!(pub_hex.len(), 256, "128-byte frame must be 256 hex chars");
    assert_eq!(
        pub_hex, sub_frame_hex,
        "128-byte frame must be byte-identical across OS processes"
    );

    let meta_hex = get_field(&sub_kv, "meta_hex")?;
    let payload_hex = get_field(&sub_kv, "payload_hex")?;
    assert_eq!(meta_hex.len(), 102);
    assert_eq!(payload_hex.len(), 154);
    assert_eq!(format!("{meta_hex}{payload_hex}"), sub_frame_hex);

    Ok(())
}

#[test]
fn two_process_aligned_gap_delivery() -> Result<(), String> {
    let dir = TempShmDir::new("2proc-gap");
    let ready = dir.sync_file("sub.ready");
    let done = dir.sync_file("sub.done");
    let service = "uprotocol/v0/shm/two_process_aligned_gap";

    let sub = Command::new(BIN)
        .args([
            "sub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--alignment",
            "16",
            "--expect-valid",
            "1",
            "--ready-file",
            &ready,
            "--done-file",
            &done,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn sub: {e}"))?;

    let pub_proc = Command::new(BIN)
        .args([
            "pub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--alignment",
            "16",
            "--count",
            "1",
            "--meta-len",
            "5",
            "--payload-len",
            "6",
            "--seed",
            "41",
            "--wait-ready",
            &ready,
            "--wait-done",
            &done,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn pub: {e}"))?;

    let sub_out = sub
        .wait_with_output()
        .map_err(|e| format!("wait sub: {e}"))?;
    let pub_out = pub_proc
        .wait_with_output()
        .map_err(|e| format!("wait pub: {e}"))?;

    assert!(
        sub_out.status.success(),
        "aligned-gap sub failed: stdout={} stderr={}",
        String::from_utf8_lossy(&sub_out.stdout),
        String::from_utf8_lossy(&sub_out.stderr),
    );
    assert!(
        pub_out.status.success(),
        "aligned-gap pub failed: stdout={} stderr={}",
        String::from_utf8_lossy(&pub_out.stdout),
        String::from_utf8_lossy(&pub_out.stderr),
    );

    let pub_stdout = String::from_utf8_lossy(&pub_out.stdout);
    let sub_stdout = String::from_utf8_lossy(&sub_out.stdout);
    let pub_kv = parse_kv_line(
        pub_stdout
            .lines()
            .find(|l| l.starts_with("PUB "))
            .ok_or_else(|| format!("missing PUB line in {pub_stdout}"))?,
    );
    let sub_kv = parse_kv_line(
        sub_stdout
            .lines()
            .find(|l| l.starts_with("SUB_OK "))
            .ok_or_else(|| format!("missing SUB_OK line in {sub_stdout}"))?,
    );

    assert_ne!(get_field(&pub_kv, "pid")?, get_field(&sub_kv, "pid")?);
    assert_eq!(get_field(&sub_kv, "version")?, "0");
    assert_eq!(get_field(&sub_kv, "reserved_zero")?, "true");
    assert_eq!(get_field(&sub_kv, "meta_len")?, "5");
    assert_eq!(get_field(&sub_kv, "payload_offset")?, "16");
    assert_eq!(get_field(&sub_kv, "payload_len")?, "6");
    assert_eq!(get_field(&sub_kv, "alignment")?, "16");
    assert_eq!(
        get_field(&sub_kv, "meta_hex")?,
        get_field(&pub_kv, "meta_hex")?
    );
    assert_eq!(
        get_field(&sub_kv, "payload_hex")?,
        get_field(&pub_kv, "payload_hex")?
    );
    // 5B meta + 11 zero gap bytes + 6B payload = 22 bytes = 44 hex chars.
    let frame_hex = get_field(&sub_kv, "frame_hex")?;
    assert_eq!(frame_hex, get_field(&pub_kv, "hex")?);
    assert_eq!(frame_hex.len(), 44);
    assert_eq!(
        frame_hex.get(10..32),
        Some("0000000000000000000000"),
        "11-byte alignment gap must be written as zeroes"
    );

    Ok(())
}

#[test]
fn two_subscriber_fanout_m16_foundation() -> Result<(), String> {
    let dir = TempShmDir::new("fanout");
    let ready1 = dir.sync_file("sub1.ready");
    let ready2 = dir.sync_file("sub2.ready");
    let done1 = dir.sync_file("sub1.done");
    let done2 = dir.sync_file("sub2.done");
    let service = "uprotocol/v0/shm/m16_fanout";

    let sub1 = Command::new(BIN)
        .args([
            "sub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--expect-valid",
            "2",
            "--ready-file",
            &ready1,
            "--done-file",
            &done1,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn sub1: {e}"))?;

    let sub2 = Command::new(BIN)
        .args([
            "sub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--expect-valid",
            "2",
            "--ready-file",
            &ready2,
            "--done-file",
            &done2,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn sub2: {e}"))?;

    let pub_proc = Command::new(BIN)
        .args([
            "pub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--count",
            "2",
            "--meta-len",
            "32",
            "--payload-len",
            "96",
            "--seed",
            "77",
            "--wait-ready",
            &ready1,
            "--wait-ready",
            &ready2,
            "--wait-done",
            &done1,
            "--wait-done",
            &done2,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn pub: {e}"))?;

    let sub1_out = sub1
        .wait_with_output()
        .map_err(|e| format!("wait sub1: {e}"))?;
    let sub2_out = sub2
        .wait_with_output()
        .map_err(|e| format!("wait sub2: {e}"))?;
    let pub_out = pub_proc
        .wait_with_output()
        .map_err(|e| format!("wait pub: {e}"))?;

    assert!(
        sub1_out.status.success(),
        "sub1 failed: {}",
        String::from_utf8_lossy(&sub1_out.stderr)
    );
    assert!(
        sub2_out.status.success(),
        "sub2 failed: {}",
        String::from_utf8_lossy(&sub2_out.stderr)
    );
    assert!(
        pub_out.status.success(),
        "pub failed: {}",
        String::from_utf8_lossy(&pub_out.stderr)
    );

    let pub_stdout = String::from_utf8_lossy(&pub_out.stdout);
    let sub1_stdout = String::from_utf8_lossy(&sub1_out.stdout);
    let sub2_stdout = String::from_utf8_lossy(&sub2_out.stdout);

    let pub_lines: Vec<BTreeMap<String, String>> = pub_stdout
        .lines()
        .filter(|l| l.starts_with("PUB "))
        .map(parse_kv_line)
        .collect();
    let sub1_lines: Vec<BTreeMap<String, String>> = sub1_stdout
        .lines()
        .filter(|l| l.starts_with("SUB_OK "))
        .map(parse_kv_line)
        .collect();
    let sub2_lines: Vec<BTreeMap<String, String>> = sub2_stdout
        .lines()
        .filter(|l| l.starts_with("SUB_OK "))
        .map(parse_kv_line)
        .collect();

    assert_eq!(pub_lines.len(), 2);
    assert_eq!(sub1_lines.len(), 2);
    assert_eq!(sub2_lines.len(), 2);

    let pub_first = pub_lines.first().ok_or("missing pub frame 0")?;
    let sub1_first = sub1_lines.first().ok_or("missing sub1 frame 0")?;
    let sub2_first = sub2_lines.first().ok_or("missing sub2 frame 0")?;
    let pub_pid = get_field(pub_first, "pid")?;
    let sub1_pid = get_field(sub1_first, "pid")?;
    let sub2_pid = get_field(sub2_first, "pid")?;
    assert_ne!(pub_pid, sub1_pid);
    assert_ne!(pub_pid, sub2_pid);
    assert_ne!(
        sub1_pid, sub2_pid,
        "both fan-out subscribers must be distinct OS processes"
    );
    println!("VERIFIED_FANOUT pub_pid={pub_pid} sub1_pid={sub1_pid} sub2_pid={sub2_pid}");

    for idx in 0..2 {
        let p = pub_lines.get(idx).ok_or("missing pub line")?;
        let s1 = sub1_lines.get(idx).ok_or("missing sub1 line")?;
        let s2 = sub2_lines.get(idx).ok_or("missing sub2 line")?;

        assert_eq!(get_field(p, "delivered")?, "2");
        assert_eq!(get_field(p, "seq")?, idx.to_string());
        assert_eq!(get_field(s1, "version")?, "0");
        assert_eq!(get_field(s2, "version")?, "0");
        assert_eq!(get_field(s1, "reserved_zero")?, "true");
        assert_eq!(get_field(s2, "reserved_zero")?, "true");

        let expected_hex = get_field(p, "hex")?;
        assert_eq!(get_field(s1, "frame_hex")?, expected_hex);
        assert_eq!(get_field(s2, "frame_hex")?, expected_hex);
    }

    Ok(())
}

#[test]
fn corrupted_frame_and_bad_header_refusal() -> Result<(), String> {
    let dir = TempShmDir::new("corrupt");
    let ready = dir.sync_file("sub.ready");
    let done = dir.sync_file("sub.done");
    let service = "uprotocol/v0/shm/corrupted_frame_refusal";

    let sub = Command::new(BIN)
        .args([
            "sub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--alignment",
            "16",
            "--expect-errors",
            "8",
            "--expect-valid",
            "1",
            "--ready-file",
            &ready,
            "--done-file",
            &done,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn sub: {e}"))?;

    let faulty_pub = Command::new(BIN)
        .args([
            "faulty-pub",
            "--root",
            &dir.shm,
            "--service",
            service,
            "--alignment",
            "16",
            "--wait-ready",
            &ready,
            "--wait-done",
            &done,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn faulty-pub: {e}"))?;

    let sub_out = sub
        .wait_with_output()
        .map_err(|e| format!("wait sub: {e}"))?;
    let pub_out = faulty_pub
        .wait_with_output()
        .map_err(|e| format!("wait faulty-pub: {e}"))?;

    assert!(
        sub_out.status.success(),
        "subscriber failed on corrupted peer input: stdout={} stderr={}",
        String::from_utf8_lossy(&sub_out.stdout),
        String::from_utf8_lossy(&sub_out.stderr),
    );
    assert!(
        pub_out.status.success(),
        "faulty-pub failed: stdout={} stderr={}",
        String::from_utf8_lossy(&pub_out.stdout),
        String::from_utf8_lossy(&pub_out.stderr),
    );

    let pub_stdout = String::from_utf8_lossy(&pub_out.stdout);
    let sub_stdout = String::from_utf8_lossy(&sub_out.stdout);

    let pub_first = pub_stdout
        .lines()
        .find(|l| l.starts_with("FAULTY_PUB "))
        .map(parse_kv_line)
        .ok_or_else(|| format!("missing FAULTY_PUB output: {pub_stdout}"))?;

    let err_kinds: Vec<String> = sub_stdout
        .lines()
        .filter(|l| l.starts_with("SUB_ERR "))
        .map(|l| {
            let kv = parse_kv_line(l);
            kv.get("kind").cloned().unwrap_or_default()
        })
        .collect();

    assert_eq!(
        err_kinds,
        vec![
            "UnsupportedVersion",
            "NonZeroReserved",
            "InvalidAlignment",
            "InvalidAlignment",
            "PayloadOverlapsMetadata",
            "EmptyMetadata",
            "ExtentExceedsSlice",
            "MisalignedPayload",
        ],
        "subscriber must cleanly refuse every malformed v0 header case in exact order"
    );

    let ok_line = sub_stdout
        .lines()
        .find(|l| l.starts_with("SUB_OK "))
        .map(parse_kv_line)
        .ok_or_else(|| format!("missing trailing valid sentinel SUB_OK in {sub_stdout}"))?;

    assert_ne!(get_field(&pub_first, "pid")?, get_field(&ok_line, "pid")?);
    assert_eq!(get_field(&ok_line, "version")?, "0");
    assert_eq!(get_field(&ok_line, "reserved_zero")?, "true");
    assert_eq!(get_field(&ok_line, "meta_len")?, "5");
    assert_eq!(get_field(&ok_line, "payload_offset")?, "16");
    assert_eq!(get_field(&ok_line, "payload_len")?, "6");
    assert_eq!(get_field(&ok_line, "alignment")?, "16");
    assert_eq!(get_field(&ok_line, "meta_hex")?, "4d45544105");
    assert_eq!(get_field(&ok_line, "payload_hex")?, "deadbeefcafe");
    println!(
        "VERIFIED_CORRUPT faulty_pub_pid={} sub_pid={} refused_cases={}",
        get_field(&pub_first, "pid")?,
        get_field(&ok_line, "pid")?,
        err_kinds.len(),
    );

    Ok(())
}

#[test]
fn cli_bench_smoke_runs_two_processes() -> Result<(), String> {
    let out = Command::new(BIN)
        .args([
            "bench",
            "--frames",
            "8",
            "--meta-len",
            "32",
            "--payload-len",
            "96",
        ])
        .output()
        .map_err(|e| format!("run bench: {e}"))?;

    assert!(
        out.status.success(),
        "bench failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("BENCH_OK frames=8 frame_bytes=128"),
        "unexpected bench output: {stdout}"
    );
    Ok(())
}

#[test]
fn faulty_pub_rejects_oversized_alignment_before_opening_iceoryx2() -> Result<(), String> {
    let dir = TempShmDir::new("faulty-align-reject");
    let oversized_align = (1usize << (usize::BITS - 2)).to_string();
    let out = Command::new(BIN)
        .args([
            "faulty-pub",
            "--root",
            &dir.shm,
            "--service",
            "uprotocol/v0/shm/faulty_oversized_align",
            "--max-meta",
            "1",
            "--max-payload",
            "0",
            "--alignment",
            &oversized_align,
        ])
        .output()
        .map_err(|e| format!("run faulty-pub oversized alignment: {e}"))?;

    assert!(
        !out.status.success(),
        "faulty-pub must reject oversized alignment before touching iceoryx2"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("faulty-pub invalid route limits"),
        "expected route-limit refusal on stderr, got: {stderr}"
    );
    Ok(())
}
