// SPDX-License-Identifier: Apache-2.0
//! Live shared-memory observation tests for unsent `LoanedFrame::drop` volatile whole-slot scrub.
//!
//! Uses only the public API of `up-transport-iceoryx2` (plus a raw `iceoryx2 = "=0.11.0"` control
//! test) to observe the live Linux POSIX shared-memory backing segment (`/dev/shm/*_<pub_id>.data`)
//! before and immediately after dropping an unsent `LoanedFrame`.

#![deny(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use iceoryx2::config::Config;
use iceoryx2::node::NodeBuilder;
use iceoryx2::prelude::{
    Alignment, AllocationStrategy, Path as IoxPath, SemanticString, ServiceName,
    SignalHandlingMode, ipc,
};
use up_transport_iceoryx2::{
    Iceoryx2ShmPublisher, Iceoryx2ShmSubscriber, ShmServiceConfig, UProtocolShmHeader,
};

struct TempShmRoot {
    root: String,
}

impl TempShmRoot {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = format!(
            "/tmp/up-iox2-scrub-it-{label}-{}-{nanos}",
            std::process::id()
        );
        Self { root }
    }
}

impl Drop for TempShmRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn find_publisher_shm_data_file(pub_id: u128) -> Result<PathBuf, String> {
    let suffix = format!("_{pub_id}.data");
    let entries = fs::read_dir("/dev/shm").map_err(|e| format!("read_dir(/dev/shm): {e}"))?;
    for entry in entries.flatten() {
        if let Some(name) = entry.file_name().to_str()
            && name.ends_with(&suffix)
        {
            return Ok(entry.path());
        }
    }
    Err(format!(
        "publisher data segment ending with `{suffix}` not found in /dev/shm"
    ))
}

fn make_nonzero_canary(seed: u8) -> ([u8; 32], [u8; 96], [u8; 128]) {
    let mut meta = [0u8; 32];
    for (idx, b) in meta.iter_mut().enumerate() {
        let raw = u8::try_from(idx.wrapping_mul(5).wrapping_add(0x23) & 0xFF).unwrap_or(1);
        *b = (raw ^ seed) | 0x01;
    }
    let mut payload = [0u8; 96];
    for (idx, b) in payload.iter_mut().enumerate() {
        // Distinct non-zero pattern across both prefix and tail regions.
        let region_tag = if idx < 24 { 0x51u8 } else { 0xA7u8 };
        let raw = u8::try_from(idx.wrapping_mul(9).wrapping_add(usize::from(region_tag)) & 0xFF)
            .unwrap_or(1);
        *b = (raw ^ seed) | 0x01;
    }
    let mut combined = [0u8; 128];
    if let Some((m, p)) = combined.split_at_mut_checked(32) {
        m.copy_from_slice(&meta);
        p.copy_from_slice(&payload);
    }
    (meta, payload, combined)
}

#[test]
fn one_slot_pool_unsent_loan_drop_wipes_live_shm_and_preserves_sent_sample() -> Result<(), String> {
    let tmp = TempShmRoot::new("public-api");
    let cfg = ShmServiceConfig::new("uprotocol/v0/shm/unsent_scrub_1slot", 32, 96)
        .with_root_path(&tmp.root)
        .with_max_publishers(1)
        .with_max_subscribers(1)
        .with_max_loaned_samples(1)
        .with_subscriber_max_buffer_size(1)
        .with_subscriber_max_borrowed_samples(1);

    let sub = Iceoryx2ShmSubscriber::open_or_create(&cfg).map_err(|e| format!("sub open: {e}"))?;
    let mut pub_port =
        Iceoryx2ShmPublisher::open_or_create(&cfg).map_err(|e| format!("pub open: {e}"))?;
    pub_port
        .update_connections()
        .map_err(|e| format!("pub update_connections: {e}"))?;
    sub.update_connections()
        .map_err(|e| format!("sub update_connections: {e}"))?;

    // Calibration send via public API to obtain the publisher's exact 128-bit `origin_publisher_id`
    // and map it to `/dev/shm/*_<pub_id>.data`, then drop the sample so the pool is idle.
    let cal_receipt = pub_port
        .publish(b"calM", b"calP")
        .map_err(|e| format!("calibration publish: {e}"))?;
    assert_eq!(cal_receipt.delivered_subscribers, 1);
    assert_eq!(cal_receipt.header, UProtocolShmHeader::new(4, 4, 4, 1));
    let pub_id = {
        let cal_rx = sub
            .receive()
            .map_err(|e| format!("calibration receive: {e}"))?
            .ok_or_else(|| "missing calibration sample".to_string())?;
        cal_rx.origin_publisher_id()
    };

    let shm_path = find_publisher_shm_data_file(pub_id)?;
    let pid_seed = u8::try_from(std::process::id() & 0x7F).unwrap_or(1) | 0x01;
    let (canary_meta, canary_payload, full_canary) = make_nonzero_canary(pid_seed);
    assert!(full_canary.iter().all(|&b| b != 0));

    let canary_offset: usize;
    {
        let mut unsent = pub_port
            .loan_frame(32, 96)
            .map_err(|e| format!("unsent loan_frame: {e}"))?;
        unsent.metadata_mut().copy_from_slice(&canary_meta);
        unsent.payload_mut().copy_from_slice(&canary_payload);

        // Before drop, the exact 128-byte non-zero canary MUST be visible in `/dev/shm`.
        let shm_before = fs::read(&shm_path).map_err(|e| format!("read shm before drop: {e}"))?;
        canary_offset = find_subslice(&shm_before, &full_canary)
            .ok_or_else(|| "canary not found in live SHM before drop".to_string())?;
    }
    // `unsent` dropped without calling `send()`.
    assert!(
        sub.receive()
            .map_err(|e| format!("receive after unsent drop: {e}"))?
            .is_none(),
        "unsent LoanedFrame must never be delivered"
    );

    // Immediately after `LoanedFrame::drop` (BEFORE any subsequent loan!), the exact same
    // 128-byte region in `/dev/shm/*_<pub_id>.data` MUST be zeroed and canary-free.
    let shm_after = fs::read(&shm_path).map_err(|e| format!("read shm after drop: {e}"))?;
    let wiped = shm_after
        .get(canary_offset..canary_offset.saturating_add(128))
        .ok_or_else(|| "canary_offset out of range after drop".to_string())?;
    assert_eq!(
        wiped, &[0u8; 128],
        "unsent LoanedFrame::drop did not wipe all 128 loaned bytes in live SHM"
    );
    assert!(
        find_subslice(&shm_after, &full_canary).is_none(),
        "canary pattern remained in live SHM after unsent LoanedFrame::drop"
    );

    // Immediately loan the recycled 1-slot frame via public API, confirm all loaned bytes are
    // zeroed, then populate and send a real `v0` frame to prove normal delivery works and sent
    // samples (both 40-byte `v0` header and payload) are NEVER scrubbed or mutated while borrowed.
    let (sent_meta, sent_payload, sent_full) = make_nonzero_canary(pid_seed ^ 0x3C);
    let receipt = {
        let mut recycled = pub_port
            .loan_frame(32, 96)
            .map_err(|e| format!("recycled loan_frame: {e}"))?;
        assert_eq!(recycled.metadata_mut(), &[0u8; 32]);
        assert_eq!(recycled.payload_mut(), &[0u8; 96]);
        recycled.metadata_mut().copy_from_slice(&sent_meta);
        recycled.payload_mut().copy_from_slice(&sent_payload);
        recycled.send().map_err(|e| format!("recycled send: {e}"))?
    };
    assert_eq!(receipt.delivered_subscribers, 1);
    assert_eq!(receipt.header, UProtocolShmHeader::new(32, 32, 96, 1));
    let received = sub
        .receive()
        .map_err(|e| format!("real receive: {e}"))?
        .ok_or_else(|| "missing real sample".to_string())?;
    assert_eq!(received.header(), &receipt.header);
    assert_eq!(received.metadata(), &sent_meta);
    assert_eq!(received.payload(), &sent_payload);

    let sent_hdr_bytes = receipt.header.to_native_bytes();
    let shm_sent = fs::read(&shm_path).map_err(|e| format!("read shm while borrowed: {e}"))?;
    assert!(
        find_subslice(&shm_sent, &sent_hdr_bytes).is_some(),
        "sent 40-byte v0 header must remain intact in live SHM while borrowed by subscriber"
    );
    assert!(
        find_subslice(&shm_sent, &sent_full).is_some(),
        "sent sample bytes must remain intact in live SHM while borrowed by subscriber"
    );

    // Dropping a new unsent loan while `received` is still borrowed must not touch `received`.
    {
        let mut unsent_while_borrowed = pub_port
            .loan_frame(32, 96)
            .map_err(|e| format!("loan_frame while borrowed: {e}"))?;
        unsent_while_borrowed.metadata_mut().fill(0xFE);
        unsent_while_borrowed.payload_mut().fill(0xED);
    }
    assert_eq!(received.header(), &receipt.header);
    assert_eq!(received.metadata(), &sent_meta);
    assert_eq!(received.payload(), &sent_payload);

    Ok(())
}

#[test]
fn raw_iceoryx2_without_scrub_retains_canary_and_recycles_same_slot() -> Result<(), String> {
    // Control test proving that stock `iceoryx2 = "=0.11.0"` does NOT wipe unsent chunks on
    // `SampleMut::drop` and LIFO-recycles the exact same slot on `loan_slice_uninit`, confirming
    // our `/dev/shm` probe observes drop-time scrubbing rather than middleware zero-on-drop.
    let tmp = TempShmRoot::new("raw-control");
    let mut iox_cfg = Config::default();
    let root_path =
        IoxPath::new(tmp.root.as_bytes()).map_err(|e| format!("bad root path: {e:?}"))?;
    iox_cfg.global.set_root_path(&root_path);

    let node = NodeBuilder::new()
        .config(&iox_cfg)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .map_err(|e| format!("node create: {e:?}"))?;

    let svc_name = ServiceName::new("uprotocol/v0/shm/raw_iox2_scrub_control")
        .map_err(|e| format!("service name: {e:?}"))?;
    let align = Alignment::new(1).ok_or_else(|| "alignment 1 failed".to_string())?;
    let service = node
        .service_builder(&svc_name)
        .publish_subscribe::<[u8]>()
        .user_header::<UProtocolShmHeader>()
        .payload_alignment(align)
        .max_publishers(1)
        .max_subscribers(1)
        .subscriber_max_buffer_size(1)
        .subscriber_max_borrowed_samples(1)
        .enable_safe_overflow(false)
        .open_or_create()
        .map_err(|e| format!("service open: {e:?}"))?;

    let publisher = service
        .publisher_builder()
        .initial_max_slice_len(128)
        .allocation_strategy(AllocationStrategy::Static)
        .max_loaned_samples(1)
        .create()
        .map_err(|e| format!("publisher create: {e:?}"))?;

    let shm_path = find_publisher_shm_data_file(publisher.id().value())?;
    let pid_seed = u8::try_from(std::process::id() & 0x7F).unwrap_or(1) | 0x01;
    let (_m, _p, canary) = make_nonzero_canary(pid_seed ^ 0x55);

    let orig_addr: usize;
    let canary_offset: usize;
    {
        let mut raw_sample = publisher
            .loan_slice(128)
            .map_err(|e| format!("raw loan_slice: {e:?}"))?;
        raw_sample.payload_mut().copy_from_slice(&canary);
        orig_addr = raw_sample.payload().as_ptr().addr();
        let shm_before = fs::read(&shm_path).map_err(|e| format!("read raw shm before: {e}"))?;
        canary_offset = find_subslice(&shm_before, &canary)
            .ok_or_else(|| "raw canary not found before drop".to_string())?;
    }

    // Without `LoanedFrame::drop`'s volatile scrub, stock `iceoryx2` leaves the canary intact
    // in `/dev/shm` after drop.
    let shm_after_drop = fs::read(&shm_path).map_err(|e| format!("read raw shm after: {e}"))?;
    let retained = shm_after_drop
        .get(canary_offset..canary_offset.saturating_add(128))
        .ok_or_else(|| "canary_offset out of range".to_string())?;
    assert_eq!(
        retained, &canary,
        "control check: stock iceoryx2 SampleMut::drop leaves unsent canary bytes in SHM"
    );

    // `loan_slice_uninit(128)` LIFO-reuses the exact same SHM chunk address without zeroing it.
    {
        let reloan_uninit = publisher
            .loan_slice_uninit(128)
            .map_err(|e| format!("raw loan_slice_uninit: {e:?}"))?;
        assert_eq!(
            reloan_uninit.payload().as_ptr().addr(),
            orig_addr,
            "stock iceoryx2 LIFO-recycles the exact same chunk on loan_slice_uninit"
        );
        let shm_during_uninit =
            fs::read(&shm_path).map_err(|e| format!("read raw shm during uninit: {e}"))?;
        let still_canary = shm_during_uninit
            .get(canary_offset..canary_offset.saturating_add(128))
            .ok_or_else(|| "canary_offset out of range".to_string())?;
        assert_eq!(
            still_canary, &canary,
            "stock iceoryx2 loan_slice_uninit does not zero recycled payload bytes"
        );
    }

    // By contrast, `loan_slice(128)` DOES zero-initialize `0..128` on the subsequent loan,
    // explaining why probing via `loan_frame()` alone cannot distinguish drop-scrub from re-loan init.
    {
        let reloan_init = publisher
            .loan_slice(128)
            .map_err(|e| format!("raw second loan_slice: {e:?}"))?;
        assert_eq!(reloan_init.payload().as_ptr().addr(), orig_addr);
        assert_eq!(reloan_init.payload(), &[0u8; 128]);
    }

    Ok(())
}
