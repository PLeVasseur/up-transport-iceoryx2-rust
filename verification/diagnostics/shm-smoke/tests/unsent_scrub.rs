// SPDX-License-Identifier: Apache-2.0
//! Live shared-memory observation tests for `Tx::abort` whole-slot volatile scrub and generic
//! `up_core::{Tx, Rx}` roundtrip conformance strictly over the public API of
//! `up-transport-iceoryx2` (plus a raw `iceoryx2 = "=0.11.0"` control test).

#![deny(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use iceoryx2::config::Config;
use iceoryx2::node::NodeBuilder;
use iceoryx2::prelude::{
    Alignment, AllocationStrategy, Path as IoxPath, SemanticString, ServiceName,
    SignalHandlingMode, ZeroCopySend, ipc,
};
use up_core::frame::{AdmissionPath, DrainProfile, LoanAccessClass, TransportOrigin};
use up_core::lease::{ReleaseOutcome, SettledCommitError};
use up_core::{
    FrameMetaRef, RouteDirection, RouteHandle, RouteSetup, RouteSpec, Rx, Tx, UStatusCode,
};
use up_transport_iceoryx2::{
    Iceoryx2ShmPublisher, Iceoryx2ShmSubscriber, ShmServiceConfig, UProtocolShmHeader,
};
use up_transport_iceoryx2_diag_shm_smoke::{DiagAttrsCodec, build_diag_frame_meta, diag_topic};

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

fn find_shm_file_containing(needle: &[u8]) -> Result<(PathBuf, usize), String> {
    let entries = fs::read_dir("/dev/shm").map_err(|e| format!("read_dir(/dev/shm): {e}"))?;
    for entry in entries.flatten() {
        let path = entry.path();
        if let Some(name) = entry.file_name().to_str()
            && name.ends_with(".data")
            && let Ok(bytes) = fs::read(&path)
            && let Some(offset) = find_subslice(&bytes, needle)
        {
            return Ok((path, offset));
        }
    }
    Err("canary pattern not found in any /dev/shm/*.data segment".to_string())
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

fn make_nonzero_payload_canary(seed: u8) -> [u8; 96] {
    let mut payload = [0u8; 96];
    for (idx, b) in payload.iter_mut().enumerate() {
        let region_tag = if idx < 24 { 0x51u8 } else { 0xA7u8 };
        let raw = u8::try_from(idx.wrapping_mul(9).wrapping_add(usize::from(region_tag)) & 0xFF)
            .unwrap_or(1);
        *b = (raw ^ seed) | 0x01;
    }
    payload
}

struct RoundtripExpect<'a> {
    encoded_meta: &'a [u8],
    payload: &'a [u8],
    access: LoanAccessClass,
    drain_profile: DrainProfile,
    release: ReleaseOutcome,
}

fn generic_roundtrip<T: Tx, R: Rx>(
    egress: &mut T,
    ingress: &mut R,
    egress_route: RouteHandle,
    ingress_route: RouteHandle,
    expect: &RoundtripExpect<'_>,
) -> Result<(), SettledCommitError> {
    let profile = ingress
        .drain_profile(ingress_route)
        .map_err(SettledCommitError::not_exposed)?;
    assert_eq!(profile, expect.drain_profile);

    let mark = ingress.drain_mark();
    let lease = match ingress
        .poll(ingress_route, mark)
        .map_err(SettledCommitError::not_exposed)?
    {
        Some(lease) => lease,
        None => return Err(SettledCommitError::not_exposed(UStatusCode::NOT_FOUND)),
    };

    let raw_meta = match ingress.metadata_bytes(&lease) {
        Ok(raw) => raw,
        Err(s) => {
            let _ = ingress.release(lease);
            return Err(SettledCommitError::not_exposed(s));
        }
    };
    assert_eq!(raw_meta, Some(expect.encoded_meta));

    let meta = match ingress.meta(&lease) {
        Ok(meta) => meta,
        Err(s) => {
            let _ = ingress.release(lease);
            return Err(SettledCommitError::not_exposed(s));
        }
    };
    let evidence = match ingress.lease_evidence(&lease) {
        Ok(ev) => ev,
        Err(s) => {
            let _ = ingress.release(lease);
            return Err(SettledCommitError::not_exposed(s));
        }
    };
    assert!(evidence.is_valid());
    assert_ne!(evidence.payload_base, 0);
    assert_eq!(evidence.access_class, expect.access);

    match expect.access {
        LoanAccessClass::Held => {
            let borrowed = match ingress.payload(&lease) {
                Ok(Some(bytes)) => bytes,
                Ok(None) => {
                    let _ = ingress.release(lease);
                    return Err(SettledCommitError::not_exposed(UStatusCode::DATA_LOSS));
                }
                Err(s) => {
                    let _ = ingress.release(lease);
                    return Err(SettledCommitError::not_exposed(s));
                }
            };
            assert_eq!(borrowed, expect.payload);
        }
        LoanAccessClass::SourceAccess => {
            assert_eq!(
                ingress.payload(&lease),
                Err(UStatusCode::FAILED_PRECONDITION)
            );
        }
    }

    let reservation = match egress.reserve(egress_route, &meta, raw_meta) {
        Ok(res) => res,
        Err(s) => {
            let _ = ingress.release(lease);
            return Err(SettledCommitError::not_exposed(s));
        }
    };
    let copied = match egress.slot_mut(&reservation) {
        Ok(slot) => match ingress.copy_payload_into(&lease, slot) {
            Ok(Some(n)) => n,
            Ok(None) => {
                let _ = egress.abort(reservation);
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(UStatusCode::DATA_LOSS));
            }
            Err(s) => {
                let _ = egress.abort(reservation);
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(s));
            }
        },
        Err(s) => {
            let _ = egress.abort(reservation);
            let _ = ingress.release(lease);
            return Err(SettledCommitError::not_exposed(s));
        }
    };
    let written = match u32::try_from(copied) {
        Ok(n) => n,
        Err(_) => {
            let _ = egress.abort(reservation);
            let _ = ingress.release(lease);
            return Err(SettledCommitError::not_exposed(UStatusCode::OUT_OF_RANGE));
        }
    };
    if let Err(err) = egress.commit(reservation, Some(written)) {
        let _ = ingress.release(lease);
        return Err(err.into_settled());
    }
    let outcome = ingress
        .release(lease)
        .map_err(|e| SettledCommitError::uncertain(e.status()))?;
    assert_eq!(outcome, expect.release);
    Ok(())
}

#[test]
fn one_slot_pool_tx_abort_wipes_live_shm_and_preserves_sent_sample() -> Result<(), String> {
    let tmp = TempShmRoot::new("public-api");
    let topic = diag_topic()?;
    let spec = RouteSpec::new(&topic, None, DiagAttrsCodec::FORMAT);
    let cfg = ShmServiceConfig::new("uprotocol/v0/shm/unsent_scrub_1slot", 64, 96)
        .with_root_path(&tmp.root)
        .with_max_publishers(1)
        .with_max_subscribers(1)
        .with_max_loaned_samples(1)
        .with_subscriber_max_buffer_size(1)
        .with_subscriber_max_borrowed_samples(1);

    let mut sub = Iceoryx2ShmSubscriber::<1, 64, 64, 128, DiagAttrsCodec>::open_or_create(
        &cfg,
        DiagAttrsCodec::default(),
        TransportOrigin(11),
    )
    .map_err(|e| format!("sub open: {e}"))?;
    let mut pub_port = Iceoryx2ShmPublisher::<1, 64, 64, 128, DiagAttrsCodec>::open_or_create(
        &cfg,
        DiagAttrsCodec::default(),
        TransportOrigin(12),
    )
    .map_err(|e| format!("pub open: {e}"))?;
    pub_port
        .update_connections()
        .map_err(|e| format!("pub update_connections: {e}"))?;
    sub.update_connections()
        .map_err(|e| format!("sub update_connections: {e}"))?;

    let tx_route = pub_port
        .prepare_tx(
            spec,
            RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                96,
            )
            .map_err(|e| format!("tx setup: {e}"))?,
        )
        .map_err(|e| format!("prepare_tx: {e}"))?;
    let rx_route = sub
        .prepare_rx(
            spec,
            RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                96,
            )
            .map_err(|e| format!("rx setup: {e}"))?,
        )
        .map_err(|e| format!("prepare_rx: {e}"))?;

    let pid_seed = u8::try_from(std::process::id() & 0x7F).unwrap_or(1) | 0x01;
    let (canary_attrs, canary_meta) = build_diag_frame_meta(&topic, 32, pid_seed, 1)?;
    let canary_payload = make_nonzero_payload_canary(pid_seed);
    let mut full_canary = Vec::with_capacity(canary_meta.len() + canary_payload.len());
    full_canary.extend_from_slice(&canary_meta);
    full_canary.extend_from_slice(&canary_payload);

    let canary_ref = canary_attrs.as_attributes_ref();
    let canary_frame_meta = FrameMetaRef::for_len(
        &canary_ref,
        Some(canary_payload.len()),
        DiagAttrsCodec::FORMAT,
    )
    .map_err(|e| format!("canary FrameMetaRef: {e}"))?;

    // Reserve, populate, verify canary is live in `/dev/shm/*.data`, then call `Tx::abort`.
    let unsent = pub_port
        .reserve(tx_route, &canary_frame_meta, Some(&canary_meta))
        .map_err(|e| format!("reserve unsent: {e}"))?;
    pub_port
        .slot_mut(&unsent)
        .map_err(|e| format!("slot_mut unsent: {e}"))?
        .copy_from_slice(&canary_payload);

    let (shm_path, canary_offset) = find_shm_file_containing(&full_canary)?;

    pub_port
        .abort(unsent)
        .map_err(|e| format!("Tx::abort failed: {e}"))?;
    assert_eq!(
        sub.poll(rx_route, sub.drain_mark()),
        Ok(None),
        "aborted reservation must never be delivered"
    );

    // Immediately after `Tx::abort` (before any subsequent loan), the exact 128-byte region
    // in `/dev/shm` MUST be zeroed and canary-free.
    let shm_after = fs::read(&shm_path).map_err(|e| format!("read shm after abort: {e}"))?;
    let wiped = shm_after
        .get(canary_offset..canary_offset.saturating_add(full_canary.len()))
        .ok_or_else(|| "canary_offset out of range after abort".to_string())?;
    assert_eq!(
        wiped,
        vec![0u8; full_canary.len()].as_slice(),
        "Tx::abort did not wipe all 128 loaned bytes in live SHM"
    );
    assert!(find_subslice(&shm_after, &full_canary).is_none());

    // Immediately commit a real frame on the recycled 1-slot pool and verify it remains intact
    // in live SHM while borrowed, even when another unsent reservation is aborted.
    let (sent_attrs, sent_meta) = build_diag_frame_meta(&topic, 32, pid_seed ^ 0x3C, 2)?;
    let sent_payload = make_nonzero_payload_canary(pid_seed ^ 0x3C);
    let mut sent_full = Vec::with_capacity(sent_meta.len() + sent_payload.len());
    sent_full.extend_from_slice(&sent_meta);
    sent_full.extend_from_slice(&sent_payload);

    let sent_ref = sent_attrs.as_attributes_ref();
    let sent_frame_meta =
        FrameMetaRef::for_len(&sent_ref, Some(sent_payload.len()), DiagAttrsCodec::FORMAT)
            .map_err(|e| format!("sent FrameMetaRef: {e}"))?;

    let recycled = pub_port
        .reserve(tx_route, &sent_frame_meta, Some(&sent_meta))
        .map_err(|e| format!("reserve recycled: {e}"))?;
    let slot = pub_port
        .slot_mut(&recycled)
        .map_err(|e| format!("slot_mut recycled: {e}"))?;
    assert_eq!(slot, &[0u8; 96]);
    slot.copy_from_slice(&sent_payload);
    pub_port
        .commit(recycled, Some(96))
        .map_err(|e| format!("commit recycled: {e}"))?;

    let lease = sub
        .poll(rx_route, sub.drain_mark())
        .map_err(|e| format!("poll sent: {e}"))?
        .ok_or_else(|| "missing committed sample".to_string())?;
    assert_eq!(sub.metadata_bytes(&lease), Ok(Some(sent_meta.as_slice())));
    assert_eq!(sub.payload(&lease), Ok(Some(sent_payload.as_slice())));

    let sent_hdr_bytes = UProtocolShmHeader::new(32, 32, 96, 1).to_native_bytes();
    let shm_sent = fs::read(&shm_path).map_err(|e| format!("read shm while borrowed: {e}"))?;
    assert!(find_subslice(&shm_sent, &sent_hdr_bytes).is_some());
    assert!(find_subslice(&shm_sent, &sent_full).is_some());

    let unsent_while_borrowed = pub_port
        .reserve(tx_route, &canary_frame_meta, Some(&canary_meta))
        .map_err(|e| format!("reserve while borrowed: {e}"))?;
    pub_port
        .slot_mut(&unsent_while_borrowed)
        .map_err(|e| format!("slot_mut while borrowed: {e}"))?
        .fill(0xED);
    pub_port
        .abort(unsent_while_borrowed)
        .map_err(|e| format!("abort while borrowed: {e}"))?;

    assert_eq!(sub.metadata_bytes(&lease), Ok(Some(sent_meta.as_slice())));
    assert_eq!(sub.payload(&lease), Ok(Some(sent_payload.as_slice())));
    assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));

    Ok(())
}

#[test]
fn public_api_generic_roundtrip_held_source_access_and_drain_aba() -> Result<(), String> {
    let tmp = TempShmRoot::new("public-generic");
    let topic = diag_topic()?;
    let spec = RouteSpec::new(&topic, None, DiagAttrsCodec::FORMAT);

    let cfg_in = ShmServiceConfig::new("uprotocol/v0/shm/pub_generic_in", 64, 128)
        .with_root_path(&tmp.root)
        .with_payload_alignment(16)
        .with_subscriber_max_buffer_size(1)
        .with_subscriber_max_borrowed_samples(2)
        .with_max_loaned_samples(2);
    let cfg_out = ShmServiceConfig::new("uprotocol/v0/shm/pub_generic_out", 64, 128)
        .with_root_path(&tmp.root)
        .with_payload_alignment(16)
        .with_subscriber_max_buffer_size(4)
        .with_subscriber_max_borrowed_samples(2)
        .with_max_loaned_samples(2);

    let mut rx_in = Iceoryx2ShmSubscriber::<2, 64, 64, 128, DiagAttrsCodec>::open_or_create(
        &cfg_in,
        DiagAttrsCodec::default(),
        TransportOrigin(21),
    )
    .map_err(|e| format!("rx_in: {e}"))?;
    let mut tx_in = Iceoryx2ShmPublisher::<2, 64, 64, 128, DiagAttrsCodec>::open_or_create(
        &cfg_in,
        DiagAttrsCodec::default(),
        TransportOrigin(22),
    )
    .map_err(|e| format!("tx_in: {e}"))?;
    let mut rx_out = Iceoryx2ShmSubscriber::<2, 64, 64, 128, DiagAttrsCodec>::open_or_create(
        &cfg_out,
        DiagAttrsCodec::default(),
        TransportOrigin(23),
    )
    .map_err(|e| format!("rx_out: {e}"))?;
    let mut tx_out = Iceoryx2ShmPublisher::<2, 64, 64, 128, DiagAttrsCodec>::open_or_create(
        &cfg_out,
        DiagAttrsCodec::default(),
        TransportOrigin(24),
    )
    .map_err(|e| format!("tx_out: {e}"))?;

    tx_in
        .update_connections()
        .map_err(|e| format!("conn: {e}"))?;
    rx_in
        .update_connections()
        .map_err(|e| format!("conn: {e}"))?;
    tx_out
        .update_connections()
        .map_err(|e| format!("conn: {e}"))?;
    rx_out
        .update_connections()
        .map_err(|e| format!("conn: {e}"))?;

    let tx_in_route = tx_in
        .prepare_tx(
            spec,
            RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                16,
                128,
            )
            .map_err(|e| format!("setup: {e}"))?,
        )
        .map_err(|e| format!("prepare_tx: {e}"))?;
    let tx_out_route = tx_out
        .prepare_tx(
            spec,
            RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                16,
                128,
            )
            .map_err(|e| format!("setup: {e}"))?,
        )
        .map_err(|e| format!("prepare_tx: {e}"))?;
    let rx_out_route = rx_out
        .prepare_rx(
            spec,
            RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                16,
                128,
            )
            .map_err(|e| format!("setup: {e}"))?,
        )
        .map_err(|e| format!("prepare_rx: {e}"))?;

    let (attrs, meta_bytes) = build_diag_frame_meta(&topic, 32, 0x19, 1)?;
    let attrs_ref = attrs.as_attributes_ref();
    let payload = b"public-api-generic-payload";
    let frame_meta = FrameMetaRef::for_len(&attrs_ref, Some(payload.len()), DiagAttrsCodec::FORMAT)
        .map_err(|e| format!("FrameMetaRef: {e}"))?;
    let payload_u32 = u32::try_from(payload.len()).map_err(|_| "len overflow")?;

    for (path, access) in [
        (AdmissionPath::DirectTrustedSealed, LoanAccessClass::Held),
        (
            AdmissionPath::SnapshotUntrustedWriter,
            LoanAccessClass::SourceAccess,
        ),
    ] {
        let rx_in_route = rx_in
            .prepare_rx(
                spec,
                RouteSetup::new(path, RouteDirection::ReceiveOnly, 16, 128)
                    .map_err(|e| format!("setup: {e}"))?,
            )
            .map_err(|e| format!("prepare_rx: {e}"))?;

        let r = tx_in
            .reserve(tx_in_route, &frame_meta, Some(&meta_bytes))
            .map_err(|e| format!("reserve: {e}"))?;
        tx_in
            .slot_mut(&r)
            .map_err(|e| format!("slot_mut: {e}"))?
            .copy_from_slice(payload);
        tx_in
            .commit(r, Some(payload_u32))
            .map_err(|e| format!("commit: {e}"))?;

        let expect = RoundtripExpect {
            encoded_meta: &meta_bytes,
            payload,
            access,
            drain_profile: DrainProfile::BoundedCount { max_frames: 1 },
            release: ReleaseOutcome::SharedRelinquished,
        };
        generic_roundtrip(&mut tx_out, &mut rx_in, tx_out_route, rx_in_route, &expect)
            .map_err(|e| format!("generic_roundtrip ({access:?}): {e}"))?;

        let out_lease = rx_out
            .poll(rx_out_route, rx_out.drain_mark())
            .map_err(|e| format!("poll out: {e}"))?
            .ok_or_else(|| "missing forwarded frame".to_string())?;
        assert_eq!(rx_out.payload(&out_lease), Ok(Some(&payload[..])));
        assert_eq!(
            rx_out.release(out_lease),
            Ok(ReleaseOutcome::SharedRelinquished)
        );
        rx_in
            .retire_rx(rx_in_route)
            .map_err(|e| format!("retire_rx: {e}"))?;
    }

    // Verify DrainMark `A -> B -> A` non-reset over public API.
    let rx_in_route = rx_in
        .prepare_rx(
            spec,
            RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                16,
                128,
            )
            .map_err(|e| format!("setup: {e}"))?,
        )
        .map_err(|e| format!("prepare_rx: {e}"))?;
    let mark_a = rx_in.drain_mark();
    let mark_b = rx_in.drain_mark();

    for step in 0u8..3 {
        let r = tx_in
            .reserve(tx_in_route, &frame_meta, Some(&meta_bytes))
            .map_err(|e| format!("reserve step {step}: {e}"))?;
        tx_in
            .slot_mut(&r)
            .map_err(|e| format!("slot_mut step {step}: {e}"))?
            .copy_from_slice(payload);
        tx_in
            .commit(r, Some(payload_u32))
            .map_err(|e| format!("commit step {step}: {e}"))?;

        if step == 0 {
            let l = rx_in
                .poll(rx_in_route, mark_a)
                .map_err(|e| format!("poll A: {e}"))?
                .ok_or_else(|| "expected frame under A".to_string())?;
            assert_eq!(rx_in.release(l), Ok(ReleaseOutcome::SharedRelinquished));
        } else if step == 1 {
            let l = rx_in
                .poll(rx_in_route, mark_b)
                .map_err(|e| format!("poll B: {e}"))?
                .ok_or_else(|| "expected frame under B".to_string())?;
            assert_eq!(rx_in.release(l), Ok(ReleaseOutcome::SharedRelinquished));
        } else {
            assert_eq!(rx_in.poll(rx_in_route, mark_a), Ok(None));
            let fresh = rx_in.drain_mark();
            let l = rx_in
                .poll(rx_in_route, fresh)
                .map_err(|e| format!("poll fresh: {e}"))?
                .ok_or_else(|| "expected frame under fresh mark".to_string())?;
            assert_eq!(rx_in.release(l), Ok(ReleaseOutcome::SharedRelinquished));
        }
    }

    Ok(())
}

#[test]
fn raw_iceoryx2_without_scrub_retains_canary_and_recycles_same_slot() -> Result<(), String> {
    /// Test-local wire mirror matching `UProtocolShmHeader`'s exact 40-byte, 8-aligned `v0`
    /// layout and `iceoryx2` type name without requiring public `ZeroCopySend` on
    /// `UProtocolShmHeader`.
    // SAFETY: `#[derive(ZeroCopySend)]` emits `unsafe impl ZeroCopySend` for this `#[repr(C)]`
    // POD struct matching `UProtocolShmHeader`'s exact size, alignment, field offsets, and
    // `type_name`.
    #[allow(unsafe_code)]
    #[repr(C)]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
    #[type_name("uprotocol.shm.UProtocolShmHeader.v0")]
    struct RawControlShmHeader {
        version: u8,
        reserved: [u8; 7],
        metadata_len: u64,
        payload_offset: u64,
        payload_len: u64,
        alignment: u64,
    }

    const _: () = assert!(
        core::mem::size_of::<RawControlShmHeader>() == core::mem::size_of::<UProtocolShmHeader>()
            && core::mem::align_of::<RawControlShmHeader>()
                == core::mem::align_of::<UProtocolShmHeader>()
            && core::mem::offset_of!(RawControlShmHeader, version)
                == core::mem::offset_of!(UProtocolShmHeader, version)
            && core::mem::offset_of!(RawControlShmHeader, reserved)
                == core::mem::offset_of!(UProtocolShmHeader, reserved)
            && core::mem::offset_of!(RawControlShmHeader, metadata_len)
                == core::mem::offset_of!(UProtocolShmHeader, metadata_len)
            && core::mem::offset_of!(RawControlShmHeader, payload_offset)
                == core::mem::offset_of!(UProtocolShmHeader, payload_offset)
            && core::mem::offset_of!(RawControlShmHeader, payload_len)
                == core::mem::offset_of!(UProtocolShmHeader, payload_len)
            && core::mem::offset_of!(RawControlShmHeader, alignment)
                == core::mem::offset_of!(UProtocolShmHeader, alignment)
    );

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
        .user_header::<RawControlShmHeader>()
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
    let payload_canary = make_nonzero_payload_canary(pid_seed ^ 0x55);
    let mut canary = [0u8; 128];
    if let Some((head, tail)) = canary.split_at_mut_checked(32) {
        head.fill(0x3D);
        tail.copy_from_slice(&payload_canary);
    }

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

    let shm_after_drop = fs::read(&shm_path).map_err(|e| format!("read raw shm after: {e}"))?;
    let retained = shm_after_drop
        .get(canary_offset..canary_offset.saturating_add(128))
        .ok_or_else(|| "canary_offset out of range".to_string())?;
    assert_eq!(
        retained, &canary,
        "control check: stock iceoryx2 SampleMut::drop leaves unsent canary bytes in SHM"
    );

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

    {
        let reloan_init = publisher
            .loan_slice(128)
            .map_err(|e| format!("raw second loan_slice: {e:?}"))?;
        assert_eq!(reloan_init.payload().as_ptr().addr(), orig_addr);
        assert_eq!(reloan_init.payload(), &[0u8; 128]);
    }

    Ok(())
}
