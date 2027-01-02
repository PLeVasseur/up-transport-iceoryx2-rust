// SPDX-License-Identifier: Apache-2.0
//! Single-worker `Iceoryx2ShmPublisher` (`up_core::Tx`) and `Iceoryx2ShmSubscriber`
//! (`up_core::Rx`) over `iceoryx2::service::ipc::Service`: publishers loan `[u8]` with
//! crate-private `WireShmHeader` (transparent over [`UProtocolShmHeader`]), and subscribers open
//! wire-compatible `[AtomicByte]` with `AtomicShmHeader` so `SourceAccess` routes never form
//! `&[u8]` or `&UProtocolShmHeader` over writer-writable shared memory while `Held` routes remain
//! zero-copy.

use core::alloc::Layout;
use core::cell::Cell;
use core::fmt;
use core::sync::atomic::{compiler_fence, fence, Ordering};

use iceoryx2::config::Config;
use iceoryx2::node::{Node, NodeBuilder};
use iceoryx2::port::backpressure_strategy::BackpressureStrategy;
use iceoryx2::port::publisher::Publisher;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::port::update_connections::UpdateConnections;
use iceoryx2::port::{DegradationAction, LoanError, ReceiveError, SendError};
use iceoryx2::prelude::{
    ipc, Alignment, AllocationStrategy, Path, SemanticString, ServiceName, SignalHandlingMode,
    ZeroCopySend,
};
use iceoryx2::sample::Sample;
use iceoryx2::sample_mut::SampleMut;
use iceoryx2::service::header::payload_header::PayloadHeader;
use iceoryx2::service::header::publish_subscribe::Header as PublishSubscribeHeader;
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;
use iceoryx2::service::port_factory::PortFactory as _;
use iceoryx2::service::static_config::message_type_details::MessageTypeDetails;
use iceoryx2::service::static_config::publish_subscribe::StaticConfig as PublishSubscribeStaticConfig;

use up_core::frame::{
    DrainMark, DrainProfile, FrameMeta, FrameMetaRef, LeaseEvidence, LoanAccessClass,
    PayloadSizing, RouteHandle, RouteSetup, RouteSpec, TransportOrigin, WireFormatId,
};
use up_core::lease::{LeaseError, ReleaseOutcome, RxLease, TxReservation};
use up_core::{Rx, Tx, UAttributes, UStatusCode, UUri, WireCodec};

use crate::error::TransportError;
use crate::header::{AtomicByte, AtomicShmHeader, UProtocolShmHeader, WireShmHeader};

/// Maximum valid Rust `Layout` byte size (`isize::MAX` as `usize` without signed casts).
const MAX_LAYOUT_SIZE: usize = isize::MAX.unsigned_abs();

/// Maximum representable power-of-two alignment (`2^(W - 1)`).
const ALIGNMENT_MAX: usize = 1usize << (usize::BITS - 1);

/// Upper bound on static pool buckets matching `iceoryx2_bb_lock_free::mpmc::unique_index_set`'s
/// `capacity < 2^24 - 1` invariant.
const MAX_POOL_BUCKETS: usize = (1usize << 24) - 2;

/// Conservative byte headroom for `iceoryx2_cal::dynamic_storage`'s wrapper header alongside the
/// pool payload and allocator management buffers.
const STORAGE_HEADER_HEADROOM: usize = 4096;

/// Fixed-capacity table of simultaneously tracked `DrainMark` budgets per subscriber.
///
/// Older marks evicted beyond this window advance `retired_through` monotonically (inclusively)
/// so no evicted or previously exhausted mark can ever reset its finite drain budget.
const DRAIN_TRACK_CAP: usize = 8;

const WORD_BYTES: usize = core::mem::size_of::<usize>();
const WORD_ALIGN: usize = core::mem::align_of::<usize>();
const WORD_SHIFT: u32 = WORD_BYTES.trailing_zeros();

const _: () = {
    assert!(WORD_BYTES.is_power_of_two());
    assert!(WORD_BYTES == WORD_ALIGN);
    assert!((1usize << WORD_SHIFT) == WORD_BYTES);
    assert!(crate::header::HEADER_SIZE <= MAX_LAYOUT_SIZE);
};

/// Normalize a raw `OK` refusal fail-closed to `INTERNAL`.
const fn fail_closed_status(code: UStatusCode) -> UStatusCode {
    if code.is_ok() {
        UStatusCode::INTERNAL
    } else {
        code
    }
}

/// Validate `RouteSpec` endpoints identically to `up_core::loopback`: concrete valid `source`
/// and optional valid `sink`.
fn valid_endpoints(source: &UUri, sink: Option<&UUri>) -> bool {
    if !source.is_valid() || !source.is_concrete() {
        return false;
    }
    match sink {
        Some(target) => target.is_valid(),
        None => true,
    }
}

/// Map an upstream `iceoryx2::port::LoanError` to a non-success [`UStatusCode`].
const fn map_loan_error(err: LoanError) -> UStatusCode {
    match err {
        LoanError::OutOfMemory | LoanError::ExceedsMaxLoans => UStatusCode::RESOURCE_EXHAUSTED,
        LoanError::ExceedsMaxLoanSize => UStatusCode::OUT_OF_RANGE,
        LoanError::InternalFailure => UStatusCode::INTERNAL,
    }
}

/// Map an upstream `iceoryx2::port::SendError` to a non-success [`UStatusCode`].
///
/// Callers MUST pair this with [`LeaseError::uncertain`] because `iceoryx2 0.11.0`'s
/// `Sender::deliver_offset` (`port/details/sender.rs:411-445`) can fail after delivering the
/// sample to an earlier subset of subscribers.
const fn map_send_error(err: SendError) -> UStatusCode {
    match err {
        SendError::ConnectionCorrupted => UStatusCode::DATA_LOSS,
        SendError::UnableToDeliver
        | SendError::ConnectionBrokenSinceSenderNoLongerExists
        | SendError::ConnectionError(_) => UStatusCode::UNAVAILABLE,
        SendError::LoanError(_) => UStatusCode::RESOURCE_EXHAUSTED,
        SendError::InternalError => UStatusCode::INTERNAL,
    }
}

/// Map an upstream `iceoryx2::port::ReceiveError` to a non-success [`UStatusCode`].
const fn map_receive_error(err: ReceiveError) -> UStatusCode {
    match err {
        ReceiveError::ExceedsMaxBorrows => UStatusCode::RESOURCE_EXHAUSTED,
        ReceiveError::ConnectionFailure(_) => UStatusCode::UNAVAILABLE,
    }
}

/// Overwrites `len` contiguous bytes starting at `ptr` with `0u8` using aligned `usize`-wide
/// volatile stores (with byte-wise volatile stores for unaligned head/tail edges), followed by
/// `compiler_fence(Ordering::SeqCst)` so LLVM cannot dead-store-eliminate unsent-slot erasure.
///
/// # Safety
/// `ptr` must be valid for writes of `len` contiguous bytes within one live allocated object and
/// uniquely accessible for the duration of this call.
#[inline(never)]
#[allow(unsafe_code)]
#[deny(unsafe_op_in_unsafe_fn)]
unsafe fn volatile_zero_raw(ptr: *mut u8, len: usize) {
    if len == 0 {
        compiler_fence(Ordering::SeqCst);
        return;
    }

    let prefix = ptr.align_offset(WORD_ALIGN).min(len);

    let mut i = 0usize;
    while i < prefix {
        // SAFETY: `i < prefix <= len`, so `ptr.add(i)` stays within the caller-valid range with
        // original pointer provenance intact.
        let byte_ptr = unsafe { ptr.add(i) };
        // SAFETY: `byte_ptr` is uniquely valid for a 1-byte volatile store.
        unsafe { core::ptr::write_volatile(byte_ptr, 0u8) };
        i = i.wrapping_add(1);
    }

    let remaining = len.wrapping_sub(prefix);
    let word_count = remaining.wrapping_shr(WORD_SHIFT);
    if word_count > 0 {
        // SAFETY: `word_count > 0` implies `prefix < len <= isize::MAX < usize::MAX`, so
        // `align_offset` succeeded and `ptr.add(prefix)` is within the caller-valid range,
        // aligned to `WORD_ALIGN`, with original pointer provenance intact.
        let word_base = unsafe { ptr.add(prefix) }.cast::<usize>();
        let mut w = 0usize;
        while w < word_count {
            // SAFETY: `prefix + (w + 1) * WORD_BYTES <= len`, so `word_base.add(w)` is in bounds.
            let word_ptr = unsafe { word_base.add(w) };
            // SAFETY: `word_ptr` is `WORD_ALIGN`-aligned and uniquely valid for a `usize` store.
            unsafe { core::ptr::write_volatile(word_ptr, 0usize) };
            w = w.wrapping_add(1);
        }
    }

    let tail_start = prefix.wrapping_add(word_count.wrapping_shl(WORD_SHIFT));
    let mut t = tail_start;
    while t < len {
        // SAFETY: `t < len`, so `ptr.add(t)` stays within the caller-valid range with original
        // pointer provenance intact.
        let byte_ptr = unsafe { ptr.add(t) };
        // SAFETY: `byte_ptr` is uniquely valid for a 1-byte volatile store.
        unsafe { core::ptr::write_volatile(byte_ptr, 0u8) };
        t = t.wrapping_add(1);
    }

    compiler_fence(Ordering::SeqCst);
}

/// Volatile-zeroes every byte of `bytes` (`0..bytes.len()`) followed by
/// `compiler_fence(Ordering::SeqCst)`.
#[allow(unsafe_code)]
fn volatile_zero_bytes(bytes: &mut [u8]) {
    // SAFETY: `bytes` is uniquely borrowed and valid for `bytes.len()` contiguous byte writes
    // within a single live allocation.
    unsafe { volatile_zero_raw(bytes.as_mut_ptr(), bytes.len()) };
}

/// Volatile-zeroes every byte of `header` (`0..size_of::<UProtocolShmHeader>()`) using byte-wise
/// `core::ptr::write_volatile` stores followed by `compiler_fence(Ordering::SeqCst)`.
#[inline(never)]
#[allow(unsafe_code)]
fn volatile_zero_header(header: &mut UProtocolShmHeader) {
    const _: () = {
        assert!(!core::mem::needs_drop::<UProtocolShmHeader>());
        assert!(core::mem::size_of::<UProtocolShmHeader>() == crate::header::HEADER_SIZE);
    };

    let len = core::mem::size_of::<UProtocolShmHeader>();
    let ptr = core::ptr::from_mut(header).cast::<u8>();
    let mut i = 0usize;
    while i < len {
        // SAFETY: `header` is uniquely borrowed for `size_of::<UProtocolShmHeader>()` contiguous
        // bytes within one live allocation and `i < len`, so `ptr.add(i)` stays in bounds with
        // original pointer provenance intact.
        let byte_ptr = unsafe { ptr.add(i) };
        // SAFETY: `byte_ptr` is uniquely valid for a 1-byte volatile store, and
        // `UProtocolShmHeader` is a padding-free `#[repr(C)]` POD struct whose all-zero bit
        // pattern is valid (`UProtocolShmHeader::default()`).
        unsafe { core::ptr::write_volatile(byte_ptr, 0u8) };
        i = i.wrapping_add(1);
    }

    compiler_fence(Ordering::SeqCst);
}

/// Copies `dst.len()` contiguous bytes starting at `src` into `dst` using byte-wise
/// `AtomicU8::load(Ordering::Relaxed)` loads followed by `core::sync::atomic::fence(Ordering::Acquire)`.
///
/// Never constructs `&[u8]` over shared memory.
///
/// # Safety
/// `src` must be valid for atomic reads of `dst.len()` contiguous [`AtomicByte`] cells within
/// one live allocation for the duration of this call.
#[inline(never)]
#[allow(unsafe_code)]
#[deny(unsafe_op_in_unsafe_fn)]
unsafe fn atomic_copy_out(src: *const AtomicByte, dst: &mut [u8]) {
    let mut i = 0usize;
    while i < dst.len() {
        // SAFETY: `i < dst.len()`, so `src.add(i)` stays within the caller-valid range with
        // original pointer provenance intact.
        let cell_ptr = unsafe { src.add(i) };
        // SAFETY: `cell_ptr` points to a live `AtomicByte` (`#[repr(transparent)]` over
        // `AtomicU8`, alignment 1) valid for a relaxed atomic load.
        let byte = unsafe { core::ptr::read(cell_ptr.cast::<u8>()) };
        if let Some(slot) = dst.get_mut(i) {
            *slot = byte;
        }
        i = i.wrapping_add(1);
    }
    fence(Ordering::Acquire);
}

/// Checked power-of-two upward alignment mirroring `iceoryx2_bb_elementary::math::align`.
///
/// Returns `None` if `alignment` is zero, not a power of two, or `value + (alignment - 1)`
/// would overflow `usize`.
const fn checked_align_up(value: usize, alignment: usize) -> Option<usize> {
    if !alignment.is_power_of_two() {
        return None;
    }
    let mask = alignment - 1;
    match value.checked_add(mask) {
        Some(sum) => Some(sum & !mask),
        None => None,
    }
}

/// Extracted `iceoryx2` message type sizes and alignments used for checked chunk layout validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChunkLayoutSpec {
    header_size: usize,
    header_align: usize,
    user_header_size: usize,
    user_header_align: usize,
    payload_elem_size: usize,
    payload_align: usize,
}

impl ChunkLayoutSpec {
    const fn for_requested(payload_align: usize) -> Self {
        Self {
            header_size: core::mem::size_of::<PublishSubscribeHeader>(),
            header_align: core::mem::align_of::<PublishSubscribeHeader>(),
            user_header_size: core::mem::size_of::<WireShmHeader>(),
            user_header_align: core::mem::align_of::<WireShmHeader>(),
            payload_elem_size: core::mem::size_of::<u8>(),
            payload_align,
        }
    }

    fn from_message_type_details(details: &MessageTypeDetails) -> Self {
        Self {
            header_size: details.header.size(),
            header_align: details.header.alignment(),
            user_header_size: details.user_header.size(),
            user_header_align: details.user_header.alignment(),
            payload_elem_size: details.payload.size(),
            payload_align: details.payload.alignment(),
        }
    }
}

/// Validates `iceoryx2 0.11.0`'s `MessageTypeDetails::chunk_layout(number_of_elements)` formula
/// using checked arithmetic and `core::alloc::Layout::from_size_align` before any upstream
/// `Layout::from_size_align_unchecked` call can execute.
fn validate_chunk_layout(
    spec: &ChunkLayoutSpec,
    number_of_elements: usize,
) -> Result<Layout, TransportError> {
    if !spec.header_align.is_power_of_two()
        || !spec.user_header_align.is_power_of_two()
        || !spec.payload_align.is_power_of_two()
    {
        return Err(TransportError::InvalidConfig(
            "chunk layout alignments must be non-zero powers of two",
        ));
    }

    // Mirrors `MessageTypeDetails::all_headers_len`:
    //   align(align(header.size, user_header.alignment) + user_header.size, payload.alignment)
    let header_aligned = checked_align_up(spec.header_size, spec.user_header_align).ok_or(
        TransportError::InvalidConfig("chunk header alignment calculation overflows usize"),
    )?;
    let headers_unaligned =
        header_aligned
            .checked_add(spec.user_header_size)
            .ok_or(TransportError::InvalidConfig(
                "chunk header size calculation overflows usize",
            ))?;
    let all_headers_len = checked_align_up(headers_unaligned, spec.payload_align).ok_or(
        TransportError::InvalidConfig("chunk combined headers alignment overflows usize"),
    )?;

    // Mirrors `MessageTypeDetails::chunk_layout`:
    //   align(all_headers_len + align(payload.size, payload.alignment) * number_of_elements, max_alignment)
    let aligned_payload_elem = checked_align_up(spec.payload_elem_size, spec.payload_align).ok_or(
        TransportError::InvalidConfig("chunk payload element alignment overflows usize"),
    )?;
    let payload_bytes = aligned_payload_elem.checked_mul(number_of_elements).ok_or(
        TransportError::InvalidConfig("chunk payload byte size overflows usize"),
    )?;
    let unaligned_chunk_size =
        all_headers_len
            .checked_add(payload_bytes)
            .ok_or(TransportError::InvalidConfig(
                "chunk total byte size overflows usize",
            ))?;

    let max_alignment = spec
        .header_align
        .max(spec.user_header_align)
        .max(spec.payload_align);
    let total_chunk_size = checked_align_up(unaligned_chunk_size, max_alignment).ok_or(
        TransportError::InvalidConfig("chunk final alignment rounding overflows usize"),
    )?;

    if total_chunk_size == 0
        || total_chunk_size > MAX_LAYOUT_SIZE
        || max_alignment > MAX_LAYOUT_SIZE
    {
        return Err(TransportError::InvalidConfig(
            "chunk layout exceeds maximum valid Rust Layout bounds",
        ));
    }

    Layout::from_size_align(total_chunk_size, max_alignment).map_err(|_| {
        TransportError::InvalidConfig("chunk layout violates core::alloc::Layout invariants")
    })
}

/// Validates `iceoryx2 0.11.0`'s static data segment sizing and `Layout::from_size_align_unchecked`
/// preconditions in `DataSegment::create_static_segment` and `SharedMemory::create`.
fn validate_static_segment_layout(
    chunk_layout: Layout,
    max_subscribers: usize,
    subscriber_max_buffer_size: usize,
    subscriber_max_borrowed_samples: usize,
    history_size: usize,
    max_loaned_samples: usize,
) -> Result<usize, TransportError> {
    // Mirrors `StaticConfig::required_amount_of_samples_per_data_segment`.
    let per_subscriber = subscriber_max_buffer_size
        .checked_add(subscriber_max_borrowed_samples)
        .ok_or(TransportError::InvalidConfig(
            "static data segment sample count overflows usize",
        ))?;
    let subscriber_samples =
        max_subscribers
            .checked_mul(per_subscriber)
            .ok_or(TransportError::InvalidConfig(
                "static data segment sample count overflows usize",
            ))?;
    let number_of_samples = subscriber_samples
        .checked_add(history_size)
        .and_then(|n| n.checked_add(max_loaned_samples))
        .ok_or(TransportError::InvalidConfig(
            "static data segment sample count overflows usize",
        ))?;

    if number_of_samples == 0 || number_of_samples > MAX_POOL_BUCKETS {
        return Err(TransportError::InvalidConfig(
            "static data segment sample count exceeds iceoryx2 pool allocator capacity",
        ));
    }

    // Mirrors `DataSegment::create_static_segment`:
    //   size = chunk_layout.size() * number_of_chunks + chunk_layout.align() - 1
    let chunks_bytes =
        chunk_layout
            .size()
            .checked_mul(number_of_samples)
            .ok_or(TransportError::InvalidConfig(
                "static data segment size overflows usize",
            ))?;
    let align_slack = chunk_layout.align().saturating_sub(1);
    let segment_payload_size =
        chunks_bytes
            .checked_add(align_slack)
            .ok_or(TransportError::InvalidConfig(
                "static data segment size overflows usize",
            ))?;

    // Mirrors `iceoryx2_cal::shared_memory::common::Builder::initialize`:
    //   Layout::from_size_align_unchecked(self.size, 1)
    if segment_payload_size == 0
        || segment_payload_size > MAX_LAYOUT_SIZE
        || Layout::from_size_align(segment_payload_size, 1).is_err()
    {
        return Err(TransportError::InvalidConfig(
            "static data segment size exceeds maximum valid Rust Layout bounds",
        ));
    }

    // Mirrors `PoolAllocator::management_size` and `PosixSharedMemory::create_impl`.
    let buckets = segment_payload_size / chunk_layout.size();
    if buckets > MAX_POOL_BUCKETS {
        return Err(TransportError::InvalidConfig(
            "static data segment bucket count exceeds iceoryx2 pool allocator capacity",
        ));
    }
    let index_set_bytes = buckets
        .checked_add(1)
        .and_then(|n| n.checked_mul(core::mem::size_of::<u32>()))
        .and_then(|n| n.checked_add(core::mem::align_of::<u32>().saturating_sub(1)))
        .ok_or(TransportError::InvalidConfig(
            "static data segment management size overflows usize",
        ))?;
    let refcount_bytes = buckets
        .checked_mul(core::mem::size_of::<u64>())
        .and_then(|n| n.checked_add(core::mem::align_of::<u64>().saturating_sub(1)))
        .ok_or(TransportError::InvalidConfig(
            "static data segment management size overflows usize",
        ))?;
    let total_shm_bytes = segment_payload_size
        .checked_add(index_set_bytes)
        .and_then(|n| n.checked_add(refcount_bytes))
        .and_then(|n| n.checked_add(STORAGE_HEADER_HEADROOM))
        .ok_or(TransportError::InvalidConfig(
            "static data segment total size overflows usize",
        ))?;

    if total_shm_bytes > MAX_LAYOUT_SIZE || Layout::from_size_align(total_shm_bytes, 1).is_err() {
        return Err(TransportError::InvalidConfig(
            "static data segment total size exceeds maximum valid Rust Layout bounds",
        ));
    }

    Ok(segment_payload_size)
}

/// Validates the effective static configuration returned by an opened/created iceoryx2 service
/// prior to publisher creation (an existing service may enforce a larger alignment or deeper
/// buffers than the caller requested).
fn validate_effective_publisher_layout(
    static_config: &PublishSubscribeStaticConfig,
    max_frame_bytes: usize,
    max_loaned_samples: usize,
) -> Result<Layout, TransportError> {
    let effective_spec =
        ChunkLayoutSpec::from_message_type_details(static_config.message_type_details());
    let chunk_layout = validate_chunk_layout(&effective_spec, max_frame_bytes)?;
    let _ = validate_static_segment_layout(
        chunk_layout,
        static_config.max_subscribers(),
        static_config.subscriber_max_buffer_size(),
        static_config.subscriber_max_borrowed_samples(),
        static_config.history_size(),
        max_loaned_samples,
    )?;
    Ok(chunk_layout)
}

/// Static per-route byte-region bounds enforced on both transmit and receive paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteLimits {
    /// Maximum allowed metadata prefix length in bytes.
    pub max_metadata_len: usize,
    /// Maximum allowed payload length in bytes.
    pub max_payload_len: usize,
    /// Required power-of-two alignment for the iceoryx2 `[u8]` byte region.
    pub payload_alignment: usize,
}

impl RouteLimits {
    /// Returns the mandatory profile enclosing byte-region ceiling
    /// (`max_metadata_len + max_payload_len + payload_alignment - 1`, matching `profileLimits`
    /// and `representable` in `UPProtocol.Spec.Profile.Transport.Iceoryx2`) without overflowing
    /// `usize`, `isize::MAX`, or `u64`.
    ///
    /// Returns `None` if `max_metadata_len == 0`, `payload_alignment` is not a power of two within
    /// target alignment bounds, `max_metadata_len` or `max_payload_len` exceeds `isize::MAX`,
    /// `max_metadata_len + max_payload_len + payload_alignment` overflows `usize` or `u64`, or the
    /// resulting ceiling exceeds `isize::MAX`.
    #[must_use]
    pub fn max_frame_bytes_checked(&self) -> Option<usize> {
        if self.max_metadata_len == 0
            || !self.payload_alignment.is_power_of_two()
            || self.max_metadata_len > MAX_LAYOUT_SIZE
            || self.max_payload_len > MAX_LAYOUT_SIZE
            || self.payload_alignment > ALIGNMENT_MAX
        {
            return None;
        }
        let sum = self.max_metadata_len.checked_add(self.max_payload_len)?;
        let sum_plus_align = sum.checked_add(self.payload_alignment)?;
        let max_frame = sum.checked_add(self.payload_alignment - 1)?;
        if max_frame > MAX_LAYOUT_SIZE {
            return None;
        }
        let _ = u64::try_from(self.max_metadata_len).ok()?;
        let _ = u64::try_from(self.max_payload_len).ok()?;
        let _ = u64::try_from(self.payload_alignment).ok()?;
        let _ = u64::try_from(sum).ok()?;
        let _ = u64::try_from(sum_plus_align).ok()?;
        let _ = u64::try_from(max_frame).ok()?;
        Some(max_frame)
    }

    /// Validates that route limits are well-formed, enforce non-empty metadata (`v0`), fit wire
    /// header bounds, and produce a valid checked `iceoryx2` chunk layout.
    pub fn validate(&self) -> Result<usize, TransportError> {
        if !self.payload_alignment.is_power_of_two() || self.payload_alignment > ALIGNMENT_MAX {
            return Err(TransportError::InvalidConfig(
                "payload_alignment must be a power of two within target alignment bounds",
            ));
        }
        if self.max_metadata_len == 0 {
            return Err(TransportError::InvalidConfig(
                "max_metadata_len must be at least 1 byte for v0 headers",
            ));
        }
        let max_bytes = self
            .max_frame_bytes_checked()
            .ok_or(TransportError::InvalidConfig(
                "route frame limits exceed v0/usize Layout bounds",
            ))?;
        let _ = validate_chunk_layout(
            &ChunkLayoutSpec::for_requested(self.payload_alignment),
            max_bytes,
        )?;
        Ok(max_bytes)
    }
}

/// Configuration for opening or creating a uProtocol iceoryx2 IPC publish-subscribe route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShmServiceConfig<'a> {
    /// Unique iceoryx2 service name for this uProtocol SHM profile route.
    pub service_name: &'a str,
    /// Optional isolated iceoryx2 root path (for example, per-deployment or per-test namespace).
    pub root_path: Option<&'a str>,
    /// Route-level byte-region limits and alignment.
    pub limits: RouteLimits,
    /// Maximum number of concurrent publishers on the service.
    pub max_publishers: usize,
    /// Maximum number of concurrent subscribers on the service.
    pub max_subscribers: usize,
    /// Maximum number of samples a publisher may loan concurrently.
    pub max_loaned_samples: usize,
    /// Subscriber receive queue depth.
    pub subscriber_max_buffer_size: usize,
    /// Maximum number of samples a subscriber may hold concurrently.
    pub subscriber_max_borrowed_samples: usize,
    /// Whether the subscriber queue drops the oldest unread sample on overflow.
    pub enable_safe_overflow: bool,
}

impl<'a> ShmServiceConfig<'a> {
    /// Creates a conservative default configuration for a bounded serialized SHM route.
    ///
    /// Defaults to `payload_alignment = 1` so serialized routes place the payload immediately
    /// after metadata (`payload_offset == metadata_len`, zero gap) without violating `v0` Check 7
    /// on odd metadata lengths. Call [`Self::with_payload_alignment`] for aligned zero-copy
    /// payload routes.
    #[must_use]
    pub const fn new(
        service_name: &'a str,
        max_metadata_len: usize,
        max_payload_len: usize,
    ) -> Self {
        Self {
            service_name,
            root_path: None,
            limits: RouteLimits {
                max_metadata_len,
                max_payload_len,
                payload_alignment: 1,
            },
            max_publishers: 4,
            max_subscribers: 8,
            max_loaned_samples: 4,
            subscriber_max_buffer_size: 16,
            subscriber_max_borrowed_samples: 4,
            enable_safe_overflow: false,
        }
    }

    /// Sets an explicit iceoryx2 root path for namespace isolation.
    #[must_use]
    pub const fn with_root_path(mut self, root_path: &'a str) -> Self {
        self.root_path = Some(root_path);
        self
    }

    /// Overrides the maximum publisher count for the service.
    #[must_use]
    pub const fn with_max_publishers(mut self, max_publishers: usize) -> Self {
        self.max_publishers = max_publishers;
        self
    }

    /// Overrides the maximum subscriber count for the service.
    #[must_use]
    pub const fn with_max_subscribers(mut self, max_subscribers: usize) -> Self {
        self.max_subscribers = max_subscribers;
        self
    }

    /// Overrides the maximum concurrently loaned samples per publisher.
    #[must_use]
    pub const fn with_max_loaned_samples(mut self, max_loaned_samples: usize) -> Self {
        self.max_loaned_samples = max_loaned_samples;
        self
    }

    /// Overrides the subscriber receive buffer depth.
    #[must_use]
    pub const fn with_subscriber_max_buffer_size(mut self, depth: usize) -> Self {
        self.subscriber_max_buffer_size = depth;
        self
    }

    /// Overrides the maximum concurrently borrowed samples per subscriber.
    #[must_use]
    pub const fn with_subscriber_max_borrowed_samples(mut self, max_borrowed: usize) -> Self {
        self.subscriber_max_borrowed_samples = max_borrowed;
        self
    }

    /// Sets whether safe overflow is enabled on the iceoryx2 service.
    #[must_use]
    pub const fn with_safe_overflow(mut self, enable_safe_overflow: bool) -> Self {
        self.enable_safe_overflow = enable_safe_overflow;
        self
    }

    /// Overrides the power-of-two payload byte-region alignment.
    #[must_use]
    pub const fn with_payload_alignment(mut self, payload_alignment: usize) -> Self {
        self.limits.payload_alignment = payload_alignment;
        self
    }

    fn validate(&self) -> Result<usize, TransportError> {
        if self.service_name.is_empty() {
            return Err(TransportError::InvalidConfig(
                "service_name must not be empty",
            ));
        }
        if self.max_publishers == 0 {
            return Err(TransportError::InvalidConfig(
                "max_publishers must be at least 1",
            ));
        }
        if self.max_subscribers == 0 {
            return Err(TransportError::InvalidConfig(
                "max_subscribers must be at least 1",
            ));
        }
        if self.max_loaned_samples == 0 {
            return Err(TransportError::InvalidConfig(
                "max_loaned_samples must be at least 1",
            ));
        }
        if self.subscriber_max_buffer_size == 0 {
            return Err(TransportError::InvalidConfig(
                "subscriber_max_buffer_size must be at least 1",
            ));
        }
        if self.subscriber_max_borrowed_samples == 0 {
            return Err(TransportError::InvalidConfig(
                "subscriber_max_borrowed_samples must be at least 1",
            ));
        }
        let max_frame_bytes = self.limits.validate()?;
        let chunk_layout = validate_chunk_layout(
            &ChunkLayoutSpec::for_requested(self.limits.payload_alignment),
            max_frame_bytes,
        )?;
        let _ = validate_static_segment_layout(
            chunk_layout,
            self.max_subscribers,
            self.subscriber_max_buffer_size,
            self.subscriber_max_borrowed_samples,
            0,
            self.max_loaned_samples,
        )?;
        Ok(max_frame_bytes)
    }
}

type OpenedService<P, H> = (Node<ipc::Service>, PortFactory<ipc::Service, [P], H>, usize);

fn open_service<P, H>(config: &ShmServiceConfig<'_>) -> Result<OpenedService<P, H>, TransportError>
where
    P: ZeroCopySend + fmt::Debug,
    H: ZeroCopySend + fmt::Debug,
{
    let max_frame_bytes = config.validate()?;

    let mut iox_config = Config::default();
    if let Some(root) = config.root_path {
        let root_path = Path::new(root.as_bytes()).map_err(|_| TransportError::InvalidRootPath)?;
        iox_config.global.set_root_path(&root_path);
    }

    let node = NodeBuilder::new()
        .config(&iox_config)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .map_err(|_| TransportError::NodeCreateFailed)?;

    let service_name =
        ServiceName::new(config.service_name).map_err(|_| TransportError::InvalidServiceName)?;
    let alignment = Alignment::new(config.limits.payload_alignment).ok_or(
        TransportError::InvalidConfig("payload_alignment must be a valid power of two"),
    )?;

    let service = node
        .service_builder(&service_name)
        .publish_subscribe::<[P]>()
        .user_header::<H>()
        .payload_alignment(alignment)
        .max_publishers(config.max_publishers)
        .max_subscribers(config.max_subscribers)
        .subscriber_max_buffer_size(config.subscriber_max_buffer_size)
        .subscriber_max_borrowed_samples(config.subscriber_max_borrowed_samples)
        .history_size(0)
        .enable_safe_overflow(config.enable_safe_overflow)
        .open_or_create()
        .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;

    // Fail closed if an externally created service enables history: `iceoryx2`'s
    // `open_or_create` enforces `.history_size(0)` only as a lower bound (`existing >= 0`), so
    // an existing service with `history_size > 0` would otherwise deliver pre-open frames to a
    // newly attached subscriber.
    if service.static_config().history_size() != 0 {
        return Err(TransportError::InvalidConfig(
            "existing service history_size must be 0",
        ));
    }

    // Check the effective opened-service message layout before any port creation, since an
    // existing service may enforce a larger alignment than the caller requested.
    let effective_spec =
        ChunkLayoutSpec::from_message_type_details(service.static_config().message_type_details());
    if effective_spec.payload_align < config.limits.payload_alignment {
        return Err(TransportError::InvalidConfig(
            "existing service payload_alignment is smaller than requested route alignment",
        ));
    }
    let _ = validate_chunk_layout(&effective_spec, max_frame_bytes)?;

    Ok((node, service, max_frame_bytes))
}

struct RouteBinding {
    handle: RouteHandle,
    setup: RouteSetup,
    source: UUri,
    sink: Option<UUri>,
    format: WireFormatId,
}

impl RouteBinding {
    fn accepts_attributes(&self, source: Option<&UUri>, sink: Option<&UUri>) -> bool {
        source == Some(&self.source) && sink == self.sink.as_ref()
    }
}

/// Exclusive write guard stored inside [`Iceoryx2ShmPublisher`]'s bounded slot table.
///
/// If dropped without transferring ownership to `SampleMut::send` (via [`Tx::abort`], a pre-send
/// [`Tx::commit`] refusal, or dropping the publisher with reserved loans still open), `Drop`
/// volatile-zeroes the entire loaned byte slice (`0..loaned_len`) and all 40 bytes of
/// [`UProtocolShmHeader`] before returning the chunk to `iceoryx2`.
struct PendingTxLoan {
    sample: Option<SampleMut<ipc::Service, [u8], WireShmHeader>>,
    route: RouteHandle,
    generation: u64,
    metadata_len: usize,
    payload_offset: usize,
    payload_cap: u32,
    payload_present: bool,
    alignment: usize,
    sizing: PayloadSizing,
}

impl Drop for PendingTxLoan {
    fn drop(&mut self) {
        if let Some(mut sample) = self.sample.take() {
            // Unsent loan remains exclusively owned by this publisher: volatile-scrub every byte
            // of the loaned slice (`0..loaned_len`) and all 40 bytes of `UProtocolShmHeader`
            // before returning the chunk to `iceoryx2`'s pool.
            volatile_zero_bytes(sample.payload_mut());
            volatile_zero_header(&mut sample.user_header_mut().0);
        }
    }
}

/// Single-worker (`!Send`, `!Sync`) shared-memory publisher backed by `iceoryx2 = "=0.11.0"`
/// implementing [`up_core::Tx`].
///
/// Uses a static preallocated data segment (`AllocationStrategy::Static`), non-blocking
/// backpressure (`BackpressureStrategy::DiscardData`), a fail-closed degradation handler,
/// `history_size == 0` enforcement, and a fixed-capacity (`SLOTS`) reservation table.
///
/// # Allocation, Handoff, and Origin Assumptions of Use
///
/// - **Warm-connection hot path:** Zero heap allocation on the transmit hot path holds once
///   subscriber connections are established. The first [`Tx::commit`] after a subscriber attaches
///   without an explicit [`Self::update_connections`] warmup incurs upstream `iceoryx2 0.11.0`
///   connection-setup allocations (41 allocator calls observed); any later subscriber attach
///   repeats connection setup on the next commit.
/// - **Handoff acceptance vs. delivery:** [`Tx::commit`] returning `Ok(())` indicates handoff
///   acceptance by `SampleMut::send`, not lossless delivery or a zero-drop guarantee. The
///   delivered subscriber count is discarded, and full-queue discard (`BackpressureStrategy::DiscardData`
///   with `enable_safe_overflow = false`) or oldest-sample eviction (`enable_safe_overflow = true`)
///   can drop frames without error.
/// - **Abrupt process kill (`SIGKILL`):** Nodes use `SignalHandlingMode::Disabled` and
///   `Config::default()`, which enables upstream `iceoryx2 0.11.0` automatic dead-node cleanup
///   hooks on node creation, destruction, and service open (`cleanup_dead_nodes_on_creation`,
///   `cleanup_dead_nodes_on_destruction`, `cleanup_dead_nodes_on_open = true`). No background
///   supervisor thread runs inside this crate while ports remain idle/open, and this crate does
///   not directly invoke `Node::list`, `DeadNodeView::blocking_remove_stale_resources`, or
///   `DeadNodeView::try_remove_stale_resources`. If the publisher process is killed abruptly
///   while holding an unsent reservation, `Drop` does not execute, so unsent-slot and header
///   volatile scrubbing does not run and external supervisor/OS cleanup is required while ports
///   remain open.
/// - **Distinct `TransportOrigin`:** Callers must assign a distinct [`TransportOrigin`] to each
///   publisher and subscriber instance; duplicate origins cannot distinguish tokens passed to the
///   wrong port.
pub struct Iceoryx2ShmPublisher<
    const SLOTS: usize,
    const MAX_META: usize,
    const TOKEN_CAP: usize,
    const TRACE_CAP: usize,
    C,
> {
    // Field drop order is safety-relevant: scrub and release any live unsent loans BEFORE
    // dropping the publisher port, and drop the publisher port BEFORE dropping the node.
    loans: [Option<PendingTxLoan>; SLOTS],
    publisher: Publisher<ipc::Service, [u8], WireShmHeader>,
    _node: Node<ipc::Service>,
    codec: C,
    origin: TransportOrigin,
    limits: RouteLimits,
    max_frame_bytes: usize,
    next_seq: u64,
    active_route: Option<RouteBinding>,
    route_gen: u32,
    next_loan_gen: u64,
    attrs_scratch: UAttributes<TOKEN_CAP, TRACE_CAP>,
    meta_scratch: [u8; MAX_META],
}

impl<
        const SLOTS: usize,
        const MAX_META: usize,
        const TOKEN_CAP: usize,
        const TRACE_CAP: usize,
        C,
    > Drop for Iceoryx2ShmPublisher<SLOTS, MAX_META, TOKEN_CAP, TRACE_CAP, C>
{
    fn drop(&mut self) {
        self.attrs_scratch.clear();
        volatile_zero_bytes(&mut self.meta_scratch);
    }
}

impl<
        const SLOTS: usize,
        const MAX_META: usize,
        const TOKEN_CAP: usize,
        const TRACE_CAP: usize,
        C,
    > fmt::Debug for Iceoryx2ShmPublisher<SLOTS, MAX_META, TOKEN_CAP, TRACE_CAP, C>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let live_loans = self.loans.iter().filter(|slot| slot.is_some()).count();
        f.debug_struct("Iceoryx2ShmPublisher")
            .field("origin", &self.origin)
            .field("limits", &self.limits)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("next_seq", &self.next_seq)
            .field("route_active", &self.active_route.is_some())
            .field("live_loans", &live_loans)
            .finish()
    }
}

impl<
        const SLOTS: usize,
        const MAX_META: usize,
        const TOKEN_CAP: usize,
        const TRACE_CAP: usize,
        C,
    > Iceoryx2ShmPublisher<SLOTS, MAX_META, TOKEN_CAP, TRACE_CAP, C>
{
    /// Opens or creates the configured iceoryx2 IPC service and creates a static-segment
    /// publisher ready for [`up_core::Tx::prepare_tx`].
    pub fn open_or_create(
        config: &ShmServiceConfig<'_>,
        codec: C,
        origin: TransportOrigin,
    ) -> Result<Self, TransportError> {
        if SLOTS == 0 {
            return Err(TransportError::InvalidConfig("SLOTS must be at least 1"));
        }
        if MAX_META == 0 {
            return Err(TransportError::InvalidConfig("MAX_META must be at least 1"));
        }
        if config.limits.max_metadata_len > MAX_META {
            return Err(TransportError::InvalidConfig(
                "max_metadata_len exceeds publisher MAX_META capacity",
            ));
        }

        let (node, service, max_frame_bytes) = open_service::<u8, WireShmHeader>(config)?;
        // Re-validate the effective chunk and static data segment layout against the opened
        // service's static config before calling `publisher_builder().create()`, which invokes
        // `MessageTypeDetails::chunk_layout` (`Layout::from_size_align_unchecked`) and static
        // shared-memory sizing inside `iceoryx2 0.11.0`.
        let _ = validate_effective_publisher_layout(
            service.static_config(),
            max_frame_bytes,
            config.max_loaned_samples,
        )?;
        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(max_frame_bytes)
            .allocation_strategy(AllocationStrategy::Static)
            .max_loaned_samples(config.max_loaned_samples)
            .backpressure_strategy(BackpressureStrategy::DiscardData)
            .set_degradation_handler(|_cause, _info| DegradationAction::DegradeAndFail)
            .create()
            .map_err(|_| TransportError::PublisherCreateFailed)?;

        Ok(Self {
            loans: core::array::from_fn(|_| None),
            publisher,
            _node: node,
            codec,
            origin,
            limits: config.limits,
            max_frame_bytes,
            next_seq: 0,
            active_route: None,
            route_gen: 0,
            next_loan_gen: 0,
            attrs_scratch: UAttributes::empty_raw(),
            meta_scratch: [0u8; MAX_META],
        })
    }

    /// Explicitly refreshes iceoryx2 connections to newly attached subscribers.
    pub fn update_connections(&self) -> Result<(), TransportError> {
        self.publisher
            .update_connections()
            .map_err(|_| TransportError::ConnectionUpdateFailed)
    }

    /// Returns the route limits enforced by this publisher.
    #[must_use]
    pub const fn limits(&self) -> RouteLimits {
        self.limits
    }

    /// Returns the [`TransportOrigin`] stamped on route handles and [`TxReservation`] tokens.
    pub const fn origin(&self) -> TransportOrigin {
        self.origin
    }

    /// Returns the next sender-local monotonic frame sequence number that will be assigned.
    #[must_use]
    pub const fn next_frame_seq(&self) -> u64 {
        self.next_seq
    }

    fn take_live_loan(
        &mut self,
        reservation: TxReservation,
    ) -> Result<PendingTxLoan, LeaseError<TxReservation>> {
        if reservation.origin() != self.origin {
            return Err(LeaseError::returned(
                UStatusCode::FAILED_PRECONDITION,
                reservation,
            ));
        }
        let Ok(idx) = usize::try_from(reservation.slot()) else {
            return Err(LeaseError::consumed(UStatusCode::FAILED_PRECONDITION));
        };
        let matches = self
            .loans
            .get(idx)
            .and_then(Option::as_ref)
            .is_some_and(|l| {
                l.generation == reservation.generation() && l.payload_cap == reservation.capacity()
            });
        if !matches {
            return Err(LeaseError::consumed(UStatusCode::FAILED_PRECONDITION));
        }
        match self.loans.get_mut(idx).and_then(Option::take) {
            Some(loan) => Ok(loan),
            None => Err(LeaseError::consumed(UStatusCode::INTERNAL)),
        }
    }
}

impl<
        const SLOTS: usize,
        const MAX_META: usize,
        const TOKEN_CAP: usize,
        const TRACE_CAP: usize,
        C,
    > Tx for Iceoryx2ShmPublisher<SLOTS, MAX_META, TOKEN_CAP, TRACE_CAP, C>
where
    C: WireCodec<Message = UAttributes<TOKEN_CAP, TRACE_CAP>>,
{
    fn prepare_tx(
        &mut self,
        spec: RouteSpec<'_>,
        setup: RouteSetup,
    ) -> Result<RouteHandle, UStatusCode> {
        if !setup.direction().allows_send() {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        if !valid_endpoints(spec.source, spec.sink) {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }
        if spec.format != self.codec.wire_format() {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }
        let setup_align =
            usize::try_from(setup.align()).map_err(|_| UStatusCode::FAILED_PRECONDITION)?;
        if setup_align > self.limits.payload_alignment {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        let setup_max_payload = usize::try_from(setup.max_payload_len())
            .map_err(|_| UStatusCode::RESOURCE_EXHAUSTED)?;
        if setup_max_payload > self.limits.max_payload_len {
            return Err(UStatusCode::RESOURCE_EXHAUSTED);
        }
        if let Some(max_meta) = setup.max_metadata_len() {
            let max_meta_usize =
                usize::try_from(max_meta).map_err(|_| UStatusCode::RESOURCE_EXHAUSTED)?;
            if max_meta_usize > self.limits.max_metadata_len || max_meta_usize > MAX_META {
                return Err(UStatusCode::RESOURCE_EXHAUSTED);
            }
        }
        if self.active_route.is_some() || self.route_gen == u32::MAX {
            return Err(UStatusCode::RESOURCE_EXHAUSTED);
        }

        let handle = RouteHandle::new(self.origin, 0, self.route_gen);
        self.active_route = Some(RouteBinding {
            handle,
            setup,
            source: spec.source.clone(),
            sink: spec.sink.cloned(),
            format: spec.format,
        });
        Ok(handle)
    }

    fn retire_tx(&mut self, route: RouteHandle) -> Result<(), UStatusCode> {
        if route.origin() != self.origin || route.index() != 0 {
            return Err(UStatusCode::NOT_FOUND);
        }
        if let Some(active) = self.active_route.as_ref() {
            if active.handle == route {
                self.active_route = None;
                self.route_gen = self.route_gen.saturating_add(1);
                return Ok(());
            }
        }
        if route.generation() < self.route_gen {
            return Ok(());
        }
        Err(UStatusCode::NOT_FOUND)
    }

    fn reserve(
        &mut self,
        route: RouteHandle,
        meta: &FrameMetaRef<'_>,
        encoded_meta: Option<&[u8]>,
    ) -> Result<TxReservation, UStatusCode> {
        let Some(active) = self.active_route.as_ref() else {
            return Err(UStatusCode::NOT_FOUND);
        };
        if active.handle != route {
            return Err(UStatusCode::NOT_FOUND);
        }
        let setup = active.setup;
        let expected_format = active.format;

        meta.validate_for_send()?;
        if meta.wire_format() != expected_format
            || !active.accepts_attributes(meta.attributes().source, meta.attributes().sink)
        {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }

        let payload_present = meta.payload_len().is_some();
        let payload_cap = meta.payload_len().unwrap_or(0);
        let payload_cap_usize =
            usize::try_from(payload_cap).map_err(|_| UStatusCode::OUT_OF_RANGE)?;
        if payload_cap > setup.max_payload_len() || payload_cap_usize > self.limits.max_payload_len
        {
            return Err(UStatusCode::OUT_OF_RANGE);
        }

        // Resolve wire-encoded metadata bytes:
        // - `Some(raw)` preserves exact opaque ingress metadata bytes verbatim after proving
        //   decoded agreement with `meta.attributes()` via `self.codec.decode_into`.
        // - `None` encodes `meta.attributes()` into `self.meta_scratch` via `self.codec.encode`,
        //   enabling `Tx::send` and `Tx::send_with` directly over SHM.
        let meta_len = match encoded_meta {
            Some(raw_meta) => {
                if raw_meta.is_empty() {
                    return Err(UStatusCode::INVALID_ARGUMENT);
                }
                let raw_u32 =
                    u32::try_from(raw_meta.len()).map_err(|_| UStatusCode::OUT_OF_RANGE)?;
                if let Some(max_meta) = setup.max_metadata_len() {
                    if raw_u32 > max_meta {
                        return Err(UStatusCode::OUT_OF_RANGE);
                    }
                }
                if raw_meta.len() > self.limits.max_metadata_len {
                    return Err(UStatusCode::OUT_OF_RANGE);
                }
                if raw_meta.len() > MAX_META {
                    return Err(UStatusCode::RESOURCE_EXHAUSTED);
                }

                self.attrs_scratch.clear();
                let decode_res = self.codec.decode_into(raw_meta, &mut self.attrs_scratch);
                let agrees = match decode_res {
                    Ok(()) => self.attrs_scratch.as_attributes_ref() == *meta.attributes(),
                    Err(code) => {
                        self.attrs_scratch.clear();
                        return Err(fail_closed_status(code));
                    }
                };
                self.attrs_scratch.clear();
                if !agrees {
                    return Err(UStatusCode::INVALID_ARGUMENT);
                }
                raw_meta.len()
            }
            None => {
                self.attrs_scratch.clear();
                if self
                    .attrs_scratch
                    .copy_from_raw_ref(meta.attributes())
                    .is_err()
                {
                    self.attrs_scratch.clear();
                    return Err(UStatusCode::RESOURCE_EXHAUSTED);
                }
                volatile_zero_bytes(&mut self.meta_scratch);
                let encoded_res = self
                    .codec
                    .encode(&self.attrs_scratch, &mut self.meta_scratch);
                self.attrs_scratch.clear();
                let written_len = match encoded_res {
                    Ok(len) => len,
                    Err(code) => {
                        volatile_zero_bytes(&mut self.meta_scratch);
                        return Err(fail_closed_status(code));
                    }
                };
                if written_len == 0 || written_len > MAX_META {
                    volatile_zero_bytes(&mut self.meta_scratch);
                    return Err(UStatusCode::INTERNAL);
                }
                let Ok(written_u32) = u32::try_from(written_len) else {
                    volatile_zero_bytes(&mut self.meta_scratch);
                    return Err(UStatusCode::OUT_OF_RANGE);
                };
                if let Some(max_meta) = setup.max_metadata_len() {
                    if written_u32 > max_meta {
                        volatile_zero_bytes(&mut self.meta_scratch);
                        return Err(UStatusCode::OUT_OF_RANGE);
                    }
                }
                if written_len > self.limits.max_metadata_len {
                    volatile_zero_bytes(&mut self.meta_scratch);
                    return Err(UStatusCode::OUT_OF_RANGE);
                }
                written_len
            }
        };

        let result = (|| -> Result<TxReservation, UStatusCode> {
            let alignment = self.limits.payload_alignment;
            let payload_offset =
                checked_align_up(meta_len, alignment).ok_or(UStatusCode::OUT_OF_RANGE)?;
            let total_len = payload_offset
                .checked_add(payload_cap_usize)
                .ok_or(UStatusCode::OUT_OF_RANGE)?;
            if total_len > self.max_frame_bytes {
                return Err(UStatusCode::OUT_OF_RANGE);
            }
            let next_seq_after = self
                .next_seq
                .checked_add(1)
                .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;

            let slot_idx = self
                .loans
                .iter()
                .position(Option::is_none)
                .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
            let slot_u32 = u32::try_from(slot_idx).map_err(|_| UStatusCode::OUT_OF_RANGE)?;

            let generation = self.next_loan_gen;
            // Wrap the loaned `SampleMut` in `PendingTxLoan` BEFORE validating or writing any
            // metadata/header/payload bytes so every subsequent error path drops through
            // `PendingTxLoan::drop` and volatile-scrubs the entire slot and 40-byte header.
            let mut pending = PendingTxLoan {
                sample: Some(
                    self.publisher
                        .loan_slice(total_len)
                        .map_err(map_loan_error)?,
                ),
                route,
                generation,
                metadata_len: meta_len,
                payload_offset,
                payload_cap,
                payload_present,
                alignment,
                sizing: setup.sizing(),
            };

            {
                let Some(sample) = pending.sample.as_mut() else {
                    return Err(UStatusCode::INTERNAL);
                };
                let region_len = sample.payload().len();
                let region_base = sample.payload().as_ptr().addr();
                let aligned_ok = region_len >= total_len
                    && payload_offset.is_multiple_of(alignment)
                    && region_base != 0
                    && region_base.checked_add(total_len).is_some()
                    && region_base
                        .checked_add(payload_offset)
                        .is_some_and(|addr| addr != 0 && addr.is_multiple_of(alignment));
                if !aligned_ok {
                    return Err(UStatusCode::INTERNAL);
                }

                let meta_src = match encoded_meta {
                    Some(raw) => raw,
                    None => self
                        .meta_scratch
                        .get(..meta_len)
                        .ok_or(UStatusCode::INTERNAL)?,
                };
                let Some(dst) = sample.payload_mut().get_mut(..meta_len) else {
                    return Err(UStatusCode::INTERNAL);
                };
                dst.copy_from_slice(meta_src);
            }

            let Some(entry) = self.loans.get_mut(slot_idx) else {
                return Err(UStatusCode::INTERNAL);
            };
            if entry.is_some() {
                return Err(UStatusCode::INTERNAL);
            }
            *entry = Some(pending);
            self.next_seq = next_seq_after;
            self.next_loan_gen = generation.wrapping_add(1);

            Ok(TxReservation::issue(
                self.origin,
                slot_u32,
                generation,
                payload_cap,
            ))
        })();

        volatile_zero_bytes(&mut self.meta_scratch);
        result
    }

    fn slot_mut(&mut self, reservation: &TxReservation) -> Result<&mut [u8], UStatusCode> {
        if reservation.origin() != self.origin {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        let idx =
            usize::try_from(reservation.slot()).map_err(|_| UStatusCode::FAILED_PRECONDITION)?;
        let loan = self
            .loans
            .get_mut(idx)
            .and_then(Option::as_mut)
            .ok_or(UStatusCode::FAILED_PRECONDITION)?;
        if loan.generation != reservation.generation() || loan.payload_cap != reservation.capacity()
        {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        let cap_usize = usize::try_from(loan.payload_cap).map_err(|_| UStatusCode::INTERNAL)?;
        let end = loan
            .payload_offset
            .checked_add(cap_usize)
            .ok_or(UStatusCode::INTERNAL)?;
        let sample = loan.sample.as_mut().ok_or(UStatusCode::INTERNAL)?;
        sample
            .payload_mut()
            .get_mut(loan.payload_offset..end)
            .ok_or(UStatusCode::INTERNAL)
    }

    fn commit(
        &mut self,
        reservation: TxReservation,
        written: Option<u32>,
    ) -> Result<(), LeaseError<TxReservation>> {
        let mut loan = self.take_live_loan(reservation)?;

        // From here until `loan.sample.take()`, every error path drops `loan` with
        // `loan.sample == Some(...)`, triggering `PendingTxLoan::drop`'s whole-slot volatile scrub.
        let route_open = self
            .active_route
            .as_ref()
            .is_some_and(|active| active.handle == loan.route);
        if !route_open {
            return Err(LeaseError::consumed(UStatusCode::NOT_FOUND));
        }

        let expected = if loan.payload_present {
            Some(loan.payload_cap)
        } else {
            None
        };
        if !loan.sizing.admits(expected, written) {
            return Err(LeaseError::consumed(UStatusCode::INVALID_ARGUMENT));
        }

        let written_u32 = written.unwrap_or(0);
        let Ok(written_len) = usize::try_from(written_u32) else {
            return Err(LeaseError::consumed(UStatusCode::OUT_OF_RANGE));
        };
        let Some(payload_end) = loan.payload_offset.checked_add(written_len) else {
            return Err(LeaseError::consumed(UStatusCode::OUT_OF_RANGE));
        };

        let (Ok(meta_u64), Ok(offset_u64), Ok(written_u64), Ok(align_u64)) = (
            u64::try_from(loan.metadata_len),
            u64::try_from(loan.payload_offset),
            u64::try_from(written_len),
            u64::try_from(loan.alignment),
        ) else {
            return Err(LeaseError::consumed(UStatusCode::OUT_OF_RANGE));
        };

        let header = UProtocolShmHeader::new(meta_u64, offset_u64, written_u64, align_u64);

        {
            let Some(sample) = loan.sample.as_mut() else {
                return Err(LeaseError::consumed(UStatusCode::INTERNAL));
            };
            let header_base = core::ptr::from_ref(sample.user_header()).addr();
            let region_len = sample.payload().len();
            let region_base = sample.payload().as_ptr().addr();

            if header
                .validate_mapped_layout(header_base, region_base, region_len, &self.limits)
                .is_err()
            {
                return Err(LeaseError::consumed(UStatusCode::INTERNAL));
            }

            // Explicitly zero alignment gap `[metadata_len..payload_offset)` and any tail bytes
            // `[payload_end..region_len)` prior to publication handoff.
            let bytes = sample.payload_mut();
            if let Some(gap) = bytes.get_mut(loan.metadata_len..loan.payload_offset) {
                volatile_zero_bytes(gap);
            }
            if let Some(tail) = bytes.get_mut(payload_end..) {
                volatile_zero_bytes(tail);
            }
            *sample.user_header_mut() = WireShmHeader(header);
        }

        // Point of handoff: disarm `PendingTxLoan::drop` before calling `SampleMut::send`.
        // No fallible step may occur after `sample.send()` succeeds, and any `send()` error
        // reports `CommitExposure::Uncertain` without scrubbing the possibly-exposed slot.
        let Some(sample) = loan.sample.take() else {
            return Err(LeaseError::consumed(UStatusCode::INTERNAL));
        };
        match sample.send() {
            Ok(_delivered) => Ok(()),
            Err(err) => Err(LeaseError::uncertain(map_send_error(err))),
        }
    }

    fn abort(&mut self, reservation: TxReservation) -> Result<(), LeaseError<TxReservation>> {
        let loan = self.take_live_loan(reservation)?;
        // Dropping `loan` invokes `PendingTxLoan::drop`, volatile-scrubbing every byte of the
        // loaned slice and all 40 bytes of `UProtocolShmHeader` before returning the slot.
        drop(loan);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DrainWindow {
    mark: DrainMark,
    remaining: u32,
}

struct LiveRxLoan<const MAX_META: usize, const TOKEN_CAP: usize, const TRACE_CAP: usize> {
    // Keeps the `iceoryx2` borrowed SHM chunk mapped and pinned until release or subscriber drop.
    // Typed over `[AtomicByte]` + `AtomicShmHeader` (`!Freeze`) so `SourceAccess` routes never
    // form `&[u8]` or `&UProtocolShmHeader` over writer-writable shared memory. Neither
    // `Rx::copy_payload_into` nor `Rx::payload` calls `Sample::payload()`, `Sample::header()`,
    // or `Sample::user_header()` after `Rx::poll` validation.
    _sample: Sample<ipc::Service, [AtomicByte], AtomicShmHeader>,
    generation: u64,
    access_class: LoanAccessClass,
    meta: FrameMeta<TOKEN_CAP, TRACE_CAP>,
    raw_meta: [u8; MAX_META],
    raw_meta_len: usize,
    // Poll-validated raw payload base pointer (`region.as_ptr().add(payload_offset)` when
    // `payload_present`, null otherwise). Valid for reads of `payload_len <= payload_extent`
    // bytes while `_sample` remains live.
    payload_ptr: *const AtomicByte,
    payload_len: usize,
    initialized_len: u32,
    payload_extent: u32,
    payload_align: u32,
    payload_present: bool,
}

impl<const MAX_META: usize, const TOKEN_CAP: usize, const TRACE_CAP: usize> Drop
    for LiveRxLoan<MAX_META, TOKEN_CAP, TRACE_CAP>
{
    fn drop(&mut self) {
        self.meta.clear();
        volatile_zero_bytes(&mut self.raw_meta);
        self.payload_ptr = core::ptr::null();
    }
}

/// Single-worker (`!Send`, `!Sync`) shared-memory subscriber backed by `iceoryx2 = "=0.11.0"`
/// implementing [`up_core::Rx`].
///
/// Opens the wire-compatible `[AtomicByte]` + `AtomicShmHeader` subscriber view against stock `v0`
/// (`[u8]` + [`UProtocolShmHeader`]) publishers, refuses existing services with `history_size != 0`,
/// enforces all ordered `v0` Checks 0..7 over an atomic 40-byte header snapshot, checks actual
/// runtime payload pointer alignment, preserves original wire-encoded metadata bytes per live
/// lease, enforces a monotonic non-resetting [`DrainProfile::BoundedCount`] budget per
/// [`DrainMark`] (retiring previously issued marks inclusively through `u64::MAX` on
/// [`Rx::retire_rx`] and failing closed on [`Rx::drain_mark`] after `u64::MAX` without wrapping or
/// reuse; recovery after epoch exhaustion requires a fresh [`Iceoryx2ShmSubscriber`] with a fresh
/// [`TransportOrigin`]), keeps [`LoanAccessClass::Held`] routes zero-copy via [`Rx::payload`],
/// refuses direct `&[u8]` payload borrows on [`LoanAccessClass::SourceAccess`] routes while
/// copying out exclusively via `AtomicU8::load(Ordering::Relaxed)` + `fence(Ordering::Acquire)`,
/// drains unread frames across both active and expired publisher connections up to
/// `(max_publishers + expired_connection_buffer) * buffer_size` on [`Rx::retire_rx`] before
/// committing retirement (failing closed without retiring the active route on
/// `ReceiveError::ExceedsMaxBorrows`, any other `ReceiveError`, or non-empty drain-cap exhaustion
/// so callers can release held leases and retry), and honestly reports
/// [`ReleaseOutcome::SharedRelinquished`] on [`Rx::release`].
///
/// # Residual Control-Plane, Header-Colocation, Cold-Poll, Process-Kill, and Origin AoUs
///
/// - **Header colocation and trusted middleware control plane:** Typing the subscriber over
///   `[AtomicByte]` + `AtomicShmHeader` eliminates transient `&[u8]` and `&UProtocolShmHeader`
///   references over payload and 40-byte user-header bytes on `SourceAccess` routes. However,
///   stock `iceoryx2 = "=0.11.0"` colocates the middleware `PublishSubscribeHeader`, the 40-byte
///   `v0` user header, and the byte region inside the same publisher-owned writer-writable SHM
///   chunk (disjoint offsets within one mapping) and keeps its control plane (`submission_queue`
///   offsets, segment address translation, allocator metadata, and non-atomic
///   `&PublishSubscribeHeader` / `Header::number_of_elements`) non-atomic. Validation inspects a
///   point-in-time snapshot; protected `SourceAccess` routes rely on E2E Profile 1 CRC-64/XZ to
///   reject torn snapshots (and OS/MMU separation where header tampering must be prevented), while
///   `Held` routes assume no concurrent writer mutation after handoff.
/// - **Cold-poll connection allocations:** Zero heap allocation on the receive hot path holds only
///   once publisher connections are established. The first [`Rx::poll`] (or [`Self::has_samples`]
///   / [`Rx::retire_rx`]) after a publisher attaches without an explicit
///   [`Self::update_connections`] warmup invokes stock `iceoryx2`'s `Subscriber::update_connections`
///   (`force_update_connections`), incurring upstream connection-setup heap allocations and POSIX
///   SHM segment opens/mappings; any subsequent publisher attachment or reconnection repeats
///   connection setup on the next poll.
/// - **Abrupt process kill (`SIGKILL`):** Nodes use `SignalHandlingMode::Disabled` and
///   `Config::default()`, which enables upstream `iceoryx2 0.11.0` automatic dead-node cleanup
///   hooks on node creation, destruction, and service open (`cleanup_dead_nodes_on_creation`,
///   `cleanup_dead_nodes_on_destruction`, `cleanup_dead_nodes_on_open = true`). No background
///   supervisor thread runs inside this crate while ports remain idle/open, and this crate does
///   not directly invoke `Node::list`, `DeadNodeView::blocking_remove_stale_resources`, or
///   `DeadNodeView::try_remove_stale_resources`; external supervisor or OS lifecycle recovery
///   is required to reclaim stale resources promptly while ports stay open after an ungraceful
///   publisher or subscriber crash.
/// - **Distinct `TransportOrigin`:** Callers must assign a distinct [`TransportOrigin`] to each
///   publisher and subscriber instance.
pub struct Iceoryx2ShmSubscriber<
    const SLOTS: usize,
    const MAX_META: usize,
    const TOKEN_CAP: usize,
    const TRACE_CAP: usize,
    C,
> {
    // Field drop order is safety-relevant: drop live borrowed samples BEFORE dropping the
    // subscriber port, and drop the subscriber port BEFORE dropping the node.
    loans: [Option<LiveRxLoan<MAX_META, TOKEN_CAP, TRACE_CAP>>; SLOTS],
    subscriber: Subscriber<ipc::Service, [AtomicByte], AtomicShmHeader>,
    _node: Node<ipc::Service>,
    codec: C,
    origin: TransportOrigin,
    limits: RouteLimits,
    max_publishers: usize,
    expired_connection_buffer: usize,
    active_route: Option<RouteBinding>,
    route_gen: u32,
    issued_drain_epoch: Cell<u64>,
    retired_through: u64,
    drain_windows: [Option<DrainWindow>; DRAIN_TRACK_CAP],
    next_loan_gen: u64,
}

impl<
        const SLOTS: usize,
        const MAX_META: usize,
        const TOKEN_CAP: usize,
        const TRACE_CAP: usize,
        C,
    > fmt::Debug for Iceoryx2ShmSubscriber<SLOTS, MAX_META, TOKEN_CAP, TRACE_CAP, C>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let live_loans = self.loans.iter().filter(|slot| slot.is_some()).count();
        f.debug_struct("Iceoryx2ShmSubscriber")
            .field("origin", &self.origin)
            .field("limits", &self.limits)
            .field("route_active", &self.active_route.is_some())
            .field("live_loans", &live_loans)
            .finish()
    }
}

impl<
        const SLOTS: usize,
        const MAX_META: usize,
        const TOKEN_CAP: usize,
        const TRACE_CAP: usize,
        C,
    > Iceoryx2ShmSubscriber<SLOTS, MAX_META, TOKEN_CAP, TRACE_CAP, C>
{
    /// Opens or creates the configured iceoryx2 IPC service and creates a subscriber port ready
    /// for [`up_core::Rx::prepare_rx`].
    pub fn open_or_create(
        config: &ShmServiceConfig<'_>,
        codec: C,
        origin: TransportOrigin,
    ) -> Result<Self, TransportError> {
        if SLOTS == 0 {
            return Err(TransportError::InvalidConfig("SLOTS must be at least 1"));
        }
        if MAX_META == 0 {
            return Err(TransportError::InvalidConfig("MAX_META must be at least 1"));
        }
        if config.limits.max_metadata_len > MAX_META {
            return Err(TransportError::InvalidConfig(
                "max_metadata_len exceeds subscriber MAX_META capacity",
            ));
        }

        let (node, service, _max_frame_bytes) =
            open_service::<AtomicByte, AtomicShmHeader>(config)?;
        let max_publishers = service.static_config().max_publishers().max(1);
        // Match upstream `iceoryx2 0.11.0` `Subscriber::new`: expired-connection queue capacity is
        // `max(subscriber_expired_connection_buffer, effective_subscriber_max_borrowed_samples)`.
        let expired_connection_buffer = node
            .config()
            .defaults
            .publish_subscribe
            .subscriber_expired_connection_buffer
            .max(service.static_config().subscriber_max_borrowed_samples());
        let subscriber = service
            .subscriber_builder()
            .buffer_size(config.subscriber_max_buffer_size)
            .set_degradation_handler(|_cause, _info| DegradationAction::DegradeAndFail)
            .create()
            .map_err(|_| TransportError::SubscriberCreateFailed)?;

        Ok(Self {
            loans: core::array::from_fn(|_| None),
            subscriber,
            _node: node,
            codec,
            origin,
            limits: config.limits,
            max_publishers,
            expired_connection_buffer,
            active_route: None,
            route_gen: 0,
            issued_drain_epoch: Cell::new(0),
            retired_through: 0,
            drain_windows: [None; DRAIN_TRACK_CAP],
            next_loan_gen: 0,
        })
    }

    /// Reports whether at least one unread sample is queued in the subscriber buffer.
    pub fn has_samples(&self) -> Result<bool, TransportError> {
        self.subscriber
            .has_samples()
            .map_err(|_| TransportError::ConnectionUpdateFailed)
    }

    /// Explicitly refreshes iceoryx2 connections to newly attached publishers.
    pub fn update_connections(&self) -> Result<(), TransportError> {
        self.subscriber
            .update_connections()
            .map_err(|_| TransportError::ConnectionUpdateFailed)
    }

    /// Returns the route limits enforced by this subscriber.
    #[must_use]
    pub const fn limits(&self) -> RouteLimits {
        self.limits
    }

    /// Returns the [`TransportOrigin`] stamped on route handles and [`RxLease`] tokens.
    pub const fn origin(&self) -> TransportOrigin {
        self.origin
    }

    #[cfg(test)]
    fn seed_issued_drain_epoch_for_test(&self, epoch: u64) {
        self.issued_drain_epoch.set(epoch);
    }

    fn live_loan(
        &self,
        lease: &RxLease,
    ) -> Result<&LiveRxLoan<MAX_META, TOKEN_CAP, TRACE_CAP>, UStatusCode> {
        if lease.origin() != self.origin {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        let idx = usize::try_from(lease.slot()).map_err(|_| UStatusCode::FAILED_PRECONDITION)?;
        let loan = self
            .loans
            .get(idx)
            .and_then(Option::as_ref)
            .ok_or(UStatusCode::FAILED_PRECONDITION)?;
        if loan.generation != lease.generation() {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        Ok(loan)
    }

    /// Resolves the monotonic drain budget slot for `mark` without resetting previously decremented,
    /// evicted, or retired marks.
    ///
    /// Guarantees that every [`DrainMark`] delivers at most `max_frames` samples across the entire
    /// lifetime of the subscriber, including at the `u64::MAX` boundary, even under alternating
    /// (`A -> B -> A`), churned, or retire/re-prepare patterns. Retired marks are tracked
    /// inclusively via `retired_through` (`0` initially, so unissued/exhausted `DrainMark(0)` is
    /// always rejected); after `u64::MAX` is issued and retired, all subsequent polls fail closed
    /// without dequeuing queued samples.
    fn resolve_drain_window(&mut self, mark: DrainMark, max_frames: u32) -> Option<usize> {
        let issued = self.issued_drain_epoch.get();
        if mark.0 == 0 || mark.0 > issued || mark.0 <= self.retired_through {
            return None;
        }

        for (idx, slot) in self.drain_windows.iter().enumerate() {
            if let Some(win) = slot {
                if win.mark == mark {
                    return if win.remaining > 0 { Some(idx) } else { None };
                }
            }
        }

        if max_frames == 0 {
            return None;
        }

        if let Some(empty_idx) = self.drain_windows.iter().position(Option::is_none) {
            if let Some(slot) = self.drain_windows.get_mut(empty_idx) {
                *slot = Some(DrainWindow {
                    mark,
                    remaining: max_frames,
                });
                return Some(empty_idx);
            }
        }

        // Fixed table is full: evict the oldest tracked mark and advance `retired_through`
        // inclusively through it so evicted marks can never be re-admitted with a fresh budget.
        let mut min_idx = 0usize;
        let mut min_mark_val = u64::MAX;
        for (idx, slot) in self.drain_windows.iter().enumerate() {
            if let Some(win) = slot {
                if win.mark.0 < min_mark_val {
                    min_mark_val = win.mark.0;
                    min_idx = idx;
                }
            }
        }
        if mark.0 <= min_mark_val {
            return None;
        }
        self.retired_through = self.retired_through.max(min_mark_val);
        if let Some(slot) = self.drain_windows.get_mut(min_idx) {
            *slot = Some(DrainWindow {
                mark,
                remaining: max_frames,
            });
            return Some(min_idx);
        }
        None
    }
}

impl<
        const SLOTS: usize,
        const MAX_META: usize,
        const TOKEN_CAP: usize,
        const TRACE_CAP: usize,
        C,
    > Rx for Iceoryx2ShmSubscriber<SLOTS, MAX_META, TOKEN_CAP, TRACE_CAP, C>
where
    C: WireCodec<Message = UAttributes<TOKEN_CAP, TRACE_CAP>>,
{
    fn prepare_rx(
        &mut self,
        spec: RouteSpec<'_>,
        setup: RouteSetup,
    ) -> Result<RouteHandle, UStatusCode> {
        if !setup.direction().allows_receive() {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        if !valid_endpoints(spec.source, spec.sink) {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }
        if spec.format != self.codec.wire_format() {
            return Err(UStatusCode::INVALID_ARGUMENT);
        }
        let setup_align =
            usize::try_from(setup.align()).map_err(|_| UStatusCode::FAILED_PRECONDITION)?;
        if setup_align > self.limits.payload_alignment {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        let setup_max_payload = usize::try_from(setup.max_payload_len())
            .map_err(|_| UStatusCode::RESOURCE_EXHAUSTED)?;
        if setup_max_payload > self.limits.max_payload_len {
            return Err(UStatusCode::RESOURCE_EXHAUSTED);
        }
        if let Some(max_meta) = setup.max_metadata_len() {
            let max_meta_usize =
                usize::try_from(max_meta).map_err(|_| UStatusCode::RESOURCE_EXHAUSTED)?;
            if max_meta_usize > self.limits.max_metadata_len || max_meta_usize > MAX_META {
                return Err(UStatusCode::RESOURCE_EXHAUSTED);
            }
        }
        if self.active_route.is_some() || self.route_gen == u32::MAX {
            return Err(UStatusCode::RESOURCE_EXHAUSTED);
        }

        let handle = RouteHandle::new(self.origin, 0, self.route_gen);
        self.active_route = Some(RouteBinding {
            handle,
            setup,
            source: spec.source.clone(),
            sink: spec.sink.cloned(),
            format: spec.format,
        });
        Ok(handle)
    }

    /// Retires the active receive route, permanently retires every previously issued [`DrainMark`]
    /// inclusively through `u64::MAX` (so no retired mark, including `DrainMark(u64::MAX)`, can
    /// receive a fresh drain budget after re-preparing a route), and discards unread queued frames
    /// across both active and expired publisher connections up to
    /// `(max_publishers + expired_connection_buffer) * buffer_size` before committing retirement.
    ///
    /// Fails closed without retiring the active route or advancing retirement state if unread
    /// frames remain queued behind borrow-limited caller leases
    /// ([`UStatusCode::RESOURCE_EXHAUSTED`]), if `receive()` or `has_samples()` reports another
    /// upstream error ([`UStatusCode::INTERNAL`]), or if unread samples still remain after
    /// reaching the drain bound ([`UStatusCode::RESOURCE_EXHAUSTED`]).
    fn retire_rx(&mut self, route: RouteHandle) -> Result<(), UStatusCode> {
        if route.origin() != self.origin || route.index() != 0 {
            return Err(UStatusCode::NOT_FOUND);
        }
        let is_active = self
            .active_route
            .as_ref()
            .is_some_and(|active| active.handle == route);
        if is_active {
            // Discard queued unread frames across both active publisher connections and expired
            // (`to_be_removed_connections`) publisher connections BEFORE committing retirement.
            // `iceoryx2 0.11.0` keeps one receive queue of depth `buffer_size()` per active
            // publisher connection (up to `max_publishers`) and per expired connection retained
            // in `to_be_removed_connections` (up to `expired_connection_buffer`), so bound the
            // drain loop by `(max_publishers + expired_connection_buffer) * buffer_size()`.
            //
            // Fail closed without retiring `active_route` or advancing `route_gen` /
            // `retired_through` if `receive()` returns `ReceiveError::ExceedsMaxBorrows` (so the
            // caller can release held leases and retry `retire_rx(route)`), any other
            // `ReceiveError`, or if `has_samples()` is not `Ok(false)` upon reaching `drain_cap`.
            let buf_size = self.subscriber.buffer_size();
            let drain_cap = self
                .max_publishers
                .saturating_add(self.expired_connection_buffer)
                .saturating_mul(buf_size)
                .max(buf_size);
            let mut discarded = 0usize;
            let mut drained_empty = false;
            while discarded < drain_cap {
                match self.subscriber.receive() {
                    Ok(Some(sample)) => {
                        drop(sample);
                        discarded = discarded.wrapping_add(1);
                    }
                    Ok(None) => {
                        drained_empty = true;
                        break;
                    }
                    Err(ReceiveError::ExceedsMaxBorrows) => {
                        return Err(UStatusCode::RESOURCE_EXHAUSTED);
                    }
                    Err(_) => {
                        return Err(UStatusCode::INTERNAL);
                    }
                }
            }
            if !drained_empty {
                match self.subscriber.has_samples() {
                    Ok(false) => {}
                    Ok(true) => return Err(UStatusCode::RESOURCE_EXHAUSTED),
                    Err(_) => return Err(UStatusCode::INTERNAL),
                }
            }
            self.active_route = None;
            self.route_gen = self.route_gen.saturating_add(1);
            self.retired_through = self.retired_through.max(self.issued_drain_epoch.get());
            self.drain_windows = [None; DRAIN_TRACK_CAP];
            return Ok(());
        }
        if route.generation() < self.route_gen {
            return Ok(());
        }
        Err(UStatusCode::NOT_FOUND)
    }

    fn drain_profile(&self, route: RouteHandle) -> Result<DrainProfile, UStatusCode> {
        let Some(active) = self.active_route.as_ref() else {
            return Err(UStatusCode::NOT_FOUND);
        };
        if active.handle != route {
            return Err(UStatusCode::NOT_FOUND);
        }
        let max_frames = u32::try_from(self.subscriber.buffer_size()).unwrap_or(u32::MAX);
        Ok(DrainProfile::BoundedCount { max_frames })
    }

    /// Captures a monotonic [`DrainMark`] bounding a finite receive drain loop.
    ///
    /// Epochs advance strictly from `1` through `u64::MAX` without wrapping or reusing previously
    /// issued marks. Once `u64::MAX` has been issued, further calls fail closed by returning the
    /// permanently rejected sentinel `DrainMark(0)`, leaving queued samples untouched on
    /// [`Rx::poll`]; recovery after epoch exhaustion requires opening a fresh
    /// [`Iceoryx2ShmSubscriber`] with a fresh [`TransportOrigin`].
    fn drain_mark(&self) -> DrainMark {
        match self.issued_drain_epoch.get().checked_add(1) {
            Some(next) => {
                self.issued_drain_epoch.set(next);
                DrainMark(next)
            }
            None => DrainMark(0),
        }
    }

    fn poll(
        &mut self,
        route: RouteHandle,
        mark: DrainMark,
    ) -> Result<Option<RxLease>, UStatusCode> {
        let Some(active) = self.active_route.as_ref() else {
            return Err(UStatusCode::NOT_FOUND);
        };
        if active.handle != route {
            return Err(UStatusCode::NOT_FOUND);
        }
        let setup = active.setup;

        let max_frames = u32::try_from(self.subscriber.buffer_size()).unwrap_or(u32::MAX);
        let Some(win_idx) = self.resolve_drain_window(mark, max_frames) else {
            return Ok(None);
        };

        let slot_idx = self
            .loans
            .iter()
            .position(Option::is_none)
            .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
        let slot_u32 = u32::try_from(slot_idx).map_err(|_| UStatusCode::OUT_OF_RANGE)?;

        let Some(sample) = self.subscriber.receive().map_err(map_receive_error)? else {
            return Ok(None);
        };

        // Charge the monotonic drain budget immediately upon dequeuing a sample so malformed
        // peer traffic cannot defeat the finite-drain bound.
        if let Some(Some(win)) = self.drain_windows.get_mut(win_idx) {
            win.remaining = win.remaining.saturating_sub(1);
        }

        // Check 0: header storage extent and 8-byte alignment, followed by a single atomic
        // 40-byte copy-out via `AtomicShmHeader::snapshot_bytes` (`AtomicU8::load(Relaxed)` +
        // `fence(Acquire)`). Never constructs `&UProtocolShmHeader` or `&[u8]` over shared memory.
        let (header_base, raw_header) = {
            let header_ref: &AtomicShmHeader = sample.user_header();
            let header_base = core::ptr::from_ref(header_ref).addr();
            UProtocolShmHeader::validate_header_storage(header_base, crate::header::HEADER_SIZE)
                .map_err(|_| UStatusCode::DATA_LOSS)?;
            (header_base, header_ref.snapshot_bytes())
        };
        let header = UProtocolShmHeader::from_native_bytes(&raw_header)
            .map_err(|_| UStatusCode::DATA_LOSS)?;

        // Checks 1..6a: validate the snapshotted header fields and peer-supplied element count
        // BEFORE calling `sample.payload()`.
        // Residual trusted control-plane AoU: stock `iceoryx2 = "=0.11.0"` `sample.header()`
        // returns a plain non-atomic `&PublishSubscribeHeader`.
        let raw_elements = sample.header().number_of_elements();
        let (layout, slice_len) = header
            .validate_header_and_extent_raw(raw_elements, &self.limits)
            .map_err(|_| UStatusCode::DATA_LOSS)?;

        let setup_align = usize::try_from(setup.align()).map_err(|_| UStatusCode::DATA_LOSS)?;
        let setup_max_payload =
            usize::try_from(setup.max_payload_len()).map_err(|_| UStatusCode::DATA_LOSS)?;
        if layout.metadata_len > MAX_META
            || layout.payload_len > setup_max_payload
            || layout.alignment < setup_align
        {
            return Err(UStatusCode::DATA_LOSS);
        }
        if let Some(max_meta) = setup.max_metadata_len() {
            let max_meta_usize = usize::try_from(max_meta).map_err(|_| UStatusCode::DATA_LOSS)?;
            if layout.metadata_len > max_meta_usize {
                return Err(UStatusCode::DATA_LOSS);
            }
        }
        let initialized_len =
            u32::try_from(layout.payload_len).map_err(|_| UStatusCode::DATA_LOSS)?;
        let payload_align = u32::try_from(layout.alignment).map_err(|_| UStatusCode::DATA_LOSS)?;

        // `sample.payload()` returns `&[AtomicByte]` (`!Freeze`), never `&[u8]`. Extract
        // `(region_ptr, region_len)` once and cache the validated `*const AtomicByte` payload
        // pointer in `LiveRxLoan` so neither `Rx::copy_payload_into` nor `Rx::payload` ever
        // calls `sample.payload()`, `sample.header()`, or `sample.user_header()` again.
        let (region_ptr, region_len) = {
            let region: &[AtomicByte] = sample.payload();
            (region.as_ptr(), region.len())
        };
        if region_len != slice_len || region_len < layout.payload_end {
            return Err(UStatusCode::DATA_LOSS);
        }
        let region_base = region_ptr.addr();

        // Checks 6b and 7: verify non-null base, no address overflow, and actual runtime pointer
        // alignment `(region_base + payload_offset) % layout.alignment == 0`.
        UProtocolShmHeader::validate_mapped_address(region_base, layout)
            .map_err(|_| UStatusCode::DATA_LOSS)?;
        let payload_addr = region_base
            .checked_add(layout.payload_offset)
            .ok_or(UStatusCode::DATA_LOSS)?;
        if payload_addr == 0
            || !payload_addr.is_multiple_of(layout.alignment)
            || !payload_addr.is_multiple_of(setup_align)
        {
            return Err(UStatusCode::DATA_LOSS);
        }

        // Post-Check-7 mapped bounds and disjointness check (`strictMapped`):
        // checked `header_base + HEADER_SIZE`, checked `region_base + region_len`, and half-open
        // disjointness between header and byte region.
        UProtocolShmHeader::validate_mapped_bounds_and_disjoint(
            header_base,
            region_base,
            region_len,
        )
        .map_err(|_| UStatusCode::DATA_LOSS)?;

        let mut raw_meta = [0u8; MAX_META];
        let dst_meta = raw_meta
            .get_mut(..layout.metadata_len)
            .ok_or(UStatusCode::DATA_LOSS)?;
        // SAFETY: `layout.metadata_len <= layout.payload_end <= region_len`, so `region_ptr`
        // is valid for `layout.metadata_len` contiguous `AtomicByte` loads while `sample` stays
        // live.
        #[allow(unsafe_code)]
        unsafe {
            atomic_copy_out(region_ptr, dst_meta);
        }

        let mut attrs = UAttributes::<TOKEN_CAP, TRACE_CAP>::empty_raw();
        let Some(meta_slice) = raw_meta.get(..layout.metadata_len) else {
            volatile_zero_bytes(&mut raw_meta);
            return Err(UStatusCode::INTERNAL);
        };
        if self.codec.decode_into(meta_slice, &mut attrs).is_err() {
            attrs.clear();
            volatile_zero_bytes(&mut raw_meta);
            return Err(UStatusCode::DATA_LOSS);
        }

        let payload_present = attrs.encoding().is_some();
        let opt_len = if payload_present {
            Some(layout.payload_len)
        } else if layout.payload_len == 0 {
            None
        } else {
            attrs.clear();
            volatile_zero_bytes(&mut raw_meta);
            return Err(UStatusCode::DATA_LOSS);
        };

        if attrs.validate(payload_present).is_err() {
            attrs.clear();
            volatile_zero_bytes(&mut raw_meta);
            return Err(UStatusCode::DATA_LOSS);
        }

        let route_matches = self.active_route.as_ref().is_some_and(|binding| {
            binding.format == self.codec.wire_format()
                && binding.accepts_attributes(attrs.source(), attrs.sink())
        });
        if !route_matches {
            attrs.clear();
            volatile_zero_bytes(&mut raw_meta);
            return Err(UStatusCode::DATA_LOSS);
        }

        let (payload_ptr, payload_base, payload_extent) = if payload_present {
            let raw_extent = region_len.saturating_sub(layout.payload_offset);
            let Ok(extent_u32) = u32::try_from(raw_extent) else {
                attrs.clear();
                volatile_zero_bytes(&mut raw_meta);
                return Err(UStatusCode::DATA_LOSS);
            };
            if payload_addr.checked_add(raw_extent).is_none() {
                attrs.clear();
                volatile_zero_bytes(&mut raw_meta);
                return Err(UStatusCode::DATA_LOSS);
            }
            // SAFETY: `layout.payload_offset <= layout.payload_end <= region_len <= MAX_LAYOUT_SIZE`
            // and `region_ptr` points to the live SHM byte region pinned by `sample`, so adding
            // `layout.payload_offset` stays in-bounds (or one-past-the-end for an empty payload)
            // with original read provenance intact.
            #[allow(unsafe_code)]
            let ptr = unsafe { region_ptr.add(layout.payload_offset) };
            if ptr.is_null() || ptr.addr() != payload_addr {
                attrs.clear();
                volatile_zero_bytes(&mut raw_meta);
                return Err(UStatusCode::DATA_LOSS);
            }
            (ptr, payload_addr, extent_u32)
        } else {
            (core::ptr::null(), 0usize, 0u32)
        };

        let generation = self.next_loan_gen;
        let evidence = LeaseEvidence {
            payload_base,
            payload_align,
            extent: payload_extent,
            initialized_len,
            generation,
            access_class: setup.loan_access_class(),
        };
        if !evidence.is_valid() {
            attrs.clear();
            volatile_zero_bytes(&mut raw_meta);
            return Err(UStatusCode::DATA_LOSS);
        }

        let frame_meta = match FrameMeta::from_attributes(attrs, opt_len, self.codec.wire_format())
        {
            Ok(fm) => fm,
            Err(_) => {
                volatile_zero_bytes(&mut raw_meta);
                return Err(UStatusCode::DATA_LOSS);
            }
        };

        let loan = LiveRxLoan {
            _sample: sample,
            generation,
            access_class: setup.loan_access_class(),
            meta: frame_meta,
            raw_meta,
            raw_meta_len: layout.metadata_len,
            payload_ptr,
            payload_len: layout.payload_len,
            initialized_len,
            payload_extent,
            payload_align,
            payload_present,
        };
        let Some(entry) = self.loans.get_mut(slot_idx) else {
            return Err(UStatusCode::INTERNAL);
        };
        if entry.is_some() {
            return Err(UStatusCode::INTERNAL);
        }
        *entry = Some(loan);
        self.next_loan_gen = generation.wrapping_add(1);

        Ok(Some(RxLease::issue(self.origin, slot_u32, generation)))
    }

    fn meta(&self, lease: &RxLease) -> Result<FrameMetaRef<'_>, UStatusCode> {
        let loan = self.live_loan(lease)?;
        Ok(loan.meta.as_frame_ref())
    }

    fn metadata_bytes(&self, lease: &RxLease) -> Result<Option<&[u8]>, UStatusCode> {
        let loan = self.live_loan(lease)?;
        loan.raw_meta
            .get(..loan.raw_meta_len)
            .map(Some)
            .ok_or(UStatusCode::INTERNAL)
    }

    fn lease_evidence(&self, lease: &RxLease) -> Result<LeaseEvidence, UStatusCode> {
        let loan = self.live_loan(lease)?;
        Ok(LeaseEvidence {
            payload_base: loan.payload_ptr.addr(),
            payload_align: loan.payload_align,
            extent: loan.payload_extent,
            initialized_len: loan.initialized_len,
            generation: loan.generation,
            access_class: loan.access_class,
        })
    }

    fn payload(&self, lease: &RxLease) -> Result<Option<&[u8]>, UStatusCode> {
        let loan = self.live_loan(lease)?;
        if matches!(loan.access_class, LoanAccessClass::SourceAccess) {
            return Err(UStatusCode::FAILED_PRECONDITION);
        }
        if !loan.payload_present {
            return Ok(None);
        }
        let validated_extent =
            usize::try_from(loan.payload_extent).map_err(|_| UStatusCode::INTERNAL)?;
        if loan.payload_ptr.is_null()
            || loan.payload_len > validated_extent
            || loan.payload_len > MAX_LAYOUT_SIZE
        {
            return Err(UStatusCode::INTERNAL);
        }
        // SAFETY: `loan.access_class` is `LoanAccessClass::Held` (trusted/sealed route with no
        // concurrent writes after handoff), `AtomicByte` is `#[repr(transparent)]` over
        // `AtomicU8` (size 1, align 1, layout-identical to `u8`), `loan.payload_ptr` was validated
        // in `poll` as non-null and aligned within the live SHM chunk pinned by `loan._sample` for
        // at least `loan.payload_len <= validated_extent <= MAX_LAYOUT_SIZE` bytes, and `&self`
        // keeps `loan._sample` alive for the returned zero-copy `&[u8]` slice.
        #[allow(unsafe_code)]
        let slice =
            unsafe { core::slice::from_raw_parts(loan.payload_ptr.cast::<u8>(), loan.payload_len) };
        Ok(Some(slice))
    }

    fn copy_payload_into(
        &self,
        lease: &RxLease,
        dst: &mut [u8],
    ) -> Result<Option<usize>, UStatusCode> {
        let loan = self.live_loan(lease)?;
        if !loan.payload_present {
            return Ok(None);
        }
        let Some(target) = dst.get_mut(..loan.payload_len) else {
            return Err(UStatusCode::RESOURCE_EXHAUSTED);
        };
        if loan.payload_len == 0 {
            return Ok(Some(0));
        }
        let validated_extent =
            usize::try_from(loan.payload_extent).map_err(|_| UStatusCode::INTERNAL)?;
        if loan.payload_ptr.is_null()
            || loan.payload_len > validated_extent
            || loan.payload_len > MAX_LAYOUT_SIZE
        {
            return Err(UStatusCode::INTERNAL);
        }
        match loan.access_class {
            LoanAccessClass::SourceAccess => {
                // Copy strictly from the poll-validated `*const AtomicByte` pointer via byte-wise
                // `AtomicU8::load(Ordering::Relaxed)` + `fence(Ordering::Acquire)`. Forms zero
                // `&[u8]` slices over shared memory and never calls `Sample::payload()`,
                // `Sample::header()`, or `Sample::user_header()`.
                // SAFETY: `loan.payload_ptr` was validated in `poll` to point to at least
                // `loan.payload_len <= validated_extent` readable `AtomicByte` cells within the
                // live SHM chunk pinned by `loan._sample`, and `target` is uniquely borrowed with
                // length `loan.payload_len`.
                #[allow(unsafe_code)]
                unsafe {
                    atomic_copy_out(loan.payload_ptr, target);
                }
            }
            LoanAccessClass::Held => {
                // SAFETY: `loan.access_class` is `LoanAccessClass::Held` (trusted/sealed route
                // with no concurrent writes after handoff), `loan.payload_ptr` was validated in
                // `poll` to point to at least `loan.payload_len <= validated_extent` readable
                // bytes within the live SHM chunk pinned by `loan._sample`, and `target` is
                // uniquely borrowed with length `loan.payload_len`.
                #[allow(unsafe_code)]
                let src = unsafe {
                    core::slice::from_raw_parts(loan.payload_ptr.cast::<u8>(), loan.payload_len)
                };
                target.copy_from_slice(src);
            }
        }
        Ok(Some(loan.payload_len))
    }

    fn release(&mut self, lease: RxLease) -> Result<ReleaseOutcome, LeaseError<RxLease>> {
        if lease.origin() != self.origin {
            return Err(LeaseError::returned(
                UStatusCode::FAILED_PRECONDITION,
                lease,
            ));
        }
        let Ok(idx) = usize::try_from(lease.slot()) else {
            return Err(LeaseError::consumed(UStatusCode::FAILED_PRECONDITION));
        };
        let matches = self
            .loans
            .get(idx)
            .and_then(Option::as_ref)
            .is_some_and(|l| l.generation == lease.generation());
        if !matches {
            return Err(LeaseError::consumed(UStatusCode::FAILED_PRECONDITION));
        }
        let Some(entry) = self.loans.get_mut(idx) else {
            return Err(LeaseError::consumed(UStatusCode::INTERNAL));
        };
        if entry.is_none() {
            return Err(LeaseError::consumed(UStatusCode::INTERNAL));
        }
        *entry = None;
        // Stock `iceoryx2::sample::Sample::drop` relinquishes our read-only shared view without
        // scrubbing shared memory or confirming physical return-queue reclamation.
        Ok(ReleaseOutcome::SharedRelinquished)
    }
}

#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::format;
    use std::string::String;
    use std::time::{SystemTime, UNIX_EPOCH};
    use std::vec;
    use up_core::frame::{AdmissionPath, PayloadSizing};
    use up_core::lease::{CommitExposure, SettledCommitError};
    use up_core::status::{FaultClass, NonZeroStatusCode};
    use up_core::{
        AuthorityName, EncodingId, EntityId, RouteDirection, TopicAddress, UAttributesRef,
        UMessage, UMessageType, UUID,
    };

    const TOP_BIT_ALIGN: usize = 1usize << (usize::BITS - 1);
    const HALF_USIZE_ALIGN: usize = 1usize << (usize::BITS - 2);
    const QUARTER_USIZE_ALIGN: usize = 1usize << (usize::BITS - 3);
    const TEST_UUID: UUID = UUID::from_words(0x0190_e4c3_1a2b_7c3d, 0x8e4f_5a6b_7c8d_9e0f);
    const ALT_UUID: UUID = UUID::from_words(0x0190_e4c3_1a2b_7c3d, 0x8e4f_5a6b_7c8d_9e10);

    type TestPub<const SLOTS: usize, const MAX_META: usize, C = TestAttrsCodec> =
        Iceoryx2ShmPublisher<SLOTS, MAX_META, 64, 128, C>;
    type TestSub<const SLOTS: usize, const MAX_META: usize, C = TestAttrsCodec> =
        Iceoryx2ShmSubscriber<SLOTS, MAX_META, 64, 128, C>;

    fn temp_root(label: &str) -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("/tmp/up-iox2-{label}-{}-{nanos}", std::process::id())
    }

    fn test_topic() -> Result<UUri, String> {
        "/10AB/1/1/8001"
            .parse::<UUri>()
            .map_err(|e| format!("parse topic: {e:?}"))
    }

    /// Test-only binary codec implementing `up_core::WireCodec` over `UAttributes<64, 128>`.
    ///
    /// Canonical encoding uses magic byte `0xA7`; decoding accepts both `0xA7` and `0xA8` so
    /// tests can verify verbatim opaque `encoded_meta` passthrough without re-encoding mutation.
    #[derive(Debug, Clone, Copy)]
    struct TestAttrsCodec {
        format: WireFormatId,
    }

    impl Default for TestAttrsCodec {
        fn default() -> Self {
            Self {
                format: WireFormatId(1),
            }
        }
    }

    fn encode_uuri_into(uri: &UUri, out: &mut [u8], cursor: &mut usize) -> Result<(), UStatusCode> {
        let auth = uri.authority_bytes();
        let auth_len = u8::try_from(auth.len()).map_err(|_| UStatusCode::OUT_OF_RANGE)?;
        let need = 1usize
            .checked_add(auth.len())
            .and_then(|n| n.checked_add(7))
            .ok_or(UStatusCode::OUT_OF_RANGE)?;
        let end = cursor
            .checked_add(need)
            .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
        if end > out.len() {
            return Err(UStatusCode::RESOURCE_EXHAUSTED);
        }
        if let Some(slot) = out.get_mut(*cursor) {
            *slot = auth_len;
        }
        *cursor = cursor.wrapping_add(1);
        if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(auth.len())) {
            dst.copy_from_slice(auth);
        }
        *cursor = cursor.wrapping_add(auth.len());
        if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(2)) {
            dst.copy_from_slice(&uri.uentity_type_id().to_le_bytes());
        }
        *cursor = cursor.wrapping_add(2);
        if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(2)) {
            dst.copy_from_slice(&uri.uentity_instance_id().to_le_bytes());
        }
        *cursor = cursor.wrapping_add(2);
        if let Some(slot) = out.get_mut(*cursor) {
            *slot = uri.uentity_major_version();
        }
        *cursor = cursor.wrapping_add(1);
        if let Some(dst) = out.get_mut(*cursor..cursor.wrapping_add(2)) {
            dst.copy_from_slice(&uri.resource_id().to_le_bytes());
        }
        *cursor = cursor.wrapping_add(2);
        Ok(())
    }

    fn decode_uuri_from(bytes: &[u8], cursor: &mut usize) -> Result<UUri, UStatusCode> {
        let auth_len = usize::from(*bytes.get(*cursor).ok_or(UStatusCode::INVALID_ARGUMENT)?);
        *cursor = cursor.wrapping_add(1);
        let auth_end = cursor
            .checked_add(auth_len)
            .ok_or(UStatusCode::INVALID_ARGUMENT)?;
        let auth_bytes = bytes
            .get(*cursor..auth_end)
            .ok_or(UStatusCode::INVALID_ARGUMENT)?;
        *cursor = auth_end;
        let auth = if auth_bytes == b"*" {
            AuthorityName::wildcard()
        } else {
            AuthorityName::from_valid_bytes(auth_bytes)
                .map_err(|_| UStatusCode::INVALID_ARGUMENT)?
        };
        let tail_end = cursor.checked_add(7).ok_or(UStatusCode::INVALID_ARGUMENT)?;
        let tail = bytes
            .get(*cursor..tail_end)
            .ok_or(UStatusCode::INVALID_ARGUMENT)?;
        *cursor = tail_end;
        let type_id = u16::from_le_bytes(
            tail.get(0..2)
                .and_then(|s| s.try_into().ok())
                .ok_or(UStatusCode::INVALID_ARGUMENT)?,
        );
        let inst_id = u16::from_le_bytes(
            tail.get(2..4)
                .and_then(|s| s.try_into().ok())
                .ok_or(UStatusCode::INVALID_ARGUMENT)?,
        );
        let major = *tail.get(4).ok_or(UStatusCode::INVALID_ARGUMENT)?;
        let res_id = u16::from_le_bytes(
            tail.get(5..7)
                .and_then(|s| s.try_into().ok())
                .ok_or(UStatusCode::INVALID_ARGUMENT)?,
        );
        UUri::new(auth, EntityId::from_parts(type_id, inst_id), major, res_id)
            .map_err(|_| UStatusCode::INVALID_ARGUMENT)
    }

    impl WireCodec for TestAttrsCodec {
        type Message = UAttributes<64, 128>;

        fn wire_format(&self) -> WireFormatId {
            self.format
        }

        fn encode(&self, msg: &Self::Message, out: &mut [u8]) -> Result<usize, UStatusCode> {
            let kind_byte: u8 = match msg.kind() {
                None => 0,
                Some(UMessageType::Publish) => 1,
                Some(UMessageType::Request) => 2,
                Some(UMessageType::Response) => 3,
                Some(UMessageType::Notification) => 4,
            };
            let mut flags = 0u8;
            if msg.id().is_some() {
                flags |= 0x01;
            }
            if msg.source().is_some() {
                flags |= 0x02;
            }
            if msg.sink().is_some() {
                flags |= 0x04;
            }
            if msg.encoding().is_some() {
                flags |= 0x08;
            }
            if msg.token().is_some() {
                flags |= 0x10;
            }

            if out.len() < 11 {
                return Err(UStatusCode::RESOURCE_EXHAUSTED);
            }
            if let Some(hdr) = out.get_mut(0..3) {
                hdr.copy_from_slice(&[0xA7, kind_byte, flags]);
            }
            if let Some(dst) = out.get_mut(3..7) {
                dst.copy_from_slice(&msg.priority().to_le_bytes());
            }
            if let Some(dst) = out.get_mut(7..11) {
                dst.copy_from_slice(&msg.ttl().to_le_bytes());
            }
            let mut cursor = 11usize;

            if let Some(id) = msg.id() {
                let end = cursor
                    .checked_add(16)
                    .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
                let dst = out
                    .get_mut(cursor..end)
                    .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
                dst.copy_from_slice(id.as_bytes());
                cursor = end;
            }
            if let Some(src) = msg.source() {
                encode_uuri_into(src, out, &mut cursor)?;
            }
            if let Some(sink) = msg.sink() {
                encode_uuri_into(sink, out, &mut cursor)?;
            }
            if let Some(enc) = msg.encoding() {
                let end = cursor
                    .checked_add(2)
                    .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
                let dst = out
                    .get_mut(cursor..end)
                    .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
                dst.copy_from_slice(&enc.0.to_le_bytes());
                cursor = end;
            }
            if let Some(tok) = msg.token() {
                let tok_len = u8::try_from(tok.len()).map_err(|_| UStatusCode::OUT_OF_RANGE)?;
                let end = cursor
                    .checked_add(1)
                    .and_then(|n| n.checked_add(tok.len()))
                    .ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
                if end > out.len() {
                    return Err(UStatusCode::RESOURCE_EXHAUSTED);
                }
                if let Some(slot) = out.get_mut(cursor) {
                    *slot = tok_len;
                }
                cursor = cursor.wrapping_add(1);
                if let Some(dst) = out.get_mut(cursor..end) {
                    dst.copy_from_slice(tok);
                }
                cursor = end;
            }
            Ok(cursor)
        }

        fn decode_into(&self, bytes: &[u8], out: &mut Self::Message) -> Result<(), UStatusCode> {
            out.clear();
            let magic = *bytes.first().ok_or(UStatusCode::INVALID_ARGUMENT)?;
            if magic != 0xA7 && magic != 0xA8 {
                return Err(UStatusCode::INVALID_ARGUMENT);
            }
            let kind = match *bytes.get(1).ok_or(UStatusCode::INVALID_ARGUMENT)? {
                0 => None,
                1 => Some(UMessageType::Publish),
                2 => Some(UMessageType::Request),
                3 => Some(UMessageType::Response),
                4 => Some(UMessageType::Notification),
                _ => return Err(UStatusCode::INVALID_ARGUMENT),
            };
            let flags = *bytes.get(2).ok_or(UStatusCode::INVALID_ARGUMENT)?;
            if (flags & !0x1F) != 0 {
                return Err(UStatusCode::INVALID_ARGUMENT);
            }
            let priority = i32::from_le_bytes(
                bytes
                    .get(3..7)
                    .and_then(|s| s.try_into().ok())
                    .ok_or(UStatusCode::INVALID_ARGUMENT)?,
            );
            let ttl = u32::from_le_bytes(
                bytes
                    .get(7..11)
                    .and_then(|s| s.try_into().ok())
                    .ok_or(UStatusCode::INVALID_ARGUMENT)?,
            );
            let mut cursor = 11usize;

            let id = if (flags & 0x01) != 0 {
                let end = cursor
                    .checked_add(16)
                    .ok_or(UStatusCode::INVALID_ARGUMENT)?;
                let raw: [u8; 16] = bytes
                    .get(cursor..end)
                    .and_then(|s| s.try_into().ok())
                    .ok_or(UStatusCode::INVALID_ARGUMENT)?;
                cursor = end;
                Some(UUID::from_u128(u128::from_be_bytes(raw)))
            } else {
                None
            };
            let source = if (flags & 0x02) != 0 {
                Some(decode_uuri_from(bytes, &mut cursor)?)
            } else {
                None
            };
            let sink = if (flags & 0x04) != 0 {
                Some(decode_uuri_from(bytes, &mut cursor)?)
            } else {
                None
            };
            let encoding = if (flags & 0x08) != 0 {
                let end = cursor.checked_add(2).ok_or(UStatusCode::INVALID_ARGUMENT)?;
                let raw: [u8; 2] = bytes
                    .get(cursor..end)
                    .and_then(|s| s.try_into().ok())
                    .ok_or(UStatusCode::INVALID_ARGUMENT)?;
                cursor = end;
                Some(EncodingId(u16::from_le_bytes(raw)))
            } else {
                None
            };
            let token = if (flags & 0x10) != 0 {
                let len = usize::from(*bytes.get(cursor).ok_or(UStatusCode::INVALID_ARGUMENT)?);
                cursor = cursor.wrapping_add(1);
                let end = cursor
                    .checked_add(len)
                    .ok_or(UStatusCode::INVALID_ARGUMENT)?;
                let slice = bytes
                    .get(cursor..end)
                    .ok_or(UStatusCode::INVALID_ARGUMENT)?;
                cursor = end;
                Some(slice)
            } else {
                None
            };

            if cursor != bytes.len() {
                return Err(UStatusCode::INVALID_ARGUMENT);
            }

            let view = UAttributesRef {
                kind,
                id,
                source: source.as_ref(),
                sink: sink.as_ref(),
                priority,
                ttl,
                permission_level: None,
                token,
                request_id: None,
                commstatus: None,
                traceparent: None,
                encoding,
            };
            out.copy_from_raw_ref(&view)
                .map_err(|_| UStatusCode::RESOURCE_EXHAUSTED)
        }
    }

    /// Compact 5-byte test codec bound to one fixed publish topic so tests can exercise the exact
    /// 5-byte metadata / 16-byte aligned gap (`M=5, P=6, A=16`, ceiling `26`) layout through
    /// `up_core::Tx` and `up_core::Rx`.
    #[derive(Debug, Clone)]
    struct CompactFiveByteCodec {
        topic: UUri,
    }

    impl WireCodec for CompactFiveByteCodec {
        type Message = UAttributes<64, 128>;

        fn wire_format(&self) -> WireFormatId {
            WireFormatId(1)
        }

        fn encode(&self, msg: &Self::Message, out: &mut [u8]) -> Result<usize, UStatusCode> {
            let dst = out.get_mut(..5).ok_or(UStatusCode::RESOURCE_EXHAUSTED)?;
            let has_enc = u8::from(msg.encoding().is_some());
            let enc_lo = msg
                .encoding()
                .map(|e| u8::try_from(e.0 & 0xFF).unwrap_or(0))
                .unwrap_or(0);
            dst.copy_from_slice(&[0x4D, 0x45, 0x54, has_enc, enc_lo]);
            Ok(5)
        }

        fn decode_into(&self, bytes: &[u8], out: &mut Self::Message) -> Result<(), UStatusCode> {
            out.clear();
            let raw: &[u8; 5] = bytes
                .try_into()
                .map_err(|_| UStatusCode::INVALID_ARGUMENT)?;
            if raw.get(..3) != Some(&[0x4D, 0x45, 0x54][..]) {
                return Err(UStatusCode::INVALID_ARGUMENT);
            }
            let has_enc = *raw.get(3).ok_or(UStatusCode::INVALID_ARGUMENT)?;
            let enc_lo = *raw.get(4).ok_or(UStatusCode::INVALID_ARGUMENT)?;
            let encoding = match has_enc {
                0 => None,
                1 => Some(EncodingId(u16::from(enc_lo))),
                _ => return Err(UStatusCode::INVALID_ARGUMENT),
            };
            let view = UAttributesRef {
                kind: Some(UMessageType::Publish),
                id: Some(TEST_UUID),
                source: Some(&self.topic),
                sink: None,
                priority: 0,
                ttl: 0,
                permission_level: None,
                token: None,
                request_id: None,
                commstatus: None,
                traceparent: None,
                encoding,
            };
            out.copy_from_raw_ref(&view)
                .map_err(|_| UStatusCode::RESOURCE_EXHAUSTED)
        }
    }

    fn encode_test_meta(header: &UAttributesRef<'_>) -> Result<vec::Vec<u8>, String> {
        let mut owned = UAttributes::<64, 128>::empty_raw();
        owned
            .copy_from_raw_ref(header)
            .map_err(|e| format!("copy_from_raw_ref: {e:?}"))?;
        let mut buf = [0u8; 128];
        let len = TestAttrsCodec::default()
            .encode(&owned, &mut buf)
            .map_err(|e| format!("encode test meta: {e}"))?;
        Ok(buf.get(..len).unwrap_or(&[]).to_vec())
    }

    struct RoundtripExpect<'a> {
        encoded_meta: &'a [u8],
        payload: &'a [u8],
        access: LoanAccessClass,
        drain_profile: DrainProfile,
        release: ReleaseOutcome,
    }

    /// Generic caller forwarding one frame from an ingress `R: Rx` into an egress `T: Tx`
    /// across `Held` and `SourceAccess` routes, verifying encoded metadata passthrough,
    /// `payload()` refusal on `SourceAccess`, `copy_payload_into()`, `LeaseEvidence`,
    /// finite drain profile, honest `ReleaseOutcome`, and never-skip-release / never-downgrade
    /// exposure discipline.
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
            Err(status) => {
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(status));
            }
        };
        assert_eq!(raw_meta, Some(expect.encoded_meta));

        let meta = match ingress.meta(&lease) {
            Ok(meta) => meta,
            Err(status) => {
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(status));
            }
        };
        let expected_len = match u32::try_from(expect.payload.len()) {
            Ok(len) => len,
            Err(_) => {
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(UStatusCode::OUT_OF_RANGE));
            }
        };
        assert_eq!(meta.payload_len(), Some(expected_len));

        let evidence = match ingress.lease_evidence(&lease) {
            Ok(ev) => ev,
            Err(status) => {
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(status));
            }
        };
        assert!(evidence.is_valid());
        assert_ne!(evidence.payload_base, 0);
        let align_usize = usize::try_from(evidence.payload_align).unwrap_or(1);
        assert!(align_usize.is_power_of_two());
        assert!(evidence.payload_base.is_multiple_of(align_usize));
        assert_eq!(evidence.access_class, expect.access);
        assert_eq!(evidence.initialized_len, expected_len);
        assert!(evidence.extent >= expected_len);
        assert_eq!(evidence.generation, lease.generation());

        // Direct `&[u8]` borrow must succeed on Held and MUST refuse on SourceAccess.
        match expect.access {
            LoanAccessClass::Held => {
                let borrowed = match ingress.payload(&lease) {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) => {
                        let _ = ingress.release(lease);
                        return Err(SettledCommitError::not_exposed(UStatusCode::DATA_LOSS));
                    }
                    Err(status) => {
                        let _ = ingress.release(lease);
                        return Err(SettledCommitError::not_exposed(status));
                    }
                };
                assert_eq!(borrowed, expect.payload);
                assert_eq!(evidence.payload_base, borrowed.as_ptr().addr());
                match ingress.message(&lease) {
                    Ok(msg) => assert_eq!(msg.payload(), Some(expect.payload)),
                    Err(status) => {
                        let _ = ingress.release(lease);
                        return Err(SettledCommitError::not_exposed(status));
                    }
                }
            }
            LoanAccessClass::SourceAccess => {
                assert_eq!(
                    ingress.payload(&lease),
                    Err(UStatusCode::FAILED_PRECONDITION)
                );
                assert_eq!(
                    ingress.message(&lease),
                    Err(UStatusCode::FAILED_PRECONDITION)
                );
            }
        }

        // Undersized destination buffer fails closed without modifying destination bytes.
        if !expect.payload.is_empty() {
            let mut tiny = vec![0xA5u8; expect.payload.len().saturating_sub(1)];
            assert_eq!(
                ingress.copy_payload_into(&lease, &mut tiny),
                Err(UStatusCode::RESOURCE_EXHAUSTED)
            );
            assert!(tiny.iter().all(|&b| b == 0xA5));
        }

        // Forward opaque metadata + copied payload into egress Tx slot.
        let reservation = match egress.reserve(egress_route, &meta, raw_meta) {
            Ok(res) => res,
            Err(status) => {
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(status));
            }
        };
        let copied_len = match egress.slot_mut(&reservation) {
            Ok(slot) => match ingress.copy_payload_into(&lease, slot) {
                Ok(Some(len)) => len,
                Ok(None) => {
                    let _ = egress.abort(reservation);
                    let _ = ingress.release(lease);
                    return Err(SettledCommitError::not_exposed(UStatusCode::DATA_LOSS));
                }
                Err(status) => {
                    let _ = egress.abort(reservation);
                    let _ = ingress.release(lease);
                    return Err(SettledCommitError::not_exposed(status));
                }
            },
            Err(status) => {
                let _ = egress.abort(reservation);
                let _ = ingress.release(lease);
                return Err(SettledCommitError::not_exposed(status));
            }
        };
        assert_eq!(copied_len, expect.payload.len());
        let written = match u32::try_from(copied_len) {
            Ok(len) => len,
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

        // Post-send cleanup failure MUST NEVER downgrade exposure to `NotExposed`.
        let outcome = ingress
            .release(lease)
            .map_err(|e| SettledCommitError::uncertain(e.status()))?;
        assert_eq!(outcome, expect.release);
        Ok(())
    }

    #[test]
    fn route_limits_validation_rejects_bad_configs() {
        let zero_align = RouteLimits {
            max_metadata_len: 32,
            max_payload_len: 96,
            payload_alignment: 0,
        };
        assert!(matches!(
            zero_align.validate(),
            Err(TransportError::InvalidConfig(_))
        ));

        let bad_align = RouteLimits {
            max_metadata_len: 32,
            max_payload_len: 96,
            payload_alignment: 3,
        };
        assert!(matches!(
            bad_align.validate(),
            Err(TransportError::InvalidConfig(_))
        ));

        let zero_meta = RouteLimits {
            max_metadata_len: 0,
            max_payload_len: 16,
            payload_alignment: 1,
        };
        assert_eq!(zero_meta.max_frame_bytes_checked(), None);
        assert!(matches!(
            zero_meta.validate(),
            Err(TransportError::InvalidConfig(_))
        ));

        let empty_name = ShmServiceConfig::new("", 32, 96);
        assert!(matches!(
            empty_name.validate(),
            Err(TransportError::InvalidConfig(_))
        ));

        // Default serialized route uses payload_alignment = 1 (`M + P + 1 - 1 = M + P`).
        let default_cfg = ShmServiceConfig::new("uprotocol/v0/default", 51, 96);
        assert_eq!(default_cfg.limits.payload_alignment, 1);
        assert_eq!(default_cfg.limits.max_frame_bytes_checked(), Some(147));

        // Aligned routes enforce the Lean `profileLimits` enclosing ceiling `M + P + A - 1`.
        let aligned_cfg =
            ShmServiceConfig::new("uprotocol/v0/aligned", 5, 6).with_payload_alignment(16);
        assert_eq!(aligned_cfg.limits.max_frame_bytes_checked(), Some(26));

        let larger_aligned_cfg =
            ShmServiceConfig::new("uprotocol/v0/aligned64", 64, 256).with_payload_alignment(16);
        assert_eq!(
            larger_aligned_cfg.limits.max_frame_bytes_checked(),
            Some(335)
        );

        let at_object_max = RouteLimits {
            max_metadata_len: MAX_LAYOUT_SIZE,
            max_payload_len: 0,
            payload_alignment: 1,
        };
        assert_eq!(
            at_object_max.max_frame_bytes_checked(),
            Some(MAX_LAYOUT_SIZE)
        );
        let over_object_max_align = RouteLimits {
            max_metadata_len: MAX_LAYOUT_SIZE,
            max_payload_len: 0,
            payload_alignment: 2,
        };
        assert_eq!(over_object_max_align.max_frame_bytes_checked(), None);
        let over_object_max_meta = RouteLimits {
            max_metadata_len: MAX_LAYOUT_SIZE.saturating_add(1),
            max_payload_len: 0,
            payload_alignment: 1,
        };
        assert_eq!(over_object_max_meta.max_frame_bytes_checked(), None);
        let over_object_max_payload = RouteLimits {
            max_metadata_len: 1,
            max_payload_len: MAX_LAYOUT_SIZE,
            payload_alignment: 1,
        };
        assert_eq!(over_object_max_payload.max_frame_bytes_checked(), None);
    }

    #[test]
    fn overflowing_requested_alignments_and_payload_limits_are_rejected_live() {
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(HALF_USIZE_ALIGN, 1usize << 62);
            assert_eq!(TOP_BIT_ALIGN, 1usize << 63);
            assert_eq!(QUARTER_USIZE_ALIGN, 1usize << 61);
        }

        let root = temp_root("reject-req");
        let codec = TestAttrsCodec::default();

        // Oversized alignment (`1usize << 62`) overflows chunk layout bounds and must be rejected.
        let cfg_half = ShmServiceConfig::new("uprotocol/v0/reject/half", 1, 0)
            .with_root_path(&root)
            .with_payload_alignment(HALF_USIZE_ALIGN);
        assert!(matches!(
            cfg_half.limits.validate(),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            TestPub::<2, 64>::open_or_create(&cfg_half, codec, TransportOrigin(1)),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            TestSub::<2, 64>::open_or_create(&cfg_half, codec, TransportOrigin(2)),
            Err(TransportError::InvalidConfig(_))
        ));

        let cfg_top = ShmServiceConfig::new("uprotocol/v0/reject/top", 1, 0)
            .with_root_path(&root)
            .with_payload_alignment(TOP_BIT_ALIGN);
        assert!(matches!(
            TestPub::<2, 64>::open_or_create(&cfg_top, codec, TransportOrigin(1)),
            Err(TransportError::InvalidConfig(_))
        ));

        let single_chunk_huge = 1usize << (usize::BITS - 4);
        let cfg_segment_overflow =
            ShmServiceConfig::new("uprotocol/v0/reject/segment", 1, single_chunk_huge)
                .with_root_path(&root);
        assert!(cfg_segment_overflow.limits.validate().is_ok());
        assert!(matches!(
            TestPub::<2, 64>::open_or_create(&cfg_segment_overflow, codec, TransportOrigin(1)),
            Err(TransportError::InvalidConfig(_))
        ));

        for bad_align in [0usize, 3, 6, 12, usize::MAX] {
            let cfg_bad = ShmServiceConfig::new("uprotocol/v0/reject/nonpow2", 1, 16)
                .with_root_path(&root)
                .with_payload_alignment(bad_align);
            assert!(matches!(
                TestPub::<2, 64>::open_or_create(&cfg_bad, codec, TransportOrigin(1)),
                Err(TransportError::InvalidConfig(_))
            ));
        }

        for huge_payload in [
            MAX_LAYOUT_SIZE,
            MAX_LAYOUT_SIZE.saturating_sub(64),
            usize::MAX,
        ] {
            let cfg_huge =
                ShmServiceConfig::new("uprotocol/v0/reject/huge-payload", 1, huge_payload)
                    .with_root_path(&root);
            assert!(matches!(
                TestPub::<2, 64>::open_or_create(&cfg_huge, codec, TransportOrigin(1)),
                Err(TransportError::InvalidConfig(_))
            ));
        }

        #[cfg(target_pointer_width = "64")]
        {
            let max_u32 = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
            let cfg_u32_huge = ShmServiceConfig::new("uprotocol/v0/reject/u32-align", 1, max_u32)
                .with_root_path(&root)
                .with_payload_alignment(1usize << 31);
            assert!(cfg_u32_huge.limits.max_frame_bytes_checked().is_some());
            assert!(matches!(
                TestPub::<2, 64>::open_or_create(&cfg_u32_huge, codec, TransportOrigin(1)),
                Err(TransportError::InvalidConfig(_))
            ));
        }

        // Zero SLOTS / MAX_META / undersized MAX_META rejected cleanly.
        let small_cfg =
            ShmServiceConfig::new("uprotocol/v0/reject/cap", 64, 64).with_root_path(&root);
        assert!(matches!(
            TestPub::<0, 64>::open_or_create(&small_cfg, codec, TransportOrigin(1)),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            TestPub::<2, 32>::open_or_create(&small_cfg, codec, TransportOrigin(1)),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            TestSub::<0, 64>::open_or_create(&small_cfg, codec, TransportOrigin(2)),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            TestSub::<2, 32>::open_or_create(&small_cfg, codec, TransportOrigin(2)),
            Err(TransportError::InvalidConfig(_))
        ));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn effective_chunk_and_segment_layout_helpers_enforce_bounds() -> Result<(), TransportError> {
        let valid_spec = ChunkLayoutSpec::for_requested(8);
        let layout = validate_chunk_layout(&valid_spec, 128)?;
        let expected_headers = checked_align_up(
            checked_align_up(valid_spec.header_size, valid_spec.user_header_align)
                .ok_or(TransportError::InvalidConfig("overflow"))?
                .checked_add(valid_spec.user_header_size)
                .ok_or(TransportError::InvalidConfig("overflow"))?,
            valid_spec.payload_align,
        )
        .ok_or(TransportError::InvalidConfig("overflow"))?;
        let expected_size = expected_headers
            .checked_add(8usize.saturating_mul(128))
            .ok_or(TransportError::InvalidConfig("overflow"))?;
        let expected_align = valid_spec
            .header_align
            .max(valid_spec.user_header_align)
            .max(8);
        assert_eq!(layout.align(), expected_align);
        assert_eq!(
            layout.size(),
            checked_align_up(expected_size, expected_align)
                .ok_or(TransportError::InvalidConfig("overflow"))?
        );

        let align1_spec = ChunkLayoutSpec::for_requested(1);
        assert!(matches!(
            validate_chunk_layout(&align1_spec, MAX_LAYOUT_SIZE),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            validate_chunk_layout(&align1_spec, MAX_LAYOUT_SIZE.saturating_sub(16)),
            Err(TransportError::InvalidConfig(_))
        ));

        let oversized_payload_align = ChunkLayoutSpec {
            payload_align: HALF_USIZE_ALIGN,
            ..valid_spec
        };
        assert!(matches!(
            validate_chunk_layout(&oversized_payload_align, 1),
            Err(TransportError::InvalidConfig(_))
        ));

        let oversized_user_hdr_align = ChunkLayoutSpec {
            user_header_align: HALF_USIZE_ALIGN,
            ..valid_spec
        };
        assert!(matches!(
            validate_chunk_layout(&oversized_user_hdr_align, 1),
            Err(TransportError::InvalidConfig(_))
        ));

        let top_bit_zero_elems = ChunkLayoutSpec {
            payload_align: TOP_BIT_ALIGN,
            ..valid_spec
        };
        assert!(matches!(
            validate_chunk_layout(&top_bit_zero_elems, 0),
            Err(TransportError::InvalidConfig(_))
        ));

        for bad_spec in [
            ChunkLayoutSpec {
                header_align: 0,
                ..valid_spec
            },
            ChunkLayoutSpec {
                user_header_align: 3,
                ..valid_spec
            },
            ChunkLayoutSpec {
                payload_align: 0,
                ..valid_spec
            },
            ChunkLayoutSpec {
                header_size: 0,
                user_header_size: 0,
                payload_elem_size: 0,
                ..valid_spec
            },
        ] {
            assert!(matches!(
                validate_chunk_layout(&bad_spec, 1),
                Err(TransportError::InvalidConfig(_))
            ));
        }

        assert!(validate_static_segment_layout(layout, 8, 16, 4, 0, 4).is_ok());
        assert!(matches!(
            validate_static_segment_layout(layout, usize::MAX, 16, 4, 0, 4),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            validate_static_segment_layout(layout, 1, MAX_POOL_BUCKETS, 1, 0, 1),
            Err(TransportError::InvalidConfig(_))
        ));

        let quarter_chunk =
            validate_chunk_layout(&ChunkLayoutSpec::for_requested(QUARTER_USIZE_ALIGN), 1)?;
        assert!(matches!(
            validate_static_segment_layout(quarter_chunk, 1, 1, 1, 0, 1),
            Err(TransportError::InvalidConfig(_))
        ));

        Ok(())
    }

    #[test]
    fn existing_service_with_oversized_alignment_is_rejected_before_publisher_create(
    ) -> Result<(), String> {
        let root = temp_root("existing-eff-align");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;

        let result = (|| -> Result<(), String> {
            let mut iox_config = Config::default();
            let root_path =
                Path::new(root.as_bytes()).map_err(|_| String::from("bad root path"))?;
            iox_config.global.set_root_path(&root_path);
            let raw_node = NodeBuilder::new()
                .config(&iox_config)
                .signal_handling_mode(SignalHandlingMode::Disabled)
                .create::<ipc::Service>()
                .map_err(|_| String::from("raw node create"))?;

            let svc_half_name = "uprotocol/v0/unit/existing_half_align";
            let raw_half_name =
                ServiceName::new(svc_half_name).map_err(|_| String::from("svc name"))?;
            let raw_half_align =
                Alignment::new(HALF_USIZE_ALIGN).ok_or_else(|| String::from("half align"))?;
            let _existing_half_service = raw_node
                .service_builder(&raw_half_name)
                .publish_subscribe::<[u8]>()
                .user_header::<WireShmHeader>()
                .payload_alignment(raw_half_align)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| String::from("create half svc"))?;

            let caller_half_cfg = ShmServiceConfig::new(svc_half_name, 1, 0).with_root_path(&root);
            assert!(matches!(
                TestPub::<2, 64>::open_or_create(&caller_half_cfg, codec, TransportOrigin(1)),
                Err(TransportError::InvalidConfig(_))
            ));
            assert!(matches!(
                TestSub::<2, 64>::open_or_create(&caller_half_cfg, codec, TransportOrigin(2)),
                Err(TransportError::InvalidConfig(_))
            ));

            let svc_quarter_name = "uprotocol/v0/unit/existing_quarter_align";
            let raw_quarter_name =
                ServiceName::new(svc_quarter_name).map_err(|_| String::from("svc name"))?;
            let raw_quarter_align =
                Alignment::new(QUARTER_USIZE_ALIGN).ok_or_else(|| String::from("quarter align"))?;
            let _existing_quarter_service = raw_node
                .service_builder(&raw_quarter_name)
                .publish_subscribe::<[u8]>()
                .user_header::<WireShmHeader>()
                .payload_alignment(raw_quarter_align)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| String::from("create quarter svc"))?;

            let caller_quarter_cfg =
                ShmServiceConfig::new(svc_quarter_name, 1, 0).with_root_path(&root);
            assert!(open_service::<u8, WireShmHeader>(&caller_quarter_cfg).is_ok());
            assert!(matches!(
                TestPub::<2, 64>::open_or_create(&caller_quarter_cfg, codec, TransportOrigin(1)),
                Err(TransportError::InvalidConfig(_))
            ));

            // Pre-existing service with larger valid 64-byte alignment succeeds through Tx/Rx.
            let svc_valid_name = "uprotocol/v0/unit/existing_align64";
            let raw_valid_name =
                ServiceName::new(svc_valid_name).map_err(|_| String::from("svc name"))?;
            let raw_valid_align = Alignment::new(64).ok_or_else(|| String::from("align 64"))?;
            let _existing_valid_service = raw_node
                .service_builder(&raw_valid_name)
                .publish_subscribe::<[u8]>()
                .user_header::<WireShmHeader>()
                .payload_alignment(raw_valid_align)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| String::from("create align64 svc"))?;

            let caller_valid_cfg =
                ShmServiceConfig::new(svc_valid_name, 64, 64).with_root_path(&root);
            let mut sub =
                TestSub::<2, 64>::open_or_create(&caller_valid_cfg, codec, TransportOrigin(10))
                    .map_err(|e| format!("sub open: {e}"))?;
            let mut pub_port =
                TestPub::<2, 64>::open_or_create(&caller_valid_cfg, codec, TransportOrigin(11))
                    .map_err(|e| format!("pub open: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub update: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub update: {e}"))?;

            let spec = RouteSpec::new(&topic, None, WireFormatId(1));
            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx_route = pub_port
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare_rx: {e}"))?;

            let msg = UMessage::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic addr: {e:?}"))?,
            )
            .map_err(|e| format!("msg: {e}"))?
            .with_payload(EncodingId(1), b"payload");
            pub_port
                .send(tx_route, &msg, WireFormatId(1))
                .map_err(|e| format!("send: {e}"))?;

            let mark = sub.drain_mark();
            let lease = sub
                .poll(rx_route, mark)
                .map_err(|e| format!("poll: {e}"))?
                .ok_or_else(|| String::from("missing frame"))?;
            assert_eq!(sub.payload(&lease), Ok(Some(&b"payload"[..])));
            assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn generic_roundtrip_covers_held_and_source_access_over_live_shm() -> Result<(), String> {
        let root = temp_root("generic-rt");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let held_cfg = ShmServiceConfig::new("uprotocol/v0/unit/generic_held", 128, 256)
                .with_root_path(&root)
                .with_payload_alignment(16)
                .with_subscriber_max_buffer_size(4)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);
            let src_cfg = ShmServiceConfig::new("uprotocol/v0/unit/generic_source", 128, 256)
                .with_root_path(&root)
                .with_payload_alignment(16)
                .with_subscriber_max_buffer_size(4)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);
            let egress_cfg = ShmServiceConfig::new("uprotocol/v0/unit/generic_egress", 128, 256)
                .with_root_path(&root)
                .with_payload_alignment(16)
                .with_subscriber_max_buffer_size(4)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);

            let mut held_rx =
                TestSub::<4, 128>::open_or_create(&held_cfg, codec, TransportOrigin(101))
                    .map_err(|e| format!("held_rx: {e}"))?;
            let mut held_tx =
                TestPub::<4, 128>::open_or_create(&held_cfg, codec, TransportOrigin(102))
                    .map_err(|e| format!("held_tx: {e}"))?;

            let mut src_rx =
                TestSub::<4, 128>::open_or_create(&src_cfg, codec, TransportOrigin(103))
                    .map_err(|e| format!("src_rx: {e}"))?;
            let mut src_tx =
                TestPub::<4, 128>::open_or_create(&src_cfg, codec, TransportOrigin(104))
                    .map_err(|e| format!("src_tx: {e}"))?;

            let mut eg_rx =
                TestSub::<4, 128>::open_or_create(&egress_cfg, codec, TransportOrigin(105))
                    .map_err(|e| format!("eg_rx: {e}"))?;
            let mut eg_tx =
                TestPub::<4, 128>::open_or_create(&egress_cfg, codec, TransportOrigin(106))
                    .map_err(|e| format!("eg_tx: {e}"))?;

            for p in [&held_tx, &src_tx, &eg_tx] {
                p.update_connections()
                    .map_err(|e| format!("pub connect: {e}"))?;
            }
            for s in [&held_rx, &src_rx, &eg_rx] {
                s.update_connections()
                    .map_err(|e| format!("sub connect: {e}"))?;
            }

            let held_tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                16,
                256,
            )
            .map_err(|e| format!("setup: {e}"))?
            .with_max_metadata_len(128);
            let held_rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                16,
                256,
            )
            .map_err(|e| format!("setup: {e}"))?
            .with_max_metadata_len(128);
            let src_rx_setup = RouteSetup::new(
                AdmissionPath::SnapshotUntrustedWriter,
                RouteDirection::ReceiveOnly,
                16,
                256,
            )
            .map_err(|e| format!("setup: {e}"))?
            .with_max_metadata_len(128);

            let held_tx_route = held_tx
                .prepare_tx(spec, held_tx_setup)
                .map_err(|e| format!("held prepare_tx: {e}"))?;
            let held_rx_route = held_rx
                .prepare_rx(spec, held_rx_setup)
                .map_err(|e| format!("held prepare_rx: {e}"))?;
            let src_tx_route = src_tx
                .prepare_tx(spec, held_tx_setup)
                .map_err(|e| format!("src prepare_tx: {e}"))?;
            let src_rx_route = src_rx
                .prepare_rx(spec, src_rx_setup)
                .map_err(|e| format!("src prepare_rx: {e}"))?;
            let eg_tx_route = eg_tx
                .prepare_tx(spec, held_tx_setup)
                .map_err(|e| format!("eg prepare_tx: {e}"))?;
            let eg_rx_route = eg_rx
                .prepare_rx(spec, held_rx_setup)
                .map_err(|e| format!("eg prepare_rx: {e}"))?;

            // Build non-canonical opaque encoded metadata (magic 0xA8 instead of canonical 0xA7)
            // to prove verbatim passthrough without re-encoding mutation.
            let header = UAttributesRef::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("header: {e}"))?
            .with_encoding(EncodingId(1));
            let mut opaque_meta = encode_test_meta(&header)?;
            if let Some(first) = opaque_meta.first_mut() {
                *first = 0xA8;
            }
            let payload = b"iceoryx2-zero-copy-payload-bytes";
            let meta_ref = FrameMetaRef::for_len(&header, Some(payload.len()), WireFormatId(1))
                .map_err(|e| format!("meta_ref: {e}"))?;
            let payload_u32 = u32::try_from(payload.len()).map_err(|_| String::from("len"))?;

            // 1. Seed Held ingress and run generic_roundtrip<T: Tx, R: Rx>.
            let res_held = held_tx
                .reserve(held_tx_route, &meta_ref, Some(&opaque_meta))
                .map_err(|e| format!("reserve held: {e}"))?;
            held_tx
                .slot_mut(&res_held)
                .map_err(|e| format!("slot_mut held: {e}"))?
                .copy_from_slice(payload);
            held_tx
                .commit(res_held, Some(payload_u32))
                .map_err(|e| format!("commit held: {e}"))?;

            let held_expect = RoundtripExpect {
                encoded_meta: &opaque_meta,
                payload,
                access: LoanAccessClass::Held,
                drain_profile: DrainProfile::BoundedCount { max_frames: 4 },
                release: ReleaseOutcome::SharedRelinquished,
            };
            generic_roundtrip(
                &mut eg_tx,
                &mut held_rx,
                eg_tx_route,
                held_rx_route,
                &held_expect,
            )
            .map_err(|e| format!("generic_roundtrip held: {e}"))?;

            // Confirm egress preserved exact 0xA8 opaque metadata and payload verbatim.
            let eg_lease1 = eg_rx
                .poll(eg_rx_route, eg_rx.drain_mark())
                .map_err(|e| format!("eg poll 1: {e}"))?
                .ok_or_else(|| String::from("missing egress frame 1"))?;
            assert_eq!(eg_rx.metadata_bytes(&eg_lease1), Ok(Some(&opaque_meta[..])));
            assert_eq!(eg_rx.payload(&eg_lease1), Ok(Some(&payload[..])));
            assert_eq!(
                eg_rx.release(eg_lease1),
                Ok(ReleaseOutcome::SharedRelinquished)
            );

            // 2. Seed SourceAccess ingress and run generic_roundtrip<T: Tx, R: Rx>.
            let res_src = src_tx
                .reserve(src_tx_route, &meta_ref, Some(&opaque_meta))
                .map_err(|e| format!("reserve src: {e}"))?;
            src_tx
                .slot_mut(&res_src)
                .map_err(|e| format!("slot_mut src: {e}"))?
                .copy_from_slice(payload);
            src_tx
                .commit(res_src, Some(payload_u32))
                .map_err(|e| format!("commit src: {e}"))?;

            let src_expect = RoundtripExpect {
                encoded_meta: &opaque_meta,
                payload,
                access: LoanAccessClass::SourceAccess,
                drain_profile: DrainProfile::BoundedCount { max_frames: 4 },
                release: ReleaseOutcome::SharedRelinquished,
            };
            generic_roundtrip(
                &mut eg_tx,
                &mut src_rx,
                eg_tx_route,
                src_rx_route,
                &src_expect,
            )
            .map_err(|e| format!("generic_roundtrip source: {e}"))?;

            let eg_lease2 = eg_rx
                .poll(eg_rx_route, eg_rx.drain_mark())
                .map_err(|e| format!("eg poll 2: {e}"))?
                .ok_or_else(|| String::from("missing egress frame 2"))?;
            assert_eq!(eg_rx.metadata_bytes(&eg_lease2), Ok(Some(&opaque_meta[..])));
            assert_eq!(eg_rx.payload(&eg_lease2), Ok(Some(&payload[..])));
            assert_eq!(
                eg_rx.release(eg_lease2),
                Ok(ReleaseOutcome::SharedRelinquished)
            );

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn drain_mark_monotonic_a_b_a_and_churn_never_reset_budget() -> Result<(), String> {
        let root = temp_root("drain-aba");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            // Configure buffer_size = 1 so `DrainProfile::BoundedCount { max_frames: 1 }`.
            let cfg = ShmServiceConfig::new("uprotocol/v0/unit/drain_aba", 128, 64)
                .with_root_path(&root)
                .with_subscriber_max_buffer_size(1)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);
            let mut sub = TestSub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(201))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(202))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx_route = pub_port
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare_rx: {e}"))?;

            assert_eq!(
                sub.drain_profile(rx_route),
                Ok(DrainProfile::BoundedCount { max_frames: 1 })
            );

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            let mark_a = sub.drain_mark();
            let mark_b = sub.drain_mark();

            // Frame 1 delivered under `mark_a` (exhausts `mark_a`'s budget of 1).
            pub_port
                .send(tx_route, &make_msg(b"frame-1")?, WireFormatId(1))
                .map_err(|e| format!("send 1: {e}"))?;
            let l1 = sub
                .poll(rx_route, mark_a)
                .map_err(|e| format!("poll A1: {e}"))?
                .ok_or_else(|| String::from("expected frame 1 under mark_a"))?;
            assert_eq!(sub.payload(&l1), Ok(Some(&b"frame-1"[..])));
            assert_eq!(sub.release(l1), Ok(ReleaseOutcome::SharedRelinquished));

            // Frame 2 delivered under `mark_b` (switches active mark A -> B and exhausts B).
            pub_port
                .send(tx_route, &make_msg(b"frame-2")?, WireFormatId(1))
                .map_err(|e| format!("send 2: {e}"))?;
            let l2 = sub
                .poll(rx_route, mark_b)
                .map_err(|e| format!("poll B1: {e}"))?
                .ok_or_else(|| String::from("expected frame 2 under mark_b"))?;
            assert_eq!(sub.payload(&l2), Ok(Some(&b"frame-2"[..])));
            assert_eq!(sub.release(l2), Ok(ReleaseOutcome::SharedRelinquished));

            // Frame 3 is queued in SHM, yet alternating back `B -> A` MUST NOT reset `mark_a`!
            pub_port
                .send(tx_route, &make_msg(b"frame-3")?, WireFormatId(1))
                .map_err(|e| format!("send 3: {e}"))?;
            assert_eq!(
                sub.poll(rx_route, mark_a),
                Ok(None),
                "alternating A -> B -> A must never reset mark_a's finite drain budget"
            );
            assert_eq!(
                sub.poll(rx_route, mark_b),
                Ok(None),
                "mark_b must stay exhausted"
            );

            // A fresh mark `mark_c` delivers frame 3.
            let mark_c = sub.drain_mark();
            let l3 = sub
                .poll(rx_route, mark_c)
                .map_err(|e| format!("poll C: {e}"))?
                .ok_or_else(|| String::from("expected frame 3 under mark_c"))?;
            assert_eq!(sub.payload(&l3), Ok(Some(&b"frame-3"[..])));
            assert_eq!(sub.release(l3), Ok(ReleaseOutcome::SharedRelinquished));

            // Mark churn beyond `DRAIN_TRACK_CAP`: evicting `mark_a` advances `retired_through`
            // inclusively so `mark_a` stays permanently exhausted and never resets.
            for _ in 0..DRAIN_TRACK_CAP.saturating_add(4) {
                let m = sub.drain_mark();
                pub_port
                    .send(tx_route, &make_msg(b"churn")?, WireFormatId(1))
                    .map_err(|e| format!("send churn: {e}"))?;
                let lease = sub
                    .poll(rx_route, m)
                    .map_err(|e| format!("poll churn: {e}"))?
                    .ok_or_else(|| String::from("expected churn frame"))?;
                assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));
            }
            pub_port
                .send(tx_route, &make_msg(b"after-churn")?, WireFormatId(1))
                .map_err(|e| format!("send after-churn: {e}"))?;
            assert_eq!(sub.poll(rx_route, mark_a), Ok(None));
            assert_eq!(sub.poll(rx_route, DrainMark(0)), Ok(None));
            assert_eq!(sub.poll(rx_route, DrainMark(u64::MAX)), Ok(None));

            // Drain remaining frame with a fresh mark.
            let final_mark = sub.drain_mark();
            let lf = sub
                .poll(rx_route, final_mark)
                .map_err(|e| format!("poll final: {e}"))?
                .ok_or_else(|| String::from("expected after-churn frame"))?;
            assert_eq!(sub.payload(&lf), Ok(Some(&b"after-churn"[..])));
            assert_eq!(sub.release(lf), Ok(ReleaseOutcome::SharedRelinquished));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn drain_mark_multi_frame_budget_bounds_exact_count_and_preserves_excess() -> Result<(), String>
    {
        let root = temp_root("drain-multi-frame");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let cfg = ShmServiceConfig::new("uprotocol/v0/unit/drain_multi_frame", 128, 64)
                .with_root_path(&root)
                .with_subscriber_max_buffer_size(3)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);
            let mut sub = TestSub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(207))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(208))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx_route = pub_port
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare_rx: {e}"))?;

            assert_eq!(
                sub.drain_profile(rx_route),
                Ok(DrainProfile::BoundedCount { max_frames: 3 })
            );

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            let mark = sub.drain_mark();

            // Empty poll before any frame arrives must not consume budget.
            assert_eq!(sub.poll(rx_route, mark), Ok(None));

            // Queue 3 frames (buffer capacity = 3), dequeue 1, then queue a 4th frame.
            for body in [&b"mf-1"[..], &b"mf-2"[..], &b"mf-3"[..]] {
                pub_port
                    .send(tx_route, &make_msg(body)?, WireFormatId(1))
                    .map_err(|e| format!("send {body:?}: {e}"))?;
            }

            let l1 = sub
                .poll(rx_route, mark)
                .map_err(|e| format!("poll 1: {e}"))?
                .ok_or_else(|| String::from("expected mf-1"))?;
            assert_eq!(sub.payload(&l1), Ok(Some(&b"mf-1"[..])));
            assert_eq!(sub.release(l1), Ok(ReleaseOutcome::SharedRelinquished));

            pub_port
                .send(tx_route, &make_msg(b"mf-4")?, WireFormatId(1))
                .map_err(|e| format!("send mf-4: {e}"))?;

            for expected in [&b"mf-2"[..], &b"mf-3"[..]] {
                let lease = sub
                    .poll(rx_route, mark)
                    .map_err(|e| format!("poll {expected:?}: {e}"))?
                    .ok_or_else(|| format!("expected {expected:?}"))?;
                assert_eq!(sub.payload(&lease), Ok(Some(expected)));
                assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));
            }

            // 3-frame budget is now spent while `mf-4` remains queued in SHM.
            assert_eq!(sub.has_samples(), Ok(true));
            assert_eq!(
                sub.poll(rx_route, mark),
                Ok(None),
                "4th poll under exhausted 3-frame mark must return Ok(None)"
            );
            assert_eq!(
                sub.has_samples(),
                Ok(true),
                "4th queued frame must remain untouched after budget exhaustion"
            );

            // A fresh mark delivers the queued 4th frame.
            let fresh = sub.drain_mark();
            let l4 = sub
                .poll(rx_route, fresh)
                .map_err(|e| format!("poll mf-4: {e}"))?
                .ok_or_else(|| String::from("expected mf-4 under fresh mark"))?;
            assert_eq!(sub.payload(&l4), Ok(Some(&b"mf-4"[..])));
            assert_eq!(sub.release(l4), Ok(ReleaseOutcome::SharedRelinquished));
            assert_eq!(sub.poll(rx_route, fresh), Ok(None));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn drain_mark_eviction_installed_mark_enforces_exact_budget_on_second_poll(
    ) -> Result<(), String> {
        let root = temp_root("drain-evict-install");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let cfg = ShmServiceConfig::new("uprotocol/v0/unit/drain_evict_install", 128, 64)
                .with_root_path(&root)
                .with_subscriber_max_buffer_size(1)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);
            let mut sub = TestSub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(209))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(210))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx_route = pub_port
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare_rx: {e}"))?;

            assert_eq!(
                sub.drain_profile(rx_route),
                Ok(DrainProfile::BoundedCount { max_frames: 1 })
            );

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            // Populate all `DRAIN_TRACK_CAP` (8) tracking slots without triggering eviction.
            let mut first_mark = None;
            let mut second_mark = None;
            for idx in 0..DRAIN_TRACK_CAP {
                let mark = sub.drain_mark();
                if idx == 0 {
                    first_mark = Some(mark);
                } else if idx == 1 {
                    second_mark = Some(mark);
                }
                pub_port
                    .send(tx_route, &make_msg(b"seed")?, WireFormatId(1))
                    .map_err(|e| format!("send seed {idx}: {e}"))?;
                let lease = sub
                    .poll(rx_route, mark)
                    .map_err(|e| format!("poll seed {idx}: {e}"))?
                    .ok_or_else(|| format!("expected seed frame {idx}"))?;
                assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));
            }
            let first_mark = first_mark.ok_or_else(|| String::from("missing first_mark"))?;
            let second_mark = second_mark.ok_or_else(|| String::from("missing second_mark"))?;
            assert!(
                sub.drain_windows.iter().all(Option::is_some),
                "expected all {DRAIN_TRACK_CAP} drain tracking slots to be occupied"
            );
            assert_eq!(sub.retired_through, 0);

            // Install the 9th mark via eviction of `first_mark` (`min_idx == 0`) and spend its
            // 1-frame budget.
            let evicted_installer = sub.drain_mark();
            pub_port
                .send(tx_route, &make_msg(b"evict-1")?, WireFormatId(1))
                .map_err(|e| format!("send evict-1: {e}"))?;
            let l1 = sub
                .poll(rx_route, evicted_installer)
                .map_err(|e| format!("poll evict-1: {e}"))?
                .ok_or_else(|| String::from("expected evict-1 under eviction-installed mark"))?;
            assert_eq!(sub.payload(&l1), Ok(Some(&b"evict-1"[..])));
            assert_eq!(sub.release(l1), Ok(ReleaseOutcome::SharedRelinquished));
            assert_eq!(sub.retired_through, first_mark.0);

            // Queue another frame: a second poll with the same eviction-installed mark MUST return
            // `Ok(None)` and leave the queued frame untouched.
            pub_port
                .send(tx_route, &make_msg(b"evict-2")?, WireFormatId(1))
                .map_err(|e| format!("send evict-2: {e}"))?;
            assert_eq!(sub.has_samples(), Ok(true));
            assert_eq!(
                sub.poll(rx_route, evicted_installer),
                Ok(None),
                "second poll under eviction-installed 1-frame mark must return Ok(None)"
            );
            assert_eq!(
                sub.poll(rx_route, first_mark),
                Ok(None),
                "evicted mark must remain retired"
            );
            assert_eq!(
                sub.has_samples(),
                Ok(true),
                "queued frame must remain intact after eviction-installed mark exhaustion"
            );

            // A second eviction (`fresh` evicts `second_mark` at `min_idx == 1 != 0`) delivers
            // `evict-2`, advances `retired_through` through `second_mark`, and enforces its own
            // 1-frame budget on a subsequent poll.
            let fresh = sub.drain_mark();
            let l2 = sub
                .poll(rx_route, fresh)
                .map_err(|e| format!("poll evict-2: {e}"))?
                .ok_or_else(|| String::from("expected evict-2 under fresh mark"))?;
            assert_eq!(sub.payload(&l2), Ok(Some(&b"evict-2"[..])));
            assert_eq!(sub.release(l2), Ok(ReleaseOutcome::SharedRelinquished));
            assert_eq!(sub.retired_through, second_mark.0);

            pub_port
                .send(tx_route, &make_msg(b"evict-3")?, WireFormatId(1))
                .map_err(|e| format!("send evict-3: {e}"))?;
            assert_eq!(sub.has_samples(), Ok(true));
            assert_eq!(
                sub.poll(rx_route, fresh),
                Ok(None),
                "second poll under second eviction-installed 1-frame mark (min_idx != 0) must return Ok(None)"
            );
            assert_eq!(
                sub.poll(rx_route, second_mark),
                Ok(None),
                "second evicted mark must remain retired"
            );
            assert_eq!(
                sub.has_samples(),
                Ok(true),
                "queued frame must remain intact after second eviction-installed mark exhaustion"
            );
            let final_mark = sub.drain_mark();
            let l3 = sub
                .poll(rx_route, final_mark)
                .map_err(|e| format!("poll evict-3: {e}"))?
                .ok_or_else(|| String::from("expected evict-3 under final mark"))?;
            assert_eq!(sub.payload(&l3), Ok(Some(&b"evict-3"[..])));
            assert_eq!(sub.release(l3), Ok(ReleaseOutcome::SharedRelinquished));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn drain_mark_saturation_retires_inclusively_and_fails_closed() -> Result<(), String> {
        let root = temp_root("drain-sat-max");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let cfg = ShmServiceConfig::new("uprotocol/v0/unit/drain_sat_max", 128, 64)
                .with_root_path(&root)
                .with_subscriber_max_buffer_size(1)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);
            let mut sub = TestSub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(203))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(204))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx_route = pub_port
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare_rx: {e}"))?;

            assert_eq!(
                sub.drain_profile(rx_route),
                Ok(DrainProfile::BoundedCount { max_frames: 1 })
            );

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            // Seed epoch to `u64::MAX - 1` so the next issued mark is the terminal `u64::MAX`.
            sub.seed_issued_drain_epoch_for_test(u64::MAX - 1);
            let max_mark = sub.drain_mark();
            assert_eq!(max_mark, DrainMark(u64::MAX));

            // Spend `DrainMark(u64::MAX)`'s single 1-frame budget.
            pub_port
                .send(tx_route, &make_msg(b"first")?, WireFormatId(1))
                .map_err(|e| format!("send first: {e}"))?;
            let first = sub
                .poll(rx_route, max_mark)
                .map_err(|e| format!("poll first: {e}"))?
                .ok_or_else(|| String::from("expected first sample under DrainMark(u64::MAX)"))?;
            assert_eq!(sub.payload(&first), Ok(Some(&b"first"[..])));
            assert_eq!(sub.release(first), Ok(ReleaseOutcome::SharedRelinquished));

            // Retire and re-prepare the receive route.
            sub.retire_rx(rx_route)
                .map_err(|e| format!("retire_rx: {e}"))?;
            assert_eq!(sub.retired_through, u64::MAX);
            let next_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("re-prepare_rx: {e}"))?;
            assert_ne!(next_route, rx_route);

            // Queue a second sample: retired `DrainMark(u64::MAX)` must NOT spend a second budget.
            pub_port
                .send(tx_route, &make_msg(b"second")?, WireFormatId(1))
                .map_err(|e| format!("send second: {e}"))?;
            assert_eq!(
                sub.poll(next_route, max_mark),
                Ok(None),
                "retired DrainMark(u64::MAX) must never spend a second budget after retire_rx + prepare_rx"
            );
            assert_eq!(
                sub.has_samples(),
                Ok(true),
                "queued sample must be preserved untouched on retired-mark refusal"
            );

            // Exhausted `drain_mark()` after `u64::MAX` must fail closed without wrapping or reusing `u64::MAX`.
            let exhausted_mark = sub.drain_mark();
            assert_eq!(
                exhausted_mark,
                DrainMark(0),
                "exhausted drain_mark must fail closed without wrapping or reusing u64::MAX"
            );
            assert_eq!(sub.poll(next_route, exhausted_mark), Ok(None));
            assert_eq!(
                sub.has_samples(),
                Ok(true),
                "queued sample must remain untouched on exhausted-mark refusal"
            );

            // Verify the queued sample is still intact in SHM.
            let queued = sub
                .subscriber
                .receive()
                .map_err(|e| format!("peek queued sample: {e:?}"))?
                .ok_or_else(|| String::from("expected intact queued sample"))?;
            let raw_header = queued.user_header().snapshot_bytes();
            let hdr = UProtocolShmHeader::from_native_bytes(&raw_header)
                .map_err(|e| format!("decode queued header: {e}"))?;
            let (layout, _) = hdr
                .validate_header_and_extent_raw(queued.header().number_of_elements(), &sub.limits)
                .map_err(|e| format!("validate queued header: {e}"))?;
            let payload_cells = queued
                .payload()
                .get(layout.payload_offset..layout.payload_end)
                .ok_or_else(|| String::from("queued payload out of bounds"))?;
            let payload_bytes: std::vec::Vec<u8> =
                payload_cells.iter().map(AtomicByte::load_relaxed).collect();
            assert_eq!(payload_bytes.as_slice(), b"second");
            drop(queued);

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn drain_mark_penultimate_retire_and_pre_retire_exhaustion_fail_closed() -> Result<(), String> {
        let root = temp_root("drain-sat-penult");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let cfg = ShmServiceConfig::new("uprotocol/v0/unit/drain_sat_penult", 128, 64)
                .with_root_path(&root)
                .with_subscriber_max_buffer_size(1)
                .with_subscriber_max_borrowed_samples(2)
                .with_max_loaned_samples(2);
            let mut sub = TestSub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(205))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(206))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx_route = pub_port
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare_rx: {e}"))?;

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            // Seed epoch to `u64::MAX - 2` so `penult` is `u64::MAX - 1` and `max_mark` is `u64::MAX`.
            sub.seed_issued_drain_epoch_for_test(u64::MAX - 2);
            let penult = sub.drain_mark();
            assert_eq!(penult, DrainMark(u64::MAX - 1));

            pub_port
                .send(tx_route, &make_msg(b"penult-1")?, WireFormatId(1))
                .map_err(|e| format!("send penult-1: {e}"))?;
            let l1 = sub
                .poll(rx_route, penult)
                .map_err(|e| format!("poll penult-1: {e}"))?
                .ok_or_else(|| String::from("expected penult-1"))?;
            assert_eq!(sub.payload(&l1), Ok(Some(&b"penult-1"[..])));
            assert_eq!(sub.release(l1), Ok(ReleaseOutcome::SharedRelinquished));

            // Retire through `u64::MAX - 1` and re-prepare.
            sub.retire_rx(rx_route)
                .map_err(|e| format!("retire rx_route: {e}"))?;
            assert_eq!(sub.retired_through, u64::MAX - 1);
            let route2 = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare route2: {e}"))?;
            assert_ne!(route2, rx_route);

            // `penult` is now retired; polling with it must fail closed without dequeuing `for-max`.
            pub_port
                .send(tx_route, &make_msg(b"for-max")?, WireFormatId(1))
                .map_err(|e| format!("send for-max: {e}"))?;
            assert_eq!(sub.poll(route2, penult), Ok(None));
            assert_eq!(sub.has_samples(), Ok(true));

            // Issue the terminal mark `u64::MAX`, then immediately call `drain_mark()` again
            // BEFORE spending `max_mark`: exhaustion must fail closed without wrapping or reusing
            // `u64::MAX`, and must neither dequeue `for-max` nor steal `max_mark`'s budget.
            let max_mark = sub.drain_mark();
            assert_eq!(max_mark, DrainMark(u64::MAX));
            let exhausted_pre_retire = sub.drain_mark();
            assert_eq!(
                exhausted_pre_retire,
                DrainMark(0),
                "post-MAX drain_mark before retirement must fail closed without reusing u64::MAX"
            );
            assert_eq!(sub.poll(route2, exhausted_pre_retire), Ok(None));
            assert_eq!(sub.has_samples(), Ok(true));

            // `max_mark` still delivers its single 1-frame budget (`for-max` stayed intact).
            let l2 = sub
                .poll(route2, max_mark)
                .map_err(|e| format!("poll for-max: {e}"))?
                .ok_or_else(|| String::from("expected for-max under DrainMark(u64::MAX)"))?;
            assert_eq!(sub.payload(&l2), Ok(Some(&b"for-max"[..])));
            assert_eq!(sub.release(l2), Ok(ReleaseOutcome::SharedRelinquished));

            // Second frame under `max_mark` is refused (budget of 1 spent) and remains queued.
            pub_port
                .send(tx_route, &make_msg(b"blocked")?, WireFormatId(1))
                .map_err(|e| format!("send blocked: {e}"))?;
            assert_eq!(sub.poll(route2, max_mark), Ok(None));
            assert_eq!(sub.has_samples(), Ok(true));

            // Retire through `u64::MAX` and re-prepare: both `max_mark` and subsequent
            // `drain_mark()` calls fail closed while preserving newly queued frames.
            sub.retire_rx(route2)
                .map_err(|e| format!("retire route2: {e}"))?;
            assert_eq!(sub.retired_through, u64::MAX);
            let route3 = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare route3: {e}"))?;
            assert_ne!(route3, route2);

            pub_port
                .send(tx_route, &make_msg(b"after-max-retire")?, WireFormatId(1))
                .map_err(|e| format!("send after-max-retire: {e}"))?;
            assert_eq!(sub.poll(route3, max_mark), Ok(None));
            assert_eq!(sub.drain_mark(), DrainMark(0));
            assert_eq!(sub.poll(route3, DrainMark(0)), Ok(None));
            assert_eq!(sub.has_samples(), Ok(true));

            let queued = sub
                .subscriber
                .receive()
                .map_err(|e| format!("peek queued after-max-retire: {e:?}"))?
                .ok_or_else(|| String::from("expected intact after-max-retire sample"))?;
            let raw_header = queued.user_header().snapshot_bytes();
            let hdr = UProtocolShmHeader::from_native_bytes(&raw_header)
                .map_err(|e| format!("decode queued header: {e}"))?;
            let (layout, _) = hdr
                .validate_header_and_extent_raw(queued.header().number_of_elements(), &sub.limits)
                .map_err(|e| format!("validate queued header: {e}"))?;
            let payload_cells = queued
                .payload()
                .get(layout.payload_offset..layout.payload_end)
                .ok_or_else(|| String::from("queued payload out of bounds"))?;
            let payload_bytes: std::vec::Vec<u8> =
                payload_cells.iter().map(AtomicByte::load_relaxed).collect();
            assert_eq!(payload_bytes.as_slice(), b"after-max-retire");
            drop(queued);

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn absent_vs_present_empty_payload_sizing_and_codec_agreement() -> Result<(), String> {
        let root = temp_root("payload-shapes");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let cfg = ShmServiceConfig::new("uprotocol/v0/unit/payload_shapes", 128, 128)
                .with_root_path(&root)
                .with_payload_alignment(16)
                .with_max_loaned_samples(2)
                .with_subscriber_max_buffer_size(8)
                .with_subscriber_max_borrowed_samples(2);
            let mut sub = TestSub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(301))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 128>::open_or_create(&cfg, codec, TransportOrigin(302))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            // Unsupported alignment (> limits.payload_alignment) is refused fail-closed.
            let too_aligned = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                32,
                64,
            )
            .map_err(|e| format!("setup: {e}"))?;
            assert_eq!(
                pub_port.prepare_tx(spec, too_aligned),
                Err(UStatusCode::FAILED_PRECONDITION)
            );
            let rx_too_aligned = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                32,
                64,
            )
            .map_err(|e| format!("setup: {e}"))?;
            assert_eq!(
                sub.prepare_rx(spec, rx_too_aligned),
                Err(UStatusCode::FAILED_PRECONDITION)
            );

            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                16,
                128,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                16,
                128,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx_route = pub_port
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare_rx: {e}"))?;

            // 1. Absent payload (`None`) via `Tx::send`.
            let absent_msg = UMessage::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("absent msg: {e}"))?;
            pub_port
                .send(tx_route, &absent_msg, WireFormatId(1))
                .map_err(|e| format!("send absent: {e}"))?;

            let mark1 = sub.drain_mark();
            let l_abs = sub
                .poll(rx_route, mark1)
                .map_err(|e| format!("poll absent: {e}"))?
                .ok_or_else(|| String::from("missing absent frame"))?;
            assert_eq!(
                sub.meta(&l_abs)
                    .map_err(|e| format!("meta: {e}"))?
                    .payload_len(),
                None
            );
            assert_eq!(sub.payload(&l_abs), Ok(None));
            let mut copy_buf = [0xAAu8; 8];
            assert_eq!(sub.copy_payload_into(&l_abs, &mut copy_buf), Ok(None));
            let abs_ev = sub
                .lease_evidence(&l_abs)
                .map_err(|e| format!("evidence: {e}"))?;
            assert!(abs_ev.is_valid());
            assert_eq!(abs_ev.payload_base, 0);
            assert_eq!(abs_ev.initialized_len, 0);
            assert_eq!(abs_ev.extent, 0);
            assert_eq!(sub.release(l_abs), Ok(ReleaseOutcome::SharedRelinquished));

            // 2. Present-empty payload (`Some(0)`) via `Tx::send`.
            let empty_msg = UMessage::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("empty msg: {e}"))?
            .with_payload(EncodingId(1), b"");
            pub_port
                .send(tx_route, &empty_msg, WireFormatId(1))
                .map_err(|e| format!("send empty: {e}"))?;

            let l_emp = sub
                .poll(rx_route, sub.drain_mark())
                .map_err(|e| format!("poll empty: {e}"))?
                .ok_or_else(|| String::from("missing empty frame"))?;
            assert_eq!(
                sub.meta(&l_emp)
                    .map_err(|e| format!("meta: {e}"))?
                    .payload_len(),
                Some(0)
            );
            assert_eq!(sub.payload(&l_emp), Ok(Some(&[][..])));
            assert_eq!(sub.copy_payload_into(&l_emp, &mut copy_buf), Ok(Some(0)));
            let emp_ev = sub
                .lease_evidence(&l_emp)
                .map_err(|e| format!("evidence: {e}"))?;
            assert!(emp_ev.is_valid());
            assert_ne!(emp_ev.payload_base, 0);
            assert!(emp_ev.payload_base.is_multiple_of(16));
            assert_eq!(emp_ev.initialized_len, 0);
            assert_eq!(sub.release(l_emp), Ok(ReleaseOutcome::SharedRelinquished));

            // 3. `Tx::send_with` with Bounded partial write (`written < reserved cap`) + `Rx::recv`.
            let hdr_enc = UAttributesRef::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("hdr: {e}"))?
            .with_encoding(EncodingId(1));
            let cap_meta = FrameMetaRef::for_len(&hdr_enc, Some(32), WireFormatId(1))
                .map_err(|e| format!("cap_meta: {e}"))?;
            pub_port
                .send_with(tx_route, &cap_meta, |slot| {
                    assert_eq!(slot.len(), 32);
                    assert!(slot.iter().all(|&b| b == 0));
                    if let Some(head) = slot.get_mut(..5) {
                        head.copy_from_slice(b"short");
                    }
                    Ok(5)
                })
                .map_err(|e| format!("send_with: {e}"))?;

            let mut received_short = [0u8; 5];
            let got = sub
                .recv(rx_route, sub.drain_mark(), |rx_msg| {
                    if let Some(bytes) = rx_msg.payload() {
                        if let Some(dst) = received_short.get_mut(..bytes.len()) {
                            dst.copy_from_slice(bytes);
                        }
                    }
                    Ok(rx_msg.payload_len())
                })
                .map_err(|e| format!("recv: {e}"))?;
            assert_eq!(got, Some(Some(5)));
            assert_eq!(&received_short, b"short");

            // 4. Reject unrelated `encoded_meta` that disagrees with `meta.attributes()`.
            let alt_hdr = UAttributesRef::publish(
                ALT_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("alt_hdr: {e}"))?
            .with_encoding(EncodingId(1));
            let alt_bytes = encode_test_meta(&alt_hdr)?;
            assert_eq!(
                pub_port.reserve(tx_route, &cap_meta, Some(&alt_bytes)),
                Err(UStatusCode::INVALID_ARGUMENT)
            );
            assert_eq!(
                pub_port.reserve(tx_route, &cap_meta, Some(&[])),
                Err(UStatusCode::INVALID_ARGUMENT)
            );

            // 5. Foreign tokens returned intact; stale local tokens consumed with FAILED_PRECONDITION.
            let foreign_tx = TxReservation::issue(TransportOrigin(999), 0, 0, 16);
            let tx_err = pub_port
                .abort(foreign_tx)
                .err()
                .ok_or_else(|| String::from("foreign tx must fail"))?;
            assert_eq!(tx_err.status(), UStatusCode::FAILED_PRECONDITION);
            assert_eq!(tx_err.exposure(), CommitExposure::NotExposed);
            assert!(tx_err.into_token().is_some());

            let stale_local_tx = TxReservation::issue(TransportOrigin(302), 0, 999, 16);
            let stale_tx_err = pub_port
                .commit(stale_local_tx, Some(0))
                .err()
                .ok_or_else(|| String::from("stale tx must fail"))?;
            assert_eq!(stale_tx_err.status(), UStatusCode::FAILED_PRECONDITION);
            assert_eq!(stale_tx_err.exposure(), CommitExposure::NotExposed);
            assert!(stale_tx_err.into_token().is_none());

            let foreign_rx = RxLease::issue(TransportOrigin(999), 0, 0);
            let rx_err = sub
                .release(foreign_rx)
                .err()
                .ok_or_else(|| String::from("foreign rx must fail"))?;
            assert_eq!(rx_err.status(), UStatusCode::FAILED_PRECONDITION);
            assert!(rx_err.into_token().is_some());

            let stale_local_rx = RxLease::issue(TransportOrigin(301), 0, 999);
            let stale_rx_err = sub
                .release(stale_local_rx)
                .err()
                .ok_or_else(|| String::from("stale rx must fail"))?;
            assert_eq!(stale_rx_err.status(), UStatusCode::FAILED_PRECONDITION);
            assert!(stale_rx_err.into_token().is_none());

            // 6. Fixed sizing rejects partial commit with NotExposed + volatile scrub.
            pub_port
                .retire_tx(tx_route)
                .map_err(|e| format!("retire_tx: {e}"))?;
            let fixed_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                16,
                128,
            )
            .map_err(|e| format!("fixed setup: {e}"))?
            .with_sizing(PayloadSizing::Fixed);
            let fixed_route = pub_port
                .prepare_tx(spec, fixed_setup)
                .map_err(|e| format!("prepare fixed: {e}"))?;
            let fixed_res = pub_port
                .reserve(fixed_route, &cap_meta, None)
                .map_err(|e| format!("reserve fixed: {e}"))?;
            let fixed_err = pub_port
                .commit(fixed_res, Some(5))
                .err()
                .ok_or_else(|| String::from("partial fixed commit must fail"))?;
            assert_eq!(fixed_err.status(), UStatusCode::INVALID_ARGUMENT);
            assert_eq!(fixed_err.exposure(), CommitExposure::NotExposed);
            assert!(fixed_err.into_token().is_none());

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn commit_exposure_uncertain_mapping_preserves_integrity_and_forbids_retry() {
        for (err, expected_raw_status) in [
            (SendError::ConnectionCorrupted, UStatusCode::DATA_LOSS),
            (SendError::UnableToDeliver, UStatusCode::UNAVAILABLE),
            (
                SendError::ConnectionBrokenSinceSenderNoLongerExists,
                UStatusCode::UNAVAILABLE,
            ),
            (
                SendError::LoanError(LoanError::OutOfMemory),
                UStatusCode::RESOURCE_EXHAUSTED,
            ),
            (SendError::InternalError, UStatusCode::INTERNAL),
        ] {
            let lease_err: LeaseError<TxReservation> = LeaseError::uncertain(map_send_error(err));
            assert_eq!(lease_err.status(), UStatusCode::UNKNOWN);
            assert!(!lease_err.status().is_retryable());
            assert_eq!(lease_err.exposure(), CommitExposure::Uncertain);
            assert!(lease_err.is_uncertain());
            let settled = lease_err.settled();
            assert_eq!(settled.status(), UStatusCode::UNKNOWN);
            assert_eq!(settled.nonzero_status(), NonZeroStatusCode::UNKNOWN);
            assert_eq!(
                settled.raw_status_for_diagnostics().as_status_code(),
                expected_raw_status
            );
            assert_eq!(settled.exposure(), CommitExposure::Uncertain);
            assert!(!settled.is_safe_to_retry());
            assert_eq!(settled.fault_class(), FaultClass::Integrity);
            assert_eq!(UStatusCode::from(settled), UStatusCode::UNKNOWN);
            assert!(!UStatusCode::from(settled).is_retryable());
        }
    }

    #[test]
    fn aligned_gap_unaligned_header_claim_and_legacy_v1_peer_rejection() -> Result<(), String> {
        use iceoryx2::prelude::ZeroCopySend;

        // SAFETY: Test-only `#[repr(C)]` POD control struct with the exact `.v0` type name,
        // 40-byte size, and 8-byte alignment.
        #[allow(unsafe_code)]
        #[repr(C)]
        #[derive(Debug, Clone, Copy, Default, ZeroCopySend)]
        #[type_name("uprotocol.shm.UProtocolShmHeader.v0")]
        struct ControlV0Header {
            raw: [u64; 5],
        }

        // SAFETY: Test-only `#[repr(C)]` POD struct identical except for retired `.v1` type name.
        #[allow(unsafe_code)]
        #[repr(C)]
        #[derive(Debug, Clone, Copy, Default, ZeroCopySend)]
        #[type_name("uprotocol.shm.UProtocolShmHeader.v1")]
        struct LegacyV1Header {
            raw: [u64; 5],
        }

        const _: () = assert!(
            core::mem::size_of::<ControlV0Header>() == crate::header::HEADER_SIZE
                && core::mem::align_of::<ControlV0Header>() == crate::header::HEADER_ALIGN
                && core::mem::size_of::<LegacyV1Header>() == crate::header::HEADER_SIZE
                && core::mem::align_of::<LegacyV1Header>() == crate::header::HEADER_ALIGN
        );

        fn create_matching_raw_service<H: ZeroCopySend + fmt::Debug>(
            raw_node: &Node<ipc::Service>,
            cfg: &ShmServiceConfig<'_>,
        ) -> Result<PortFactory<ipc::Service, [u8], H>, String> {
            let service_name =
                ServiceName::new(cfg.service_name).map_err(|_| String::from("svc name"))?;
            let alignment = Alignment::new(cfg.limits.payload_alignment)
                .ok_or_else(|| String::from("align"))?;
            raw_node
                .service_builder(&service_name)
                .publish_subscribe::<[u8]>()
                .user_header::<H>()
                .payload_alignment(alignment)
                .max_publishers(cfg.max_publishers)
                .max_subscribers(cfg.max_subscribers)
                .subscriber_max_buffer_size(cfg.subscriber_max_buffer_size)
                .subscriber_max_borrowed_samples(cfg.subscriber_max_borrowed_samples)
                .history_size(0)
                .enable_safe_overflow(cfg.enable_safe_overflow)
                .create()
                .map_err(|_| String::from("create raw service"))
        }

        let root = temp_root("v0-interop-tx-rx");
        let topic = test_topic()?;
        let five_codec = CompactFiveByteCodec {
            topic: topic.clone(),
        };
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let mut iox_cfg = Config::default();
            let root_path =
                Path::new(root.as_bytes()).map_err(|_| String::from("bad root path"))?;
            iox_cfg.global.set_root_path(&root_path);
            let raw_node = NodeBuilder::new()
                .config(&iox_cfg)
                .signal_handling_mode(SignalHandlingMode::Disabled)
                .create::<ipc::Service>()
                .map_err(|_| String::from("raw node"))?;

            // 1a. Positive control: matching `.v0` raw service opens cleanly.
            let ctrl_cfg = ShmServiceConfig::new("uprotocol/v0/unit/control_v0_peer", 32, 96)
                .with_root_path(&root)
                .with_payload_alignment(16);
            let _ctrl_v0_svc =
                create_matching_raw_service::<ControlV0Header>(&raw_node, &ctrl_cfg)?;
            let ctrl_sub = TestSub::<2, 64, CompactFiveByteCodec>::open_or_create(
                &ctrl_cfg,
                five_codec.clone(),
                TransportOrigin(401),
            )
            .map_err(|e| format!("ctrl_sub: {e}"))?;
            let ctrl_pub = TestPub::<2, 64, CompactFiveByteCodec>::open_or_create(
                &ctrl_cfg,
                five_codec.clone(),
                TransportOrigin(402),
            )
            .map_err(|e| format!("ctrl_pub: {e}"))?;
            drop(ctrl_pub);
            drop(ctrl_sub);

            // 1b. Negative control: retired `.v1` type name rejected at service open time.
            let v1_cfg = ShmServiceConfig::new("uprotocol/v0/unit/legacy_v1_peer", 32, 96)
                .with_root_path(&root)
                .with_payload_alignment(16);
            let _v1_svc = create_matching_raw_service::<LegacyV1Header>(&raw_node, &v1_cfg)?;
            assert_eq!(
                TestPub::<2, 64, CompactFiveByteCodec>::open_or_create(
                    &v1_cfg,
                    five_codec.clone(),
                    TransportOrigin(403),
                )
                .err(),
                Some(TransportError::ServiceOpenOrCreateFailed)
            );
            assert_eq!(
                TestSub::<2, 64, CompactFiveByteCodec>::open_or_create(
                    &v1_cfg,
                    five_codec.clone(),
                    TransportOrigin(404),
                )
                .err(),
                Some(TransportError::ServiceOpenOrCreateFailed)
            );

            // 2. Live 5-byte meta + 11-byte zeroed gap + 6-byte payload at alignment 16
            //    (`M=5, P=6, A=16` -> ceiling `M + P + A - 1 = 26`).
            let svc_small = "uprotocol/v0/unit/ceiling_5_6_16";
            let cfg_small = ShmServiceConfig::new(svc_small, 5, 6)
                .with_root_path(&root)
                .with_payload_alignment(16);
            assert_eq!(cfg_small.limits.max_frame_bytes_checked(), Some(26));
            let mut sub_small = TestSub::<2, 5, CompactFiveByteCodec>::open_or_create(
                &cfg_small,
                five_codec.clone(),
                TransportOrigin(405),
            )
            .map_err(|e| format!("sub_small: {e}"))?;
            let mut pub_small = TestPub::<2, 5, CompactFiveByteCodec>::open_or_create(
                &cfg_small,
                five_codec.clone(),
                TransportOrigin(406),
            )
            .map_err(|e| format!("pub_small: {e}"))?;

            let raw_small_name =
                ServiceName::new(svc_small).map_err(|_| String::from("svc name"))?;
            let raw_small_svc = raw_node
                .service_builder(&raw_small_name)
                .publish_subscribe::<[u8]>()
                .user_header::<WireShmHeader>()
                .open()
                .map_err(|_| String::from("raw open"))?;
            let raw_small_pub = raw_small_svc
                .publisher_builder()
                .initial_max_slice_len(27)
                .allocation_strategy(AllocationStrategy::Static)
                .create()
                .map_err(|_| String::from("raw pub"))?;
            raw_small_pub
                .update_connections()
                .map_err(|_| String::from("raw connect"))?;
            pub_small
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub_small
                .update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let rx_route = sub_small
                .prepare_rx(
                    spec,
                    RouteSetup::new(
                        AdmissionPath::DirectTrustedSealed,
                        RouteDirection::ReceiveOnly,
                        16,
                        6,
                    )
                    .map_err(|e| format!("rx setup: {e}"))?,
                )
                .map_err(|e| format!("prepare_rx: {e}"))?;
            let tx_route = pub_small
                .prepare_tx(
                    spec,
                    RouteSetup::new(
                        AdmissionPath::DirectTrustedSealed,
                        RouteDirection::SendOnly,
                        16,
                        6,
                    )
                    .map_err(|e| format!("tx setup: {e}"))?,
                )
                .map_err(|e| format!("prepare_tx: {e}"))?;

            let meta_5 = [0x4Du8, 0x45, 0x54, 0x01, 0x01];
            let payload_6 = [0xDEu8, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE];

            // 2a. Valid 26-byte slice (meta=5, offset=16, payload=6, tail=4) accepted cleanly.
            let mut ok_26 = raw_small_pub
                .loan_slice(26)
                .map_err(|_| String::from("loan 26"))?;
            let dst_26 = ok_26.payload_mut();
            dst_26.fill(0xCC);
            if let Some(m) = dst_26.get_mut(..5) {
                m.copy_from_slice(&meta_5);
            }
            if let Some(p) = dst_26.get_mut(16..22) {
                p.copy_from_slice(&payload_6);
            }
            *ok_26.user_header_mut() = WireShmHeader(UProtocolShmHeader::new(5, 16, 6, 16));
            assert_eq!(ok_26.send().map_err(|_| String::from("send 26"))?, 1);

            let lease_26 = sub_small
                .poll(rx_route, sub_small.drain_mark())
                .map_err(|e| format!("poll 26: {e}"))?
                .ok_or_else(|| String::from("missing 26"))?;
            assert_eq!(sub_small.metadata_bytes(&lease_26), Ok(Some(&meta_5[..])));
            assert_eq!(sub_small.payload(&lease_26), Ok(Some(&payload_6[..])));
            let ev_26 = sub_small
                .lease_evidence(&lease_26)
                .map_err(|e| format!("ev 26: {e}"))?;
            assert!(ev_26.is_valid());
            assert_eq!(ev_26.payload_align, 16);
            assert!(ev_26.payload_base.is_multiple_of(16));
            assert_eq!(
                sub_small.release(lease_26),
                Ok(ReleaseOutcome::SharedRelinquished)
            );

            // 2b. 27-byte slice exceeds M + P + A - 1 = 26 -> refused fail-closed (`DATA_LOSS`).
            let mut bad_27 = raw_small_pub
                .loan_slice(27)
                .map_err(|_| String::from("loan 27"))?;
            let dst_27 = bad_27.payload_mut();
            dst_27.fill(0);
            if let Some(m) = dst_27.get_mut(..5) {
                m.copy_from_slice(&meta_5);
            }
            if let Some(p) = dst_27.get_mut(16..22) {
                p.copy_from_slice(&payload_6);
            }
            *bad_27.user_header_mut() = WireShmHeader(UProtocolShmHeader::new(5, 16, 6, 16));
            assert_eq!(bad_27.send().map_err(|_| String::from("send 27"))?, 1);
            assert_eq!(
                sub_small.poll(rx_route, sub_small.drain_mark()),
                Err(UStatusCode::DATA_LOSS)
            );

            // 2c. Misaligned runtime payload pointer (`offset = 5` from 16-aligned base while
            //     header falsely claims `alignment = 16`, AND `offset = 5` claiming `alignment = 64`)
            //     MUST be rejected (`DATA_LOSS`).
            for claimed_align in [16u64, 64u64] {
                let mut bad_align = raw_small_pub
                    .loan_slice(11)
                    .map_err(|_| String::from("loan bad_align"))?;
                let dst_ba = bad_align.payload_mut();
                if let Some(m) = dst_ba.get_mut(..5) {
                    m.copy_from_slice(&meta_5);
                }
                if let Some(p) = dst_ba.get_mut(5..11) {
                    p.copy_from_slice(&payload_6);
                }
                *bad_align.user_header_mut() =
                    WireShmHeader(UProtocolShmHeader::new(5, 5, 6, claimed_align));
                assert_eq!(bad_align.send().map_err(|_| String::from("send ba"))?, 1);
                assert_eq!(
                    sub_small.poll(rx_route, sub_small.drain_mark()),
                    Err(UStatusCode::DATA_LOSS)
                );
            }

            // 2d. `Tx::send` through `pub_small` writes exact aligned frame with zeroed gap.
            let msg = UMessage::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("msg: {e}"))?
            .with_payload(EncodingId(1), &payload_6);
            pub_small
                .send(tx_route, &msg, WireFormatId(1))
                .map_err(|e| format!("pub_small send: {e}"))?;
            let lease_tx = sub_small
                .poll(rx_route, sub_small.drain_mark())
                .map_err(|e| format!("poll tx: {e}"))?
                .ok_or_else(|| String::from("missing tx frame"))?;
            assert_eq!(sub_small.metadata_bytes(&lease_tx), Ok(Some(&meta_5[..])));
            assert_eq!(sub_small.payload(&lease_tx), Ok(Some(&payload_6[..])));
            assert_eq!(
                sub_small.release(lease_tx),
                Ok(ReleaseOutcome::SharedRelinquished)
            );

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn loan_credit_exhaustion_recovers_after_abort() -> Result<(), String> {
        let root = temp_root("credit-tx");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            let cfg = ShmServiceConfig::new("uprotocol/v0/unit/credit_tx", 64, 64)
                .with_root_path(&root)
                .with_max_loaned_samples(2);
            let mut pub_port = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(501))
                .map_err(|e| format!("pub: {e}"))?;
            let route = pub_port
                .prepare_tx(
                    spec,
                    RouteSetup::new(
                        AdmissionPath::DirectTrustedSealed,
                        RouteDirection::SendOnly,
                        1,
                        64,
                    )
                    .map_err(|e| format!("setup: {e}"))?,
                )
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let hdr = UAttributesRef::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("hdr: {e}"))?
            .with_encoding(EncodingId(1));
            let meta = FrameMetaRef::for_len(&hdr, Some(16), WireFormatId(1))
                .map_err(|e| format!("meta: {e}"))?;

            let r1 = pub_port
                .reserve(route, &meta, None)
                .map_err(|e| format!("r1: {e}"))?;
            let r2 = pub_port
                .reserve(route, &meta, None)
                .map_err(|e| format!("r2: {e}"))?;
            assert_eq!(
                pub_port.reserve(route, &meta, None),
                Err(UStatusCode::RESOURCE_EXHAUSTED)
            );
            pub_port.abort(r1).map_err(|e| format!("abort r1: {e}"))?;
            let r3 = pub_port
                .reserve(route, &meta, None)
                .map_err(|e| format!("r3: {e}"))?;
            pub_port.abort(r2).map_err(|e| format!("abort r2: {e}"))?;
            pub_port.abort(r3).map_err(|e| format!("abort r3: {e}"))?;
            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        if needle.is_empty() {
            return Some(0);
        }
        haystack.windows(needle.len()).position(|w| w == needle)
    }

    fn find_publisher_shm_data_file(pub_id: u128) -> Result<std::path::PathBuf, String> {
        let suffix = format!("_{pub_id}.data");
        let entries = std::fs::read_dir("/dev/shm").map_err(|e| format!("read_dir: {e}"))?;
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                if name.ends_with(&suffix) {
                    return Ok(entry.path());
                }
            }
        }
        Err(format!("data segment ending with `{suffix}` not found"))
    }

    #[allow(unsafe_code)]
    fn read_header_raw_bytes(header: &UProtocolShmHeader) -> [u8; crate::header::HEADER_SIZE] {
        let mut out = [0u8; crate::header::HEADER_SIZE];
        let src = core::ptr::from_ref(header).cast::<u8>();
        for (i, dst) in out.iter_mut().enumerate() {
            // SAFETY: `i < HEADER_SIZE == size_of::<UProtocolShmHeader>()` and `header` is a
            // live padding-free `#[repr(C)]` POD value; reading each byte via `read_volatile`
            // stays within bounds and avoids compiler caching across volatile scrubs.
            *dst = unsafe { core::ptr::read_volatile(src.add(i)) };
        }
        out
    }

    fn make_nonzero_header() -> UProtocolShmHeader {
        UProtocolShmHeader {
            version: 0x55,
            reserved: [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77],
            metadata_len: 0x0102_0304_0506_0708,
            payload_offset: 0x1112_1314_1516_1718,
            payload_len: 0x2122_2324_2526_2728,
            alignment: 0xA1A2_A3A4_A5A6_A7A8,
        }
    }

    #[test]
    fn volatile_zero_bytes_wipes_all_alignments_lengths_and_tail_bytes() {
        const SENTINEL: u8 = 0xA5;
        #[repr(C, align(16))]
        struct AlignedBuf([u8; 128]);

        for offset in 0usize..16 {
            for len in 0usize..=80 {
                let mut buf = AlignedBuf([SENTINEL; 128]);
                let end = offset.wrapping_add(len);
                let written_len = len / 2;
                if let Some(target) = buf.0.get_mut(offset..end) {
                    if let Some((used, tail)) = target.split_at_mut_checked(written_len) {
                        used.fill(0xDE);
                        tail.fill(0xAD);
                    }
                    volatile_zero_bytes(target);
                }

                if let Some(head) = buf.0.get(..offset) {
                    assert!(
                        head.iter().all(|&b| b == SENTINEL),
                        "head sentinel clobbered at offset={offset} len={len}"
                    );
                }
                if let Some(wiped) = buf.0.get(offset..end) {
                    assert!(
                        wiped.iter().all(|&b| b == 0),
                        "non-zero byte remained after volatile_zero_bytes at offset={offset} len={len}"
                    );
                }
                if let Some(after) = buf.0.get(end..) {
                    assert!(
                        after.iter().all(|&b| b == SENTINEL),
                        "tail sentinel clobbered at offset={offset} len={len}"
                    );
                }
            }
        }
    }

    #[test]
    fn volatile_zero_header_wipes_all_40_bytes_on_aligned_buffer() {
        #[repr(C, align(8))]
        struct AlignedHeader(UProtocolShmHeader);

        let mut aligned = AlignedHeader(make_nonzero_header());
        assert_eq!(
            core::ptr::from_ref(&aligned.0).align_offset(crate::header::HEADER_ALIGN),
            0
        );

        let before = read_header_raw_bytes(&aligned.0);
        assert!(before.iter().all(|&b| b != 0));

        volatile_zero_header(&mut aligned.0);

        let after = read_header_raw_bytes(&aligned.0);
        assert_eq!(after, [0u8; crate::header::HEADER_SIZE]);
        assert_eq!(aligned.0, UProtocolShmHeader::default());
    }

    #[test]
    #[allow(unsafe_code)]
    fn abort_and_presend_refusal_volatile_scrub_recycled_slot_and_header_in_live_shm(
    ) -> Result<(), String> {
        let root = temp_root("abort-scrub");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/abort_scrub", 64, 96)
            .with_root_path(&root)
            .with_max_publishers(1)
            .with_max_subscribers(1)
            .with_max_loaned_samples(1)
            .with_subscriber_max_buffer_size(1)
            .with_subscriber_max_borrowed_samples(1);

        let result = (|| -> Result<(), String> {
            let mut sub = TestSub::<1, 64>::open_or_create(&cfg, codec, TransportOrigin(601))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<1, 64>::open_or_create(&cfg, codec, TransportOrigin(602))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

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

            let pub_id = pub_port.publisher.id().value();
            let shm_path = find_publisher_shm_data_file(pub_id)?;

            let pid_seed = u8::try_from(std::process::id() & 0x7F).unwrap_or(1) | 0x01;
            let mut canary_payload = [0u8; 96];
            for (idx, b) in canary_payload.iter_mut().enumerate() {
                let tag = if idx < 16 { 0x41u8 } else { 0x83u8 };
                let raw = u8::try_from(idx.wrapping_mul(11).wrapping_add(usize::from(tag)) & 0xFF)
                    .unwrap_or(1);
                *b = (raw ^ pid_seed) | 0x01;
            }
            assert!(canary_payload.iter().all(|&b| b != 0));

            let hdr = UAttributesRef::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("hdr: {e}"))?
            .with_encoding(EncodingId(1));
            let encoded_meta = encode_test_meta(&hdr)?;
            let meta_len = encoded_meta.len();
            let total_len = meta_len.wrapping_add(canary_payload.len());
            let mut full_canary = vec::Vec::with_capacity(total_len);
            full_canary.extend_from_slice(&encoded_meta);
            full_canary.extend_from_slice(&canary_payload);

            let frame_meta =
                FrameMetaRef::for_len(&hdr, Some(canary_payload.len()), WireFormatId(1))
                    .map_err(|e| format!("frame_meta: {e}"))?;

            let nonzero_hdr = make_nonzero_header();
            let hdr_bytes = read_header_raw_bytes(&nonzero_hdr);
            assert!(hdr_bytes.iter().all(|&b| b != 0));

            // Observation A: `Tx::abort` volatile-scrubs BOTH the 40-byte header AND all loaned
            // metadata + payload bytes in `/dev/shm` immediately.
            let res = pub_port
                .reserve(tx_route, &frame_meta, Some(&encoded_meta))
                .map_err(|e| format!("reserve: {e}"))?;
            pub_port
                .slot_mut(&res)
                .map_err(|e| format!("slot_mut: {e}"))?
                .copy_from_slice(&canary_payload);
            let orig_payload_addr: usize;
            {
                let loan = pub_port
                    .loans
                    .first_mut()
                    .and_then(Option::as_mut)
                    .ok_or_else(|| String::from("missing loan"))?;
                let raw_sample = loan
                    .sample
                    .as_mut()
                    .ok_or_else(|| String::from("missing raw sample"))?;
                *raw_sample.user_header_mut() = WireShmHeader(nonzero_hdr);
                orig_payload_addr = raw_sample.payload().as_ptr().addr();
            }

            let shm_before = std::fs::read(&shm_path).map_err(|e| format!("read shm: {e}"))?;
            let hdr_offset = find_subslice(&shm_before, &hdr_bytes)
                .ok_or_else(|| String::from("hdr canary not found before abort"))?;
            let payload_offset = find_subslice(&shm_before, &full_canary)
                .ok_or_else(|| String::from("payload canary not found before abort"))?;
            assert!(hdr_offset < payload_offset);

            pub_port
                .abort(res)
                .map_err(|e| format!("abort failed: {e}"))?;
            assert_eq!(sub.poll(rx_route, sub.drain_mark()), Ok(None));

            let shm_after = std::fs::read(&shm_path).map_err(|e| format!("read shm after: {e}"))?;
            let wiped_hdr = shm_after
                .get(hdr_offset..hdr_offset.saturating_add(crate::header::HEADER_SIZE))
                .ok_or_else(|| String::from("hdr_offset oob"))?;
            assert_eq!(wiped_hdr, &[0u8; crate::header::HEADER_SIZE]);
            let wiped_payload = shm_after
                .get(payload_offset..payload_offset.saturating_add(total_len))
                .ok_or_else(|| String::from("payload_offset oob"))?;
            assert_eq!(wiped_payload, vec![0u8; total_len].as_slice());
            assert!(find_subslice(&shm_after, &full_canary).is_none());
            assert!(find_subslice(&shm_after, &hdr_bytes).is_none());

            // Observation B: Raw LIFO `loan_slice_uninit` reuses exact chunk and sees all zeroes.
            {
                let reloan = pub_port
                    .publisher
                    .loan_slice_uninit(total_len)
                    .map_err(|_| String::from("reloan uninit"))?;
                let reloan_slice = reloan.payload();
                assert_eq!(reloan_slice.as_ptr().addr(), orig_payload_addr);
                for (idx, cell) in reloan_slice.iter().enumerate() {
                    // SAFETY: This exact SHM chunk was initialized and volatile-zeroed above.
                    let byte = unsafe { core::ptr::read_volatile(cell.as_ptr()) };
                    assert_eq!(byte, 0, "recycled uninit byte {idx} was not zeroed");
                }
            }

            // Observation C: Pre-send `Tx::commit` error (oversized `written`) volatile-scrubs slot.
            let res_bad = pub_port
                .reserve(tx_route, &frame_meta, Some(&encoded_meta))
                .map_err(|e| format!("reserve bad: {e}"))?;
            pub_port
                .slot_mut(&res_bad)
                .map_err(|e| format!("slot_mut bad: {e}"))?
                .copy_from_slice(&canary_payload);
            let commit_err = pub_port
                .commit(res_bad, Some(97))
                .err()
                .ok_or_else(|| String::from("oversized commit must fail"))?;
            assert_eq!(commit_err.status(), UStatusCode::INVALID_ARGUMENT);
            assert_eq!(commit_err.exposure(), CommitExposure::NotExposed);
            assert_eq!(sub.poll(rx_route, sub.drain_mark()), Ok(None));
            let shm_after_err =
                std::fs::read(&shm_path).map_err(|e| format!("read shm err: {e}"))?;
            assert!(find_subslice(&shm_after_err, &full_canary).is_none());

            // Observation D: Sent sample is never scrubbed even when another reservation aborts.
            let sent_payload = [0x7Eu8; 96];
            let res_sent = pub_port
                .reserve(tx_route, &frame_meta, Some(&encoded_meta))
                .map_err(|e| format!("reserve sent: {e}"))?;
            pub_port
                .slot_mut(&res_sent)
                .map_err(|e| format!("slot_mut sent: {e}"))?
                .copy_from_slice(&sent_payload);
            pub_port
                .commit(res_sent, Some(96))
                .map_err(|e| format!("commit sent: {e}"))?;

            let rx_lease = sub
                .poll(rx_route, sub.drain_mark())
                .map_err(|e| format!("poll sent: {e}"))?
                .ok_or_else(|| String::from("missing sent frame"))?;
            let res_abort = pub_port
                .reserve(tx_route, &frame_meta, Some(&encoded_meta))
                .map_err(|e| format!("reserve abort: {e}"))?;
            pub_port
                .slot_mut(&res_abort)
                .map_err(|e| format!("slot_mut abort: {e}"))?
                .fill(0xDD);
            pub_port
                .abort(res_abort)
                .map_err(|e| format!("abort while borrowed: {e}"))?;

            assert_eq!(sub.metadata_bytes(&rx_lease), Ok(Some(&encoded_meta[..])));
            assert_eq!(sub.payload(&rx_lease), Ok(Some(&sent_payload[..])));
            assert_eq!(
                sub.release(rx_lease),
                Ok(ReleaseOutcome::SharedRelinquished)
            );

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn copy_payload_into_and_held_payload_ignore_post_poll_element_count_mutation(
    ) -> Result<(), String> {
        use std::io::{Seek, SeekFrom, Write};

        let root = temp_root("post-poll-elem-count");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/post_poll_elem_count", 64, 64)
            .with_root_path(&root)
            .with_payload_alignment(16)
            .with_max_publishers(1)
            .with_max_subscribers(1)
            .with_max_loaned_samples(1)
            .with_subscriber_max_buffer_size(2)
            .with_subscriber_max_borrowed_samples(2);

        let result = (|| -> Result<(), String> {
            let mut sub = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(701))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(702))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_route = pub_port
                .prepare_tx(
                    spec,
                    RouteSetup::new(
                        AdmissionPath::DirectTrustedSealed,
                        RouteDirection::SendOnly,
                        16,
                        64,
                    )
                    .map_err(|e| format!("tx setup: {e}"))?,
                )
                .map_err(|e| format!("prepare_tx: {e}"))?;

            let pub_id = pub_port.publisher.id().value();
            let shm_path = find_publisher_shm_data_file(pub_id)?;
            let pub_id_lo = u64::try_from(pub_id & u128::from(u64::MAX))
                .map_err(|_| String::from("pub_id_lo"))?;
            let pub_id_hi = u64::try_from(pub_id >> 64).map_err(|_| String::from("pub_id_hi"))?;

            let hdr = UAttributesRef::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("hdr: {e}"))?
            .with_encoding(EncodingId(1));
            let encoded_meta = encode_test_meta(&hdr)?;
            let payload_offset = checked_align_up(encoded_meta.len(), 16)
                .ok_or_else(|| String::from("align overflow"))?;

            let mut payload = [0u8; 32];
            for (idx, b) in payload.iter_mut().enumerate() {
                *b = u8::try_from((idx.wrapping_mul(7).wrapping_add(0x31)) & 0xFF).unwrap_or(1)
                    | 0x01;
            }
            let total_len = payload_offset
                .checked_add(payload.len())
                .ok_or_else(|| String::from("total_len overflow"))?;
            let total_len_u64 =
                u64::try_from(total_len).map_err(|_| String::from("total_len u64"))?;
            let meta_len_u64 =
                u64::try_from(encoded_meta.len()).map_err(|_| String::from("meta_len u64"))?;
            let payload_offset_u64 =
                u64::try_from(payload_offset).map_err(|_| String::from("payload_offset u64"))?;
            let payload_len_u64 =
                u64::try_from(payload.len()).map_err(|_| String::from("payload_len u64"))?;

            let v0_hdr_bytes =
                UProtocolShmHeader::new(meta_len_u64, payload_offset_u64, payload_len_u64, 16)
                    .to_native_bytes();
            let mut expected_hdr_window = vec::Vec::with_capacity(32 + crate::header::HEADER_SIZE);
            expected_hdr_window.extend_from_slice(&pub_id_lo.to_ne_bytes());
            expected_hdr_window.extend_from_slice(&pub_id_hi.to_ne_bytes());
            expected_hdr_window.extend_from_slice(&total_len_u64.to_ne_bytes());
            expected_hdr_window.extend_from_slice(&0u64.to_ne_bytes());
            expected_hdr_window.extend_from_slice(&v0_hdr_bytes);

            let frame_meta = FrameMetaRef::for_len(&hdr, Some(payload.len()), WireFormatId(1))
                .map_err(|e| format!("frame_meta: {e}"))?;
            let payload_u32 = u32::try_from(payload.len()).map_err(|_| String::from("len u32"))?;

            for path in [
                AdmissionPath::SnapshotUntrustedWriter,
                AdmissionPath::DirectTrustedSealed,
            ] {
                let rx_route = sub
                    .prepare_rx(
                        spec,
                        RouteSetup::new(path, RouteDirection::ReceiveOnly, 16, 64)
                            .map_err(|e| format!("rx setup ({path:?}): {e}"))?,
                    )
                    .map_err(|e| format!("prepare_rx ({path:?}): {e}"))?;

                let res = pub_port
                    .reserve(tx_route, &frame_meta, Some(&encoded_meta))
                    .map_err(|e| format!("reserve ({path:?}): {e}"))?;
                pub_port
                    .slot_mut(&res)
                    .map_err(|e| format!("slot_mut ({path:?}): {e}"))?
                    .copy_from_slice(&payload);
                pub_port
                    .commit(res, Some(payload_u32))
                    .map_err(|e| format!("commit ({path:?}): {e}"))?;

                let lease = sub
                    .poll(rx_route, sub.drain_mark())
                    .map_err(|e| format!("poll ({path:?}): {e}"))?
                    .ok_or_else(|| format!("missing frame ({path:?})"))?;

                let shm_bytes = std::fs::read(&shm_path).map_err(|e| format!("read shm: {e}"))?;
                let win_offset = find_subslice(&shm_bytes, &expected_hdr_window)
                    .ok_or_else(|| format!("chunk header window not found in shm ({path:?})"))?;
                if let Some(after) = shm_bytes.get(win_offset.saturating_add(1)..) {
                    assert!(
                        find_subslice(after, &expected_hdr_window).is_none(),
                        "expected unique chunk header window in shm"
                    );
                }
                let elem_count_offset = win_offset
                    .checked_add(16)
                    .ok_or_else(|| String::from("elem_count_offset overflow"))?;
                let elem_count_offset_u64 = u64::try_from(elem_count_offset)
                    .map_err(|_| String::from("elem_count_offset u64"))?;

                // Mutate `Header::number_of_elements` to 0 in `/dev/shm/*.data` AFTER `poll`
                // validated and issued `lease`.
                {
                    let mut file = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&shm_path)
                        .map_err(|e| format!("open shm rw: {e}"))?;
                    file.seek(SeekFrom::Start(elem_count_offset_u64))
                        .map_err(|e| format!("seek shm: {e}"))?;
                    file.write_all(&0u64.to_ne_bytes())
                        .map_err(|e| format!("write mutated element count: {e}"))?;
                }

                match path {
                    AdmissionPath::SnapshotUntrustedWriter => {
                        assert_eq!(sub.payload(&lease), Err(UStatusCode::FAILED_PRECONDITION));
                    }
                    AdmissionPath::DirectTrustedSealed => {
                        assert_eq!(
                            sub.payload(&lease),
                            Ok(Some(&payload[..])),
                            "Held Rx::payload must use poll-validated pointer/len without re-reading element count"
                        );
                    }
                }

                let mut out = [0u8; 32];
                assert_eq!(
                    sub.copy_payload_into(&lease, &mut out),
                    Ok(Some(payload.len())),
                    "Rx::copy_payload_into ({path:?}) must copy from poll-validated pointer without re-reading element count"
                );
                assert_eq!(out, payload);

                // Restore original element count before releasing the sample.
                {
                    let mut file = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&shm_path)
                        .map_err(|e| format!("open shm restore: {e}"))?;
                    file.seek(SeekFrom::Start(elem_count_offset_u64))
                        .map_err(|e| format!("seek shm restore: {e}"))?;
                    file.write_all(&total_len_u64.to_ne_bytes())
                        .map_err(|e| format!("restore element count: {e}"))?;
                }

                assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));
                sub.retire_rx(rx_route)
                    .map_err(|e| format!("retire_rx ({path:?}): {e}"))?;
            }

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn retire_rx_drains_all_queued_frames_across_multiple_publishers() -> Result<(), String> {
        let root = temp_root("retire-multi-pub");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/retire_multi_pub", 64, 64)
            .with_root_path(&root)
            .with_max_publishers(2)
            .with_max_subscribers(1)
            .with_max_loaned_samples(2)
            .with_subscriber_max_buffer_size(4)
            .with_subscriber_max_borrowed_samples(2);

        let result = (|| -> Result<(), String> {
            let mut sub = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(710))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub1 = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(711))
                .map_err(|e| format!("pub1: {e}"))?;
            let mut pub2 = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(712))
                .map_err(|e| format!("pub2: {e}"))?;
            pub1.update_connections()
                .map_err(|e| format!("pub1 connect: {e}"))?;
            pub2.update_connections()
                .map_err(|e| format!("pub2 connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;
            let tx1 = pub1
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare tx1: {e}"))?;
            let tx2 = pub2
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare tx2: {e}"))?;
            let rx1 = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare rx1: {e}"))?;

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            // Queue 4 frames from each of 2 publishers (8 total > buffer_size == 4).
            for body in [&b"p1-0"[..], &b"p1-1"[..], &b"p1-2"[..], &b"p1-3"[..]] {
                pub1.send(tx1, &make_msg(body)?, WireFormatId(1))
                    .map_err(|e| format!("pub1 send: {e}"))?;
            }
            for body in [&b"p2-0"[..], &b"p2-1"[..], &b"p2-2"[..], &b"p2-3"[..]] {
                pub2.send(tx2, &make_msg(body)?, WireFormatId(1))
                    .map_err(|e| format!("pub2 send: {e}"))?;
            }

            sub.retire_rx(rx1).map_err(|e| format!("retire rx1: {e}"))?;

            let rx2 = sub
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare rx2: {e}"))?;
            assert_eq!(
                sub.poll(rx2, sub.drain_mark()),
                Ok(None),
                "retire_rx must discard all 8 queued pre-retire frames across both publishers"
            );

            // Fresh post-retire traffic still delivers cleanly.
            pub1.send(tx1, &make_msg(b"post-retire")?, WireFormatId(1))
                .map_err(|e| format!("pub1 post send: {e}"))?;
            let lease = sub
                .poll(rx2, sub.drain_mark())
                .map_err(|e| format!("poll post-retire: {e}"))?
                .ok_or_else(|| String::from("missing post-retire frame"))?;
            assert_eq!(sub.payload(&lease), Ok(Some(&b"post-retire"[..])));
            assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn retire_rx_drains_expired_and_active_publisher_queues_on_replacement() -> Result<(), String> {
        let root = temp_root("retire-replace");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/retire_replacement", 64, 64)
            .with_root_path(&root)
            .with_max_publishers(1)
            .with_max_subscribers(1)
            .with_max_loaned_samples(2)
            .with_subscriber_max_buffer_size(2)
            .with_subscriber_max_borrowed_samples(2);

        let result = (|| -> Result<(), String> {
            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;

            let mut rx = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(750))
                .map_err(|e| format!("rx: {e}"))?;
            let old_route = rx
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare old_route: {e}"))?;
            let old_mark = rx.drain_mark();

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            // Publisher 1 fills the 2-frame buffer and drops, placing its unread queue into
            // `iceoryx2`'s `to_be_removed_connections`.
            {
                let mut pub1 = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(751))
                    .map_err(|e| format!("pub1: {e}"))?;
                pub1.update_connections()
                    .map_err(|e| format!("pub1 connect: {e}"))?;
                rx.update_connections()
                    .map_err(|e| format!("rx connect pub1: {e}"))?;
                let tx1 = pub1
                    .prepare_tx(spec, tx_setup)
                    .map_err(|e| format!("prepare tx1: {e}"))?;
                for body in [&b"expired-1"[..], &b"expired-2"[..]] {
                    pub1.send(tx1, &make_msg(body)?, WireFormatId(1))
                        .map_err(|e| format!("pub1 send: {e}"))?;
                }
                assert_eq!(rx.has_samples(), Ok(true));
            }

            // Publisher 2 replaces publisher 1 (`max_publishers == 1`) and queues 2 more frames.
            let mut pub2 = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(752))
                .map_err(|e| format!("pub2: {e}"))?;
            pub2.update_connections()
                .map_err(|e| format!("pub2 connect: {e}"))?;
            rx.update_connections()
                .map_err(|e| format!("rx connect pub2: {e}"))?;
            let tx2 = pub2
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare tx2: {e}"))?;
            for body in [&b"current-1"[..], &b"current-2"[..]] {
                pub2.send(tx2, &make_msg(body)?, WireFormatId(1))
                    .map_err(|e| format!("pub2 send: {e}"))?;
            }
            assert_eq!(rx.has_samples(), Ok(true));
            assert_eq!(
                rx.drain_profile(old_route),
                Ok(DrainProfile::BoundedCount { max_frames: 2 })
            );

            // `retire_rx` must drain all 4 frames across expired + active connections.
            assert_eq!(rx.retire_rx(old_route), Ok(()));
            assert_eq!(rx.has_samples(), Ok(false));
            // Idempotent re-retire and foreign/unadmitted handle refusal remain intact.
            assert_eq!(rx.retire_rx(old_route), Ok(()));
            assert_eq!(
                rx.retire_rx(RouteHandle::new(TransportOrigin(999), 0, 0)),
                Err(UStatusCode::NOT_FOUND)
            );
            assert_eq!(
                rx.retire_rx(RouteHandle::new(TransportOrigin(750), 0, 99)),
                Err(UStatusCode::NOT_FOUND)
            );

            let new_route = rx
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare new_route: {e}"))?;
            assert_ne!(old_route, new_route);
            assert_eq!(rx.poll(new_route, old_mark), Ok(None));
            assert_eq!(
                rx.poll(old_route, rx.drain_mark()),
                Err(UStatusCode::NOT_FOUND)
            );

            let mut pre_retire_seen = 0usize;
            for _ in 0..5 {
                let Some(lease) = rx
                    .poll(new_route, rx.drain_mark())
                    .map_err(|e| format!("poll new_route: {e}"))?
                else {
                    break;
                };
                pre_retire_seen = pre_retire_seen.wrapping_add(1);
                assert_eq!(rx.release(lease), Ok(ReleaseOutcome::SharedRelinquished));
            }
            assert_eq!(
                pre_retire_seen, 0,
                "retire_rx reported success but fresh route received {pre_retire_seen} pre-retirement frames"
            );

            // Post-retirement traffic from publisher 2 delivers cleanly on the fresh route.
            pub2.send(tx2, &make_msg(b"post-replace")?, WireFormatId(1))
                .map_err(|e| format!("pub2 post send: {e}"))?;
            let lease = rx
                .poll(new_route, rx.drain_mark())
                .map_err(|e| format!("poll post-replace: {e}"))?
                .ok_or_else(|| String::from("missing post-replace frame"))?;
            assert_eq!(rx.payload(&lease), Ok(Some(&b"post-replace"[..])));
            assert_eq!(rx.release(lease), Ok(ReleaseOutcome::SharedRelinquished));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn retire_rx_fails_closed_when_borrow_limited_and_succeeds_after_release() -> Result<(), String>
    {
        let root = temp_root("retire-borrow-limit");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/retire_borrow_limited", 64, 64)
            .with_root_path(&root)
            .with_max_publishers(1)
            .with_max_subscribers(1)
            .with_max_loaned_samples(2)
            .with_subscriber_max_buffer_size(2)
            .with_subscriber_max_borrowed_samples(1);

        let result = (|| -> Result<(), String> {
            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;

            let mut rx = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(753))
                .map_err(|e| format!("rx: {e}"))?;
            let mut pub1 = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(754))
                .map_err(|e| format!("pub1: {e}"))?;
            pub1.update_connections()
                .map_err(|e| format!("pub1 connect: {e}"))?;
            rx.update_connections()
                .map_err(|e| format!("rx connect: {e}"))?;

            let tx1 = pub1
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare tx1: {e}"))?;
            let rx_route = rx
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare rx_route: {e}"))?;

            let make_msg = |body: &'static [u8]| -> Result<UMessage<'_>, String> {
                Ok(UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), body))
            };

            // Queue 2 frames, borrow 1 (saturating `subscriber_max_borrowed_samples == 1`) while
            // the 2nd frame remains unread in the same connection queue.
            pub1.send(tx1, &make_msg(b"held-1")?, WireFormatId(1))
                .map_err(|e| format!("send held-1: {e}"))?;
            pub1.send(tx1, &make_msg(b"queued-2")?, WireFormatId(1))
                .map_err(|e| format!("send queued-2: {e}"))?;
            let held = rx
                .poll(rx_route, rx.drain_mark())
                .map_err(|e| format!("poll held-1: {e}"))?
                .ok_or_else(|| String::from("expected held-1"))?;
            assert_eq!(rx.payload(&held), Ok(Some(&b"held-1"[..])));
            assert_eq!(rx.has_samples(), Ok(true));

            // `retire_rx` must fail closed with `RESOURCE_EXHAUSTED` and keep `rx_route` active.
            assert_eq!(
                rx.retire_rx(rx_route),
                Err(UStatusCode::RESOURCE_EXHAUSTED),
                "borrow-limited retire_rx with unread queued samples must fail closed"
            );
            assert_eq!(
                rx.drain_profile(rx_route),
                Ok(DrainProfile::BoundedCount { max_frames: 2 }),
                "failed retire_rx must keep rx_route active"
            );
            assert_eq!(
                rx.prepare_rx(spec, rx_setup),
                Err(UStatusCode::RESOURCE_EXHAUSTED),
                "active route must not be cleared on failed retire_rx"
            );
            assert_eq!(rx.has_samples(), Ok(true));
            assert_eq!(rx.payload(&held), Ok(Some(&b"held-1"[..])));

            // Releasing the held lease lets retrying `retire_rx(rx_route)` drain `queued-2` and
            // commit retirement cleanly.
            assert_eq!(rx.release(held), Ok(ReleaseOutcome::SharedRelinquished));
            assert_eq!(rx.retire_rx(rx_route), Ok(()));
            assert_eq!(rx.has_samples(), Ok(false));
            assert_eq!(rx.retire_rx(rx_route), Ok(()));

            let rx_route_2 = rx
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare rx_route_2: {e}"))?;
            assert_ne!(rx_route, rx_route_2);
            assert_eq!(
                rx.poll(rx_route_2, rx.drain_mark()),
                Ok(None),
                "fresh route after retried retire_rx must see 0 pre-retirement frames"
            );

            // Also verify the borrow-limited case on an expired publisher connection.
            pub1.send(tx1, &make_msg(b"exp-held-1")?, WireFormatId(1))
                .map_err(|e| format!("send exp-held-1: {e}"))?;
            pub1.send(tx1, &make_msg(b"exp-queued-2")?, WireFormatId(1))
                .map_err(|e| format!("send exp-queued-2: {e}"))?;
            let exp_held = rx
                .poll(rx_route_2, rx.drain_mark())
                .map_err(|e| format!("poll exp-held-1: {e}"))?
                .ok_or_else(|| String::from("expected exp-held-1"))?;
            assert_eq!(rx.payload(&exp_held), Ok(Some(&b"exp-held-1"[..])));
            drop(pub1);
            rx.update_connections()
                .map_err(|e| format!("rx update after pub1 drop: {e}"))?;
            assert_eq!(rx.has_samples(), Ok(true));

            assert_eq!(
                rx.retire_rx(rx_route_2),
                Err(UStatusCode::RESOURCE_EXHAUSTED),
                "borrow-limited expired connection with unread samples must fail closed"
            );
            assert_eq!(
                rx.drain_profile(rx_route_2),
                Ok(DrainProfile::BoundedCount { max_frames: 2 })
            );
            assert_eq!(rx.release(exp_held), Ok(ReleaseOutcome::SharedRelinquished));
            assert_eq!(rx.retire_rx(rx_route_2), Ok(()));
            assert_eq!(rx.has_samples(), Ok(false));

            let rx_route_3 = rx
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare rx_route_3: {e}"))?;
            assert_ne!(rx_route_2, rx_route_3);
            assert_eq!(rx.poll(rx_route_3, rx.drain_mark()), Ok(None));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn retire_rx_succeeds_with_held_lease_when_queue_is_empty() -> Result<(), String> {
        let root = temp_root("retire-held-empty");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/retire_held_empty", 64, 64)
            .with_root_path(&root)
            .with_max_publishers(1)
            .with_max_subscribers(1)
            .with_max_loaned_samples(2)
            .with_subscriber_max_buffer_size(2)
            .with_subscriber_max_borrowed_samples(1);

        let result = (|| -> Result<(), String> {
            let tx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::SendOnly,
                1,
                64,
            )
            .map_err(|e| format!("tx setup: {e}"))?;
            let rx_setup = RouteSetup::new(
                AdmissionPath::DirectTrustedSealed,
                RouteDirection::ReceiveOnly,
                1,
                64,
            )
            .map_err(|e| format!("rx setup: {e}"))?;

            let mut rx = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(755))
                .map_err(|e| format!("rx: {e}"))?;
            let mut pub1 = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(756))
                .map_err(|e| format!("pub1: {e}"))?;
            pub1.update_connections()
                .map_err(|e| format!("pub1 connect: {e}"))?;
            rx.update_connections()
                .map_err(|e| format!("rx connect: {e}"))?;

            let tx1 = pub1
                .prepare_tx(spec, tx_setup)
                .map_err(|e| format!("prepare tx1: {e}"))?;
            let rx_route = rx
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare rx_route: {e}"))?;

            let msg = UMessage::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("msg: {e}"))?
            .with_payload(EncodingId(1), b"only-frame");
            pub1.send(tx1, &msg, WireFormatId(1))
                .map_err(|e| format!("send only-frame: {e}"))?;

            // Saturate `subscriber_max_borrowed_samples == 1` while leaving the queue empty.
            let held = rx
                .poll(rx_route, rx.drain_mark())
                .map_err(|e| format!("poll only-frame: {e}"))?
                .ok_or_else(|| String::from("expected only-frame"))?;
            assert_eq!(rx.payload(&held), Ok(Some(&b"only-frame"[..])));
            assert_eq!(rx.has_samples(), Ok(false));

            // With an empty queue, `receive()` returns `Ok(None)` and `retire_rx` succeeds cleanly.
            assert_eq!(rx.retire_rx(rx_route), Ok(()));
            assert_eq!(rx.retire_rx(rx_route), Ok(()));
            assert_eq!(
                rx.retire_rx(RouteHandle::new(TransportOrigin(998), 0, 0)),
                Err(UStatusCode::NOT_FOUND)
            );
            assert_eq!(rx.payload(&held), Ok(Some(&b"only-frame"[..])));
            assert_eq!(rx.release(held), Ok(ReleaseOutcome::SharedRelinquished));

            let rx_route_2 = rx
                .prepare_rx(spec, rx_setup)
                .map_err(|e| format!("prepare rx_route_2: {e}"))?;
            assert_ne!(rx_route, rx_route_2);
            assert_eq!(rx.poll(rx_route_2, rx.drain_mark()), Ok(None));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn bounded_partial_commit_zeroes_dirty_tail_bytes_in_live_shm() -> Result<(), String> {
        let root = temp_root("dirty-tail");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/dirty_tail", 64, 64)
            .with_root_path(&root)
            .with_payload_alignment(16)
            .with_max_publishers(1)
            .with_max_subscribers(1)
            .with_max_loaned_samples(1)
            .with_subscriber_max_buffer_size(2)
            .with_subscriber_max_borrowed_samples(2);

        let result = (|| -> Result<(), String> {
            let mut sub = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(720))
                .map_err(|e| format!("sub: {e}"))?;
            let mut pub_port = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(721))
                .map_err(|e| format!("pub: {e}"))?;
            pub_port
                .update_connections()
                .map_err(|e| format!("pub connect: {e}"))?;
            sub.update_connections()
                .map_err(|e| format!("sub connect: {e}"))?;

            let tx_route = pub_port
                .prepare_tx(
                    spec,
                    RouteSetup::new(
                        AdmissionPath::DirectTrustedSealed,
                        RouteDirection::SendOnly,
                        16,
                        64,
                    )
                    .map_err(|e| format!("tx setup: {e}"))?
                    .with_sizing(PayloadSizing::Bounded),
                )
                .map_err(|e| format!("prepare_tx: {e}"))?;
            let rx_route = sub
                .prepare_rx(
                    spec,
                    RouteSetup::new(
                        AdmissionPath::DirectTrustedSealed,
                        RouteDirection::ReceiveOnly,
                        16,
                        64,
                    )
                    .map_err(|e| format!("rx setup: {e}"))?,
                )
                .map_err(|e| format!("prepare_rx: {e}"))?;

            let pub_id = pub_port.publisher.id().value();
            let shm_path = find_publisher_shm_data_file(pub_id)?;

            let hdr = UAttributesRef::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("hdr: {e}"))?
            .with_encoding(EncodingId(1));
            let encoded_meta = encode_test_meta(&hdr)?;
            let payload_offset = checked_align_up(encoded_meta.len(), 16)
                .ok_or_else(|| String::from("align overflow"))?;
            let gap_len = payload_offset.saturating_sub(encoded_meta.len());
            assert!(
                gap_len > 0,
                "expected non-empty alignment gap for 16-byte aligned test frame"
            );

            let cap_meta = FrameMetaRef::for_len(&hdr, Some(32), WireFormatId(1))
                .map_err(|e| format!("cap_meta: {e}"))?;
            let res = pub_port
                .reserve(tx_route, &cap_meta, Some(&encoded_meta))
                .map_err(|e| format!("reserve: {e}"))?;

            let dirty_tail = [0xDBu8; 27];
            {
                let slot = pub_port
                    .slot_mut(&res)
                    .map_err(|e| format!("slot_mut: {e}"))?;
                assert_eq!(slot.len(), 32);
                slot.fill(0xDB);
                if let Some(head) = slot.get_mut(..5) {
                    head.copy_from_slice(b"short");
                }
            }

            // Confirm the dirty tail bytes exist in live SHM before commit.
            let shm_before =
                std::fs::read(&shm_path).map_err(|e| format!("read shm before: {e}"))?;
            assert!(
                find_subslice(&shm_before, &dirty_tail).is_some(),
                "dirty tail sentinel should be present in SHM before commit"
            );

            pub_port
                .commit(res, Some(5))
                .map_err(|e| format!("commit partial: {e}"))?;

            let lease = sub
                .poll(rx_route, sub.drain_mark())
                .map_err(|e| format!("poll partial: {e}"))?
                .ok_or_else(|| String::from("missing partial frame"))?;
            assert_eq!(
                sub.metadata_bytes(&lease),
                Ok(Some(encoded_meta.as_slice()))
            );
            assert_eq!(sub.payload(&lease), Ok(Some(&b"short"[..])));

            let mut expected_region = vec::Vec::with_capacity(payload_offset + 32);
            expected_region.extend_from_slice(&encoded_meta);
            expected_region.resize(payload_offset, 0u8);
            expected_region.extend_from_slice(b"short");
            expected_region.extend_from_slice(&[0u8; 27]);

            let shm_after = std::fs::read(&shm_path).map_err(|e| format!("read shm after: {e}"))?;
            assert!(
                find_subslice(&shm_after, &expected_region).is_some(),
                "committed Bounded partial frame must zero both alignment gap and 27-byte dirty tail in SHM"
            );
            assert!(
                find_subslice(&shm_after, &dirty_tail).is_none(),
                "dirty tail bytes must not remain in SHM after partial Bounded commit"
            );

            assert_eq!(sub.release(lease), Ok(ReleaseOutcome::SharedRelinquished));
            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn existing_service_with_nonzero_history_size_is_refused_fail_closed() -> Result<(), String> {
        let root = temp_root("nonzero-history");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;

        let result = (|| -> Result<(), String> {
            let mut iox_cfg = Config::default();
            let root_path =
                Path::new(root.as_bytes()).map_err(|_| String::from("bad root path"))?;
            iox_cfg.global.set_root_path(&root_path);
            let raw_node = NodeBuilder::new()
                .config(&iox_cfg)
                .signal_handling_mode(SignalHandlingMode::Disabled)
                .create::<ipc::Service>()
                .map_err(|_| String::from("raw node"))?;

            // Create an external service with `history_size = 4` and publish a pre-open frame
            // before our binding opens the service.
            let hist_svc_name = "uprotocol/v0/unit/nonzero_history_service";
            let raw_hist_name =
                ServiceName::new(hist_svc_name).map_err(|_| String::from("hist svc name"))?;
            let align1 = Alignment::new(1).ok_or_else(|| String::from("align 1"))?;
            let hist_svc = raw_node
                .service_builder(&raw_hist_name)
                .publish_subscribe::<[u8]>()
                .user_header::<WireShmHeader>()
                .payload_alignment(align1)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .history_size(4)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| String::from("create hist svc"))?;

            let raw_pub = hist_svc
                .publisher_builder()
                .initial_max_slice_len(128)
                .allocation_strategy(AllocationStrategy::Static)
                .create()
                .map_err(|_| String::from("create hist raw pub"))?;
            let hdr = UAttributesRef::publish(
                TEST_UUID,
                TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
            )
            .map_err(|e| format!("hdr: {e}"))?
            .with_encoding(EncodingId(1));
            let encoded_meta = encode_test_meta(&hdr)?;
            let stale_payload = b"HIST99";
            let total_len = encoded_meta
                .len()
                .checked_add(stale_payload.len())
                .ok_or_else(|| String::from("len overflow"))?;
            let mut sample = raw_pub
                .loan_slice(total_len)
                .map_err(|_| String::from("loan hist"))?;
            if let Some(m) = sample.payload_mut().get_mut(..encoded_meta.len()) {
                m.copy_from_slice(&encoded_meta);
            }
            if let Some(p) = sample.payload_mut().get_mut(encoded_meta.len()..total_len) {
                p.copy_from_slice(stale_payload);
            }
            let meta_u64 = u64::try_from(encoded_meta.len()).map_err(|_| String::from("u64"))?;
            let payload_u64 =
                u64::try_from(stale_payload.len()).map_err(|_| String::from("u64"))?;
            *sample.user_header_mut() =
                WireShmHeader(UProtocolShmHeader::new(meta_u64, meta_u64, payload_u64, 1));
            let _ = sample.send().map_err(|_| String::from("send hist"))?;

            // Both subscriber and publisher MUST fail closed when `history_size != 0`.
            let hist_cfg = ShmServiceConfig::new(hist_svc_name, 64, 64).with_root_path(&root);
            assert!(matches!(
                TestSub::<2, 64>::open_or_create(&hist_cfg, codec, TransportOrigin(730)),
                Err(TransportError::InvalidConfig(_))
            ));
            assert!(matches!(
                TestPub::<2, 64>::open_or_create(&hist_cfg, codec, TransportOrigin(731)),
                Err(TransportError::InvalidConfig(_))
            ));

            // Positive control: identical external service with `history_size = 0` opens cleanly.
            let zero_hist_name = "uprotocol/v0/unit/zero_history_service";
            let raw_zero_name =
                ServiceName::new(zero_hist_name).map_err(|_| String::from("zero svc name"))?;
            let _zero_svc = raw_node
                .service_builder(&raw_zero_name)
                .publish_subscribe::<[u8]>()
                .user_header::<WireShmHeader>()
                .payload_alignment(align1)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .history_size(0)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| String::from("create zero svc"))?;
            let zero_cfg = ShmServiceConfig::new(zero_hist_name, 64, 64).with_root_path(&root);
            let sub_ok = TestSub::<2, 64>::open_or_create(&zero_cfg, codec, TransportOrigin(732))
                .map_err(|e| format!("zero-history sub open: {e}"))?;
            let pub_ok = TestPub::<2, 64>::open_or_create(&zero_cfg, codec, TransportOrigin(733))
                .map_err(|e| format!("zero-history pub open: {e}"))?;
            drop(pub_ok);
            drop(sub_ok);

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn bidirectional_service_creation_interop_stock_pub_with_held_and_source_subs(
    ) -> Result<(), String> {
        let root = temp_root("bidir-atomic-interop");
        let codec = TestAttrsCodec::default();
        let topic = test_topic()?;
        let spec = RouteSpec::new(&topic, None, WireFormatId(1));

        let result = (|| -> Result<(), String> {
            for (label, pub_first, align) in [
                ("pub_first_a1", true, 1usize),
                ("pub_first_a16", true, 16usize),
                ("sub_first_a1", false, 1usize),
                ("sub_first_a16", false, 16usize),
            ] {
                let svc_name = format!("uprotocol/v0/unit/bidir_{label}");
                let cfg = ShmServiceConfig::new(&svc_name, 64, 128)
                    .with_root_path(&root)
                    .with_payload_alignment(align)
                    .with_subscriber_max_buffer_size(4)
                    .with_subscriber_max_borrowed_samples(2)
                    .with_max_loaned_samples(2);

                let (mut pub_port, mut held_sub, mut src_sub) = if pub_first {
                    let p = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(740))
                        .map_err(|e| format!("{label} pub: {e}"))?;
                    let h = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(741))
                        .map_err(|e| format!("{label} held: {e}"))?;
                    let s = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(742))
                        .map_err(|e| format!("{label} src: {e}"))?;
                    (p, h, s)
                } else {
                    let s = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(742))
                        .map_err(|e| format!("{label} src: {e}"))?;
                    let p = TestPub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(740))
                        .map_err(|e| format!("{label} pub: {e}"))?;
                    let h = TestSub::<2, 64>::open_or_create(&cfg, codec, TransportOrigin(741))
                        .map_err(|e| format!("{label} held: {e}"))?;
                    (p, h, s)
                };

                pub_port
                    .update_connections()
                    .map_err(|e| format!("{label} pub conn: {e}"))?;
                held_sub
                    .update_connections()
                    .map_err(|e| format!("{label} held conn: {e}"))?;
                src_sub
                    .update_connections()
                    .map_err(|e| format!("{label} src conn: {e}"))?;

                let align_u32 = u32::try_from(align).map_err(|_| String::from("align u32"))?;
                let tx_route = pub_port
                    .prepare_tx(
                        spec,
                        RouteSetup::new(
                            AdmissionPath::DirectTrustedSealed,
                            RouteDirection::SendOnly,
                            align_u32,
                            128,
                        )
                        .map_err(|e| format!("{label} tx setup: {e}"))?,
                    )
                    .map_err(|e| format!("{label} prepare_tx: {e}"))?;
                let held_route = held_sub
                    .prepare_rx(
                        spec,
                        RouteSetup::new(
                            AdmissionPath::DirectTrustedSealed,
                            RouteDirection::ReceiveOnly,
                            align_u32,
                            128,
                        )
                        .map_err(|e| format!("{label} held setup: {e}"))?,
                    )
                    .map_err(|e| format!("{label} prepare_rx held: {e}"))?;
                let src_route = src_sub
                    .prepare_rx(
                        spec,
                        RouteSetup::new(
                            AdmissionPath::SnapshotUntrustedWriter,
                            RouteDirection::ReceiveOnly,
                            align_u32,
                            128,
                        )
                        .map_err(|e| format!("{label} src setup: {e}"))?,
                    )
                    .map_err(|e| format!("{label} prepare_rx src: {e}"))?;

                let payload = b"bidir-stock-pub-atomic-sub-interop-payload";
                let msg = UMessage::publish(
                    TEST_UUID,
                    TopicAddress::new(&topic).map_err(|e| format!("topic: {e:?}"))?,
                )
                .map_err(|e| format!("msg: {e}"))?
                .with_payload(EncodingId(1), payload);
                pub_port
                    .send(tx_route, &msg, WireFormatId(1))
                    .map_err(|e| format!("{label} send: {e}"))?;

                let held_lease = held_sub
                    .poll(held_route, held_sub.drain_mark())
                    .map_err(|e| format!("{label} held poll: {e}"))?
                    .ok_or_else(|| format!("{label} missing held frame"))?;
                let held_ev = held_sub
                    .lease_evidence(&held_lease)
                    .map_err(|e| format!("{label} held ev: {e}"))?;
                let held_bytes = held_sub
                    .payload(&held_lease)
                    .map_err(|e| format!("{label} held payload: {e}"))?
                    .ok_or_else(|| format!("{label} missing held payload"))?;
                assert_eq!(held_bytes, payload);
                assert_eq!(held_bytes.as_ptr().addr(), held_ev.payload_base);
                assert_eq!(
                    held_sub.release(held_lease),
                    Ok(ReleaseOutcome::SharedRelinquished)
                );

                let src_lease = src_sub
                    .poll(src_route, src_sub.drain_mark())
                    .map_err(|e| format!("{label} src poll: {e}"))?
                    .ok_or_else(|| format!("{label} missing src frame"))?;
                assert_eq!(
                    src_sub.payload(&src_lease),
                    Err(UStatusCode::FAILED_PRECONDITION)
                );
                let mut dst = [0u8; 64];
                let copied = src_sub
                    .copy_payload_into(&src_lease, &mut dst)
                    .map_err(|e| format!("{label} copy_payload_into: {e}"))?
                    .ok_or_else(|| format!("{label} missing copied len"))?;
                assert_eq!(dst.get(..copied), Some(&payload[..]));
                assert_eq!(
                    src_sub.release(src_lease),
                    Ok(ReleaseOutcome::SharedRelinquished)
                );
            }

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    #[allow(unsafe_code)]
    fn atomic_cell_miri_plain_v0_handoff_and_concurrent_mutation() -> Result<(), String> {
        use core::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize};
        use std::alloc::{alloc_zeroed, dealloc};
        use std::sync::{Arc, Barrier};
        use std::thread;

        const PAYLOAD_LEN: usize = 64;
        const HDR_OFF: usize = 0;
        const PAYLOAD_OFF: usize = crate::header::HEADER_SIZE;
        const TOTAL_SIZE: usize = PAYLOAD_OFF + PAYLOAD_LEN;

        struct SharedChunk {
            base: *mut u8,
            layout: Layout,
            published: AtomicUsize,
        }

        // SAFETY: Test-only stand-in for one shared SHM chunk allocation accessed via raw
        // pointers with explicit `Release`/`Acquire` handoff and atomic cells.
        unsafe impl Send for SharedChunk {}
        // SAFETY: Shared read/atomic access across publisher and subscriber test threads.
        unsafe impl Sync for SharedChunk {}

        impl Drop for SharedChunk {
            fn drop(&mut self) {
                // SAFETY: Matches `alloc_zeroed(self.layout)` below.
                unsafe { dealloc(self.base, self.layout) };
            }
        }

        let layout = Layout::from_size_align(TOTAL_SIZE, crate::header::HEADER_ALIGN)
            .map_err(|_| String::from("chunk layout"))?;
        // SAFETY: Non-zero aligned layout.
        let base = unsafe { alloc_zeroed(layout) };
        if base.is_null() {
            return Err(String::from("alloc_zeroed returned null"));
        }
        let shm = Arc::new(SharedChunk {
            base,
            layout,
            published: AtomicUsize::new(usize::MAX),
        });
        let stop = Arc::new(AtomicBool::new(false));
        let start_race = Arc::new(Barrier::new(2));

        let shm_w = Arc::clone(&shm);
        let stop_w = Arc::clone(&stop);
        let bar_w = Arc::clone(&start_race);

        let writer = thread::spawn(move || {
            // Plain non-atomic stock `v0` publisher writes before `Release` handoff.
            {
                // SAFETY: Unique pre-handoff write within allocated chunk.
                let hdr = unsafe { &mut *shm_w.base.add(HDR_OFF).cast::<UProtocolShmHeader>() };
                *hdr = UProtocolShmHeader::new(16, 16, 48, 8);
                // SAFETY: Unique pre-handoff write within allocated chunk.
                let payload = unsafe {
                    core::slice::from_raw_parts_mut(shm_w.base.add(PAYLOAD_OFF), PAYLOAD_LEN)
                };
                for (i, b) in payload.iter_mut().enumerate() {
                    let idx_u8 = u8::try_from(i & 0xFF).unwrap_or(0);
                    *b = idx_u8.wrapping_mul(5) ^ 0xA5;
                }
            }

            shm_w.published.store(0, Ordering::Release);
            bar_w.wait();

            // Concurrent atomic mutation of BOTH user header and payload bytes while subscriber
            // holds `&AtomicShmHeader` and cached `*const AtomicByte`.
            // SAFETY: Within allocated chunk, 8-aligned header and 1-aligned payload bytes.
            let hdr_cells = unsafe {
                core::slice::from_raw_parts(
                    shm_w.base.add(HDR_OFF).cast::<AtomicU8>(),
                    crate::header::HEADER_SIZE,
                )
            };
            // SAFETY: Within allocated chunk.
            let payload_cells = unsafe {
                core::slice::from_raw_parts(
                    shm_w.base.add(PAYLOAD_OFF).cast::<AtomicU8>(),
                    PAYLOAD_LEN,
                )
            };
            let mut epoch = 1u8;
            while !stop_w.load(Ordering::Relaxed) {
                for c in hdr_cells {
                    c.store(epoch, Ordering::Relaxed);
                }
                for (i, c) in payload_cells.iter().enumerate() {
                    let idx_u8 = u8::try_from(i & 0xFF).unwrap_or(0);
                    c.store(epoch ^ idx_u8, Ordering::Relaxed);
                }
                epoch = epoch.wrapping_add(1);
                thread::yield_now();
            }
        });

        while shm.published.load(Ordering::Acquire) == usize::MAX {
            thread::yield_now();
        }

        // SAFETY: `Acquire` observed `Release`; `AtomicShmHeader` matches `UProtocolShmHeader`
        // size 40, alignment 8.
        let user_hdr: &AtomicShmHeader =
            unsafe { &*shm.base.add(HDR_OFF).cast_const().cast::<AtomicShmHeader>() };
        let (region_ptr, region_len): (*const AtomicByte, usize) = {
            // SAFETY: `Acquire` observed `Release`; `AtomicByte` is `#[repr(transparent)]` over
            // `AtomicU8` (size 1, alignment 1).
            let region: &[AtomicByte] = unsafe {
                core::slice::from_raw_parts(
                    shm.base.add(PAYLOAD_OFF).cast_const().cast::<AtomicByte>(),
                    PAYLOAD_LEN,
                )
            };
            (region.as_ptr(), region.len())
        };
        assert_eq!(region_len, PAYLOAD_LEN);

        // Clean read before concurrent mutation must match plain `v0` bytes exactly.
        let clean_hdr_bytes = user_hdr.snapshot_bytes();
        let clean_hdr = UProtocolShmHeader::from_native_bytes(&clean_hdr_bytes)
            .map_err(|e| format!("decode clean hdr: {e}"))?;
        assert_eq!(clean_hdr, UProtocolShmHeader::new(16, 16, 48, 8));

        let mut clean_payload = [0u8; PAYLOAD_LEN];
        // SAFETY: `region_ptr` points to `PAYLOAD_LEN` live `AtomicByte` cells.
        unsafe {
            atomic_copy_out(region_ptr, &mut clean_payload);
        }
        for (i, &b) in clean_payload.iter().enumerate() {
            let idx_u8 = u8::try_from(i & 0xFF).unwrap_or(0);
            assert_eq!(b, idx_u8.wrapping_mul(5) ^ 0xA5);
        }

        // Concurrent atomic mutation stress under `&AtomicShmHeader` and cached `*const AtomicByte`.
        start_race.wait();
        let mut dst = [0u8; PAYLOAD_LEN];
        let mut acc = 0u8;
        for _ in 0..16 {
            let snap_hdr = user_hdr.snapshot_bytes();
            // SAFETY: `region_ptr` points to `PAYLOAD_LEN` live `AtomicByte` cells.
            unsafe {
                atomic_copy_out(region_ptr, &mut dst);
            }
            acc ^= snap_hdr.first().copied().unwrap_or(0) ^ dst.first().copied().unwrap_or(0);
            thread::yield_now();
        }
        let _ = core::hint::black_box(acc);

        stop.store(true, Ordering::Relaxed);
        writer
            .join()
            .map_err(|_| String::from("writer thread panicked"))?;
        Ok(())
    }

    #[test]
    #[allow(unsafe_code)]
    fn atomic_cell_miri_held_zero_copy_slice_from_atomic_ptr() -> Result<(), String> {
        use core::sync::atomic::AtomicUsize;
        use std::alloc::{alloc_zeroed, dealloc};
        use std::sync::Arc;
        use std::thread;

        const PAYLOAD_LEN: usize = 64;

        struct SharedBuf {
            base: *mut u8,
            layout: Layout,
            published: AtomicUsize,
        }

        // SAFETY: Test-only stand-in for an immutable post-handoff `Held` SHM buffer.
        unsafe impl Send for SharedBuf {}
        // SAFETY: Shared read after `Release`/`Acquire` handoff.
        unsafe impl Sync for SharedBuf {}

        impl Drop for SharedBuf {
            fn drop(&mut self) {
                // SAFETY: Matches `alloc_zeroed(self.layout)`.
                unsafe { dealloc(self.base, self.layout) };
            }
        }

        let layout = Layout::from_size_align(PAYLOAD_LEN, 8).map_err(|_| String::from("layout"))?;
        // SAFETY: Non-zero aligned layout.
        let base = unsafe { alloc_zeroed(layout) };
        if base.is_null() {
            return Err(String::from("alloc_zeroed null"));
        }
        let shm = Arc::new(SharedBuf {
            base,
            layout,
            published: AtomicUsize::new(usize::MAX),
        });

        let shm_w = Arc::clone(&shm);
        let writer = thread::spawn(move || {
            {
                // SAFETY: Unique pre-handoff write within allocated buffer.
                let bytes = unsafe { core::slice::from_raw_parts_mut(shm_w.base, PAYLOAD_LEN) };
                for (i, b) in bytes.iter_mut().enumerate() {
                    *b = u8::try_from(i.wrapping_add(1) & 0xFF).unwrap_or(0);
                }
            }
            shm_w.published.store(0, Ordering::Release);
        });

        while shm.published.load(Ordering::Acquire) == usize::MAX {
            thread::yield_now();
        }

        let (region_ptr, region_len): (*const AtomicByte, usize) = {
            // SAFETY: `Acquire` observed `Release`; `AtomicByte` matches `u8` layout.
            let region: &[AtomicByte] = unsafe {
                core::slice::from_raw_parts(shm.base.cast_const().cast::<AtomicByte>(), PAYLOAD_LEN)
            };
            (region.as_ptr(), region.len())
        };
        assert_eq!(region_len, PAYLOAD_LEN);

        // Exact `Rx::payload` pattern on `Held` (immutable after handoff): zero-copy `&[u8]`.
        // SAFETY: No concurrent writes after handoff; `AtomicByte` is `#[repr(transparent)]`
        // over `AtomicU8` (size 1, align 1).
        let held_slice: &[u8] =
            unsafe { core::slice::from_raw_parts(region_ptr.cast::<u8>(), region_len) };
        for (i, &b) in held_slice.iter().enumerate() {
            assert_eq!(b, u8::try_from(i.wrapping_add(1) & 0xFF).unwrap_or(0));
        }

        writer
            .join()
            .map_err(|_| String::from("writer thread panicked"))?;
        Ok(())
    }
}
