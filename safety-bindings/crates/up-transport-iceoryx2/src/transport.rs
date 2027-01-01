// SPDX-License-Identifier: Apache-2.0
//! Direct-ownership `Iceoryx2ShmPublisher` and `Iceoryx2ShmSubscriber` over
//! `iceoryx2::service::ipc::Service` dynamic `[u8]` slices with [`UProtocolShmHeader`].

use core::alloc::Layout;
use core::fmt;
use core::sync::atomic::{compiler_fence, Ordering};

use iceoryx2::config::Config;
use iceoryx2::node::{Node, NodeBuilder};
use iceoryx2::port::backpressure_strategy::BackpressureStrategy;
use iceoryx2::port::publisher::Publisher;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::port::update_connections::UpdateConnections;
use iceoryx2::port::DegradationAction;
use iceoryx2::prelude::{
    ipc, Alignment, AllocationStrategy, Path, SemanticString, ServiceName, SignalHandlingMode,
};
use iceoryx2::sample::Sample;
use iceoryx2::sample_mut::SampleMut;
use iceoryx2::service::header::payload_header::PayloadHeader;
use iceoryx2::service::header::publish_subscribe::Header as PublishSubscribeHeader;
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;
use iceoryx2::service::port_factory::PortFactory as _;
use iceoryx2::service::static_config::message_type_details::MessageTypeDetails;
use iceoryx2::service::static_config::publish_subscribe::StaticConfig as PublishSubscribeStaticConfig;

use crate::error::{FrameError, TransportError};
use crate::header::{UProtocolShmHeader, ValidatedFrameLayout};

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

const WORD_BYTES: usize = core::mem::size_of::<usize>();
const WORD_ALIGN: usize = core::mem::align_of::<usize>();
const WORD_SHIFT: u32 = WORD_BYTES.trailing_zeros();

const _: () = {
    assert!(WORD_BYTES.is_power_of_two());
    assert!(WORD_BYTES == WORD_ALIGN);
    assert!((1usize << WORD_SHIFT) == WORD_BYTES);
    assert!(crate::header::HEADER_SIZE <= MAX_LAYOUT_SIZE);
};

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
            user_header_size: core::mem::size_of::<UProtocolShmHeader>(),
            user_header_align: core::mem::align_of::<UProtocolShmHeader>(),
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

type ShmServiceFactory = PortFactory<ipc::Service, [u8], UProtocolShmHeader>;

fn open_service(
    config: &ShmServiceConfig<'_>,
) -> Result<(Node<ipc::Service>, ShmServiceFactory, usize), TransportError> {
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
        .publish_subscribe::<[u8]>()
        .user_header::<UProtocolShmHeader>()
        .payload_alignment(alignment)
        .max_publishers(config.max_publishers)
        .max_subscribers(config.max_subscribers)
        .subscriber_max_buffer_size(config.subscriber_max_buffer_size)
        .subscriber_max_borrowed_samples(config.subscriber_max_borrowed_samples)
        .enable_safe_overflow(config.enable_safe_overflow)
        .open_or_create()
        .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;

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

/// Receipt returned after a loaned sample is handed to iceoryx2 for delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishReceipt {
    /// Sender-local monotonic sequence number assigned on loan (not carried in the `v0` wire
    /// header).
    pub frame_seq: u64,
    /// Number of connected subscribers iceoryx2 reported delivering the sample to.
    pub delivered_subscribers: usize,
    /// Complete 40-byte `v0` header written into the sample prior to send.
    pub header: UProtocolShmHeader,
}

/// Exclusive write guard for an initialized, unsent shared-memory sample.
///
/// Owns the underlying `iceoryx2::sample_mut::SampleMut` directly with no shadow refcount table.
/// If dropped without calling [`Self::send`], the entire loaned byte slice (`0..loaned_len`) and
/// all 40 bytes of [`UProtocolShmHeader`] are volatile-zeroed (`core::ptr::write_volatile` +
/// `compiler_fence(Ordering::SeqCst)`) before the slot is returned to iceoryx2. Once [`Self::send`]
/// is invoked, the frame is never mutated again.
pub struct LoanedFrame {
    sample: Option<SampleMut<ipc::Service, [u8], UProtocolShmHeader>>,
    limits: RouteLimits,
    frame_seq: u64,
    metadata_len: usize,
    payload_offset: usize,
    payload_len: usize,
    alignment: usize,
}

impl fmt::Debug for LoanedFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoanedFrame")
            .field("armed", &self.sample.is_some())
            .field("frame_seq", &self.frame_seq)
            .field("metadata_len", &self.metadata_len)
            .field("payload_offset", &self.payload_offset)
            .field("payload_len", &self.payload_len)
            .field("alignment", &self.alignment)
            .finish()
    }
}

impl LoanedFrame {
    /// Returns the mutable metadata slice (`0..metadata_len`) inside shared memory.
    #[must_use]
    pub fn metadata_mut(&mut self) -> &mut [u8] {
        if let Some(ref mut sample) = self.sample {
            sample
                .payload_mut()
                .get_mut(..self.metadata_len)
                .unwrap_or(&mut [])
        } else {
            &mut []
        }
    }

    /// Returns the mutable payload slice (`payload_offset..payload_offset + payload_len`) inside
    /// shared memory.
    #[must_use]
    pub fn payload_mut(&mut self) -> &mut [u8] {
        let end = self.payload_offset.saturating_add(self.payload_len);
        if let Some(ref mut sample) = self.sample {
            sample
                .payload_mut()
                .get_mut(self.payload_offset..end)
                .unwrap_or(&mut [])
        } else {
            &mut []
        }
    }

    /// Returns the sender-local monotonic sequence number assigned to this loaned frame.
    #[must_use]
    pub const fn frame_seq(&self) -> u64 {
        self.frame_seq
    }

    /// Returns the aligned byte offset of the payload within the byte region.
    #[must_use]
    pub const fn payload_offset(&self) -> usize {
        self.payload_offset
    }

    /// Returns the power-of-two payload alignment declared for this frame.
    #[must_use]
    pub const fn alignment(&self) -> usize {
        self.alignment
    }

    /// Zeroes any alignment gap `[metadata_len..payload_offset)` and tail bytes, validates the
    /// complete `v0` [`UProtocolShmHeader`] (Checks 0..7 including `payload_offset % alignment == 0`
    /// and mapped payload address alignment) BEFORE taking ownership from `self.sample`, stamps
    /// the header, and sends the sample.
    ///
    /// If any pre-send check fails, `self` is dropped with `self.sample` intact so
    /// [`LoanedFrame::drop`] volatile-scrubs the entire slot and header. Once handed off to
    /// iceoryx2, the sample is never mutated again.
    pub fn send(mut self) -> Result<PublishReceipt, TransportError> {
        let payload_end = self
            .payload_offset
            .checked_add(self.payload_len)
            .ok_or(TransportError::LengthOverflow)?;

        if self.metadata_len == 0 {
            return Err(TransportError::EmptyMetadata);
        }
        if !self.alignment.is_power_of_two()
            || self.payload_offset < self.metadata_len
            || !self.payload_offset.is_multiple_of(self.alignment)
        {
            return Err(FrameError::MisalignedPayload {
                region_base: 0,
                payload_offset: self.payload_offset,
                alignment: self.alignment,
            }
            .into());
        }

        let header = UProtocolShmHeader::new(
            u64::try_from(self.metadata_len).map_err(|_| TransportError::LengthOverflow)?,
            u64::try_from(self.payload_offset).map_err(|_| TransportError::LengthOverflow)?,
            u64::try_from(self.payload_len).map_err(|_| TransportError::LengthOverflow)?,
            u64::try_from(self.alignment).map_err(|_| TransportError::LengthOverflow)?,
        );

        {
            let sample = self.sample.as_mut().ok_or(TransportError::SendFailed)?;
            let header_base = core::ptr::from_ref(sample.user_header()).addr();
            let region_len = sample.payload().len();
            let region_base = sample.payload().as_ptr().addr();

            let _ = header.validate_mapped_layout(
                header_base,
                region_base,
                region_len,
                &self.limits,
            )?;

            // `dsn~up-transport-iceoryx2-zeroed-bytes~1`: explicitly zero any alignment gap
            // `[metadata_len..payload_offset)` and any trailing tail `[payload_end..region_len)`.
            let bytes = sample.payload_mut();
            if let Some(gap) = bytes.get_mut(self.metadata_len..self.payload_offset) {
                gap.fill(0);
            }
            if let Some(tail) = bytes.get_mut(payload_end..) {
                tail.fill(0);
            }
        }

        let mut sample = self.sample.take().ok_or(TransportError::SendFailed)?;
        *sample.user_header_mut() = header;

        let delivered_subscribers = sample.send().map_err(|_| TransportError::SendFailed)?;

        Ok(PublishReceipt {
            frame_seq: self.frame_seq,
            delivered_subscribers,
            header,
        })
    }
}

impl Drop for LoanedFrame {
    fn drop(&mut self) {
        if let Some(mut sample) = self.sample.take() {
            // Unsent loan remains exclusively owned by this publisher: volatile-scrub every byte
            // of the loaned slice (`0..loaned_len`) and all 40 bytes of `UProtocolShmHeader`
            // before returning the chunk to `iceoryx2`'s pool.
            volatile_zero_bytes(sample.payload_mut());
            volatile_zero_header(sample.user_header_mut());
        }
    }
}

/// Direct-ownership shared-memory publisher backed by `iceoryx2 = "=0.11.0"`.
///
/// Uses a static preallocated data segment (`AllocationStrategy::Static`), non-blocking
/// backpressure (`BackpressureStrategy::DiscardData`), and a fail-closed degradation handler.
pub struct Iceoryx2ShmPublisher {
    // Field order matters: drop the port before the owning node.
    publisher: Publisher<ipc::Service, [u8], UProtocolShmHeader>,
    _node: Node<ipc::Service>,
    limits: RouteLimits,
    max_frame_bytes: usize,
    next_seq: u64,
}

impl fmt::Debug for Iceoryx2ShmPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Iceoryx2ShmPublisher")
            .field("limits", &self.limits)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("next_seq", &self.next_seq)
            .finish()
    }
}

impl Iceoryx2ShmPublisher {
    /// Opens or creates the configured iceoryx2 IPC service and creates a static-segment publisher.
    pub fn open_or_create(config: &ShmServiceConfig<'_>) -> Result<Self, TransportError> {
        let (node, service, max_frame_bytes) = open_service(config)?;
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
            publisher,
            _node: node,
            limits: config.limits,
            max_frame_bytes,
            next_seq: 0,
        })
    }

    /// Loans an initialized shared-memory frame covering `payload_offset + payload_len`, where
    /// `payload_offset = checked_align_up(metadata_len, limits.payload_alignment)`.
    ///
    /// All bytes (including any alignment gap `[metadata_len..payload_offset)`) are
    /// zero-initialized prior to handing out mutable views.
    pub fn loan_frame(
        &mut self,
        metadata_len: usize,
        payload_len: usize,
    ) -> Result<LoanedFrame, TransportError> {
        if metadata_len == 0 {
            return Err(TransportError::EmptyMetadata);
        }
        if metadata_len > self.limits.max_metadata_len {
            return Err(TransportError::MetadataExceedsMax {
                metadata_len,
                max_metadata_len: self.limits.max_metadata_len,
            });
        }
        if payload_len > self.limits.max_payload_len {
            return Err(TransportError::PayloadExceedsMax {
                payload_len,
                max_payload_len: self.limits.max_payload_len,
            });
        }

        let alignment = self.limits.payload_alignment;
        let payload_offset =
            checked_align_up(metadata_len, alignment).ok_or(TransportError::LengthOverflow)?;
        let total_len = payload_offset
            .checked_add(payload_len)
            .ok_or(TransportError::LengthOverflow)?;
        if total_len > self.max_frame_bytes {
            return Err(TransportError::LengthOverflow);
        }
        let next_after = self
            .next_seq
            .checked_add(1)
            .ok_or(TransportError::SequenceExhausted)?;

        let sample = self
            .publisher
            .loan_slice(total_len)
            .map_err(|_| TransportError::LoanFailed)?;

        let region_base = sample.payload().as_ptr().addr();
        let aligned_ok = sample.payload().len() >= total_len
            && payload_offset.is_multiple_of(alignment)
            && region_base != 0
            && region_base
                .checked_add(payload_offset)
                .is_some_and(|addr| addr != 0 && addr.is_multiple_of(alignment));
        if !aligned_ok {
            return Err(FrameError::MisalignedPayload {
                region_base,
                payload_offset,
                alignment,
            }
            .into());
        }

        let frame_seq = self.next_seq;
        self.next_seq = next_after;

        Ok(LoanedFrame {
            sample: Some(sample),
            limits: self.limits,
            frame_seq,
            metadata_len,
            payload_offset,
            payload_len,
            alignment,
        })
    }

    /// Loans a shared-memory slice, writes `metadata` and `payload` (with any alignment gap
    /// zeroed), stamps the `v0` header, and sends.
    pub fn publish(
        &mut self,
        metadata: &[u8],
        payload: &[u8],
    ) -> Result<PublishReceipt, TransportError> {
        let mut loan = self.loan_frame(metadata.len(), payload.len())?;
        loan.metadata_mut().copy_from_slice(metadata);
        loan.payload_mut().copy_from_slice(payload);
        loan.send()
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

    /// Returns the next sender-local monotonic frame sequence number that will be assigned.
    #[must_use]
    pub const fn next_frame_seq(&self) -> u64 {
        self.next_seq
    }
}

/// Owned read guard for a validated received shared-memory frame.
///
/// Directly owns `iceoryx2::sample::Sample` with no shadow refcount table.
/// Borrowed slices returned by [`Self::metadata`], [`Self::payload`], and [`Self::frame_bytes`]
/// are lifetime-bound to `&self`. Dropping `ReceivedSample` invokes stock `Sample::drop`;
/// see crate-level AoU disclosures regarding `Drop` completion semantics.
pub struct ReceivedSample {
    sample: Sample<ipc::Service, [u8], UProtocolShmHeader>,
    header: UProtocolShmHeader,
    layout: ValidatedFrameLayout,
}

impl fmt::Debug for ReceivedSample {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReceivedSample")
            .field("header", &self.header)
            .field("layout", &self.layout)
            .field("origin_publisher_id", &self.origin_publisher_id())
            .finish()
    }
}

impl ReceivedSample {
    /// Returns the validated 40-byte `v0` [`UProtocolShmHeader`].
    #[must_use]
    pub const fn header(&self) -> &UProtocolShmHeader {
        &self.header
    }

    /// Returns the validated byte-region layout extracted from the header.
    #[must_use]
    pub const fn layout(&self) -> ValidatedFrameLayout {
        self.layout
    }

    /// Returns the validated metadata slice (`0..metadata_len`) borrowed from shared memory.
    #[must_use]
    pub fn metadata(&self) -> &[u8] {
        self.sample
            .payload()
            .get(..self.layout.metadata_len)
            .unwrap_or(&[])
    }

    /// Returns the validated payload slice (`payload_offset..payload_end`) borrowed from shared
    /// memory.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        self.sample
            .payload()
            .get(self.layout.payload_offset..self.layout.payload_end)
            .unwrap_or(&[])
    }

    /// Returns the validated occupied byte-region prefix (`0..payload_end`, i.e.,
    /// `metadata || gap || payload`) borrowed from the sample without any trailing tail.
    ///
    /// Gap bytes carry no semantic meaning and are not inspected on receive.
    #[must_use]
    pub fn frame_bytes(&self) -> &[u8] {
        self.sample
            .payload()
            .get(..self.layout.payload_end)
            .unwrap_or(&[])
    }

    /// Returns the raw 128-bit iceoryx2 publisher port identifier that originated this sample.
    #[must_use]
    pub fn origin_publisher_id(&self) -> u128 {
        self.sample.origin().value()
    }
}

/// Direct-ownership shared-memory subscriber backed by `iceoryx2 = "=0.11.0"`.
pub struct Iceoryx2ShmSubscriber {
    // Field order matters: drop the port before the owning node.
    subscriber: Subscriber<ipc::Service, [u8], UProtocolShmHeader>,
    _node: Node<ipc::Service>,
    limits: RouteLimits,
}

impl fmt::Debug for Iceoryx2ShmSubscriber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Iceoryx2ShmSubscriber")
            .field("limits", &self.limits)
            .finish()
    }
}

impl Iceoryx2ShmSubscriber {
    /// Opens or creates the configured iceoryx2 IPC service and creates a subscriber port.
    pub fn open_or_create(config: &ShmServiceConfig<'_>) -> Result<Self, TransportError> {
        let (node, service, _max_frame_bytes) = open_service(config)?;
        let subscriber = service
            .subscriber_builder()
            .buffer_size(config.subscriber_max_buffer_size)
            .set_degradation_handler(|_cause, _info| DegradationAction::DegradeAndFail)
            .create()
            .map_err(|_| TransportError::SubscriberCreateFailed)?;

        Ok(Self {
            subscriber,
            _node: node,
            limits: config.limits,
        })
    }

    /// Polls one sample from iceoryx2, running all `v0` validation Checks 0 through 7 in exact
    /// `UPProtocol.Spec.Transport.Iceoryx2` order before exposing any byte slice.
    ///
    /// Peer-supplied slice lengths are checked against route limits BEFORE forming `&[u8]`.
    /// Invalid samples are rejected with [`TransportError::InvalidFrame`] without panicking and
    /// their owned `Sample` is dropped immediately without mutating any shared-memory bytes.
    pub fn receive(&self) -> Result<Option<ReceivedSample>, TransportError> {
        let Some(sample) = self
            .subscriber
            .receive()
            .map_err(|_| TransportError::ReceiveFailed)?
        else {
            return Ok(None);
        };

        let _ = self
            .limits
            .max_frame_bytes_checked()
            .ok_or(FrameError::WidthExceeded)?;

        // Check 0: header storage extent and alignment.
        let header_ref = sample.user_header();
        let header_base = core::ptr::from_ref(header_ref).addr();
        UProtocolShmHeader::validate_header_storage(header_base, crate::header::HEADER_SIZE)?;
        let header = *header_ref;

        // Checks 1..6a: validate header fields and peer-supplied element count BEFORE calling
        // `sample.payload()` to form a `&[u8]` slice.
        let raw_elements = sample.header().number_of_elements();
        let (layout, slice_len) =
            header.validate_header_and_extent_raw(raw_elements, &self.limits)?;

        // Bounds passed; now form the bounded byte region and run Check 6b + Check 7.
        let region = sample.payload();
        if region.len() != slice_len {
            return Err(FrameError::ExtentExceedsSlice {
                payload_end: layout.payload_end,
                slice_len: region.len(),
            }
            .into());
        }
        let region_base = region.as_ptr().addr();
        UProtocolShmHeader::validate_mapped_address(region_base, layout)?;

        Ok(Some(ReceivedSample {
            sample,
            header,
            layout,
        }))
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
}

#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::format;
    use std::time::{SystemTime, UNIX_EPOCH};

    const TOP_BIT_ALIGN: usize = 1usize << (usize::BITS - 1);
    const HALF_USIZE_ALIGN: usize = 1usize << (usize::BITS - 2);
    const QUARTER_USIZE_ALIGN: usize = 1usize << (usize::BITS - 3);

    fn temp_root(label: &str) -> std::string::String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("/tmp/up-iox2-{label}-{}-{nanos}", std::process::id())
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

        // `OBJECT_MAX` (`isize::MAX`) and `sum + A` representability edge cases.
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

        // AST-14 P0 reproducer: payload_alignment = 1usize << 62 overflows chunk layout bounds.
        let cfg_half = ShmServiceConfig::new("uprotocol/v0/reject/half", 1, 0)
            .with_root_path(&root)
            .with_payload_alignment(HALF_USIZE_ALIGN);
        assert!(matches!(
            cfg_half.limits.validate(),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            cfg_half.validate(),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            Iceoryx2ShmPublisher::open_or_create(&cfg_half),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            Iceoryx2ShmSubscriber::open_or_create(&cfg_half),
            Err(TransportError::InvalidConfig(_))
        ));

        // Top-bit alignment (1usize << 63 on 64-bit) overflows chunk layout and violates Layout.
        let cfg_top = ShmServiceConfig::new("uprotocol/v0/reject/top", 1, 0)
            .with_root_path(&root)
            .with_payload_alignment(TOP_BIT_ALIGN);
        assert!(matches!(
            cfg_top.limits.validate(),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            Iceoryx2ShmPublisher::open_or_create(&cfg_top),
            Err(TransportError::InvalidConfig(_))
        ));

        // Single-chunk layout fits `isize::MAX` alone (`1 << 60` bytes at alignment 1), yet
        // multiplying by the preallocated static segment sample count exceeds `isize::MAX`.
        let single_chunk_huge = 1usize << (usize::BITS - 4);
        let cfg_segment_overflow =
            ShmServiceConfig::new("uprotocol/v0/reject/segment", 1, single_chunk_huge)
                .with_root_path(&root);
        assert!(cfg_segment_overflow.limits.validate().is_ok());
        assert!(matches!(
            cfg_segment_overflow.validate(),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            Iceoryx2ShmPublisher::open_or_create(&cfg_segment_overflow),
            Err(TransportError::InvalidConfig(_))
        ));

        // Zero and non-power-of-two alignments rejected live before node/service/publisher creation.
        for bad_align in [0usize, 3, 6, 12, usize::MAX] {
            let cfg_bad = ShmServiceConfig::new("uprotocol/v0/reject/nonpow2", 1, 16)
                .with_root_path(&root)
                .with_payload_alignment(bad_align);
            assert!(matches!(
                Iceoryx2ShmPublisher::open_or_create(&cfg_bad),
                Err(TransportError::InvalidConfig(_))
            ));
        }

        // max_payload_len near isize::MAX rejected cleanly.
        for huge_payload in [
            MAX_LAYOUT_SIZE,
            MAX_LAYOUT_SIZE.saturating_sub(64),
            usize::MAX,
        ] {
            let cfg_huge =
                ShmServiceConfig::new("uprotocol/v0/reject/huge-payload", 1, huge_payload)
                    .with_root_path(&root);
            assert!(matches!(
                cfg_huge.limits.validate(),
                Err(TransportError::InvalidConfig(_))
            ));
            assert!(matches!(
                Iceoryx2ShmPublisher::open_or_create(&cfg_huge),
                Err(TransportError::InvalidConfig(_))
            ));
        }

        // u32::MAX payload with large power-of-two alignment passes max_frame_bytes_checked,
        // caught by checked chunk layout validation.
        #[cfg(target_pointer_width = "64")]
        {
            let max_u32 = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
            let cfg_u32_huge = ShmServiceConfig::new("uprotocol/v0/reject/u32-align", 1, max_u32)
                .with_root_path(&root)
                .with_payload_alignment(1usize << 31);
            assert!(cfg_u32_huge.limits.max_frame_bytes_checked().is_some());
            assert!(matches!(
                cfg_u32_huge.limits.validate(),
                Err(TransportError::InvalidConfig(_))
            ));
            assert!(matches!(
                Iceoryx2ShmPublisher::open_or_create(&cfg_u32_huge),
                Err(TransportError::InvalidConfig(_))
            ));
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn effective_chunk_and_segment_layout_helpers_enforce_bounds() -> Result<(), TransportError> {
        // Valid default 8-byte aligned 128-byte frame matches exact iceoryx2 chunk_layout formula.
        let valid_spec = ChunkLayoutSpec::for_requested(8);
        let layout = validate_chunk_layout(&valid_spec, 128)?;
        let expected_headers = checked_align_up(
            checked_align_up(valid_spec.header_size, valid_spec.user_header_align)
                .ok_or(TransportError::LengthOverflow)?
                .checked_add(valid_spec.user_header_size)
                .ok_or(TransportError::LengthOverflow)?,
            valid_spec.payload_align,
        )
        .ok_or(TransportError::LengthOverflow)?;
        let expected_size = expected_headers
            .checked_add(8usize.saturating_mul(128))
            .ok_or(TransportError::LengthOverflow)?;
        let expected_align = valid_spec
            .header_align
            .max(valid_spec.user_header_align)
            .max(8);
        assert_eq!(layout.align(), expected_align);
        assert_eq!(
            layout.size(),
            checked_align_up(expected_size, expected_align)
                .ok_or(TransportError::LengthOverflow)?
        );

        // Near-isize::MAX element count fails even at alignment 1.
        let align1_spec = ChunkLayoutSpec::for_requested(1);
        assert!(matches!(
            validate_chunk_layout(&align1_spec, MAX_LAYOUT_SIZE),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            validate_chunk_layout(&align1_spec, MAX_LAYOUT_SIZE.saturating_sub(16)),
            Err(TransportError::InvalidConfig(_))
        ));

        // Synthetic effective service specs with oversized or invalid alignments are rejected.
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

        // Static segment validation catches sample count overflow, bucket cap, and total byte overflow.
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
    ) -> Result<(), TransportError> {
        let root = temp_root("existing-eff-align");

        let result = (|| -> Result<(), TransportError> {
            let mut iox_config = Config::default();
            let root_path =
                Path::new(root.as_bytes()).map_err(|_| TransportError::InvalidRootPath)?;
            iox_config.global.set_root_path(&root_path);
            let raw_node = NodeBuilder::new()
                .config(&iox_config)
                .signal_handling_mode(SignalHandlingMode::Disabled)
                .create::<ipc::Service>()
                .map_err(|_| TransportError::NodeCreateFailed)?;

            // Case 1: Pre-existing service specifies payload_alignment = 1usize << 62 while the
            // caller opens it with a normal, valid 1-byte alignment request.
            let svc_half_name = "uprotocol/v0/unit/existing_half_align";
            let raw_half_name =
                ServiceName::new(svc_half_name).map_err(|_| TransportError::InvalidServiceName)?;
            let raw_half_align = Alignment::new(HALF_USIZE_ALIGN)
                .ok_or(TransportError::InvalidConfig("alignment setup failed"))?;
            let _existing_half_service = raw_node
                .service_builder(&raw_half_name)
                .publish_subscribe::<[u8]>()
                .user_header::<UProtocolShmHeader>()
                .payload_alignment(raw_half_align)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;

            let caller_half_cfg = ShmServiceConfig::new(svc_half_name, 1, 0).with_root_path(&root);
            assert!(caller_half_cfg.validate().is_ok());
            assert!(matches!(
                Iceoryx2ShmPublisher::open_or_create(&caller_half_cfg),
                Err(TransportError::InvalidConfig(_))
            ));
            assert!(matches!(
                Iceoryx2ShmSubscriber::open_or_create(&caller_half_cfg),
                Err(TransportError::InvalidConfig(_))
            ));

            // Case 2: Pre-existing service specifies payload_alignment = 1usize << 61. Single-chunk
            // layout for 1 byte is 2^62 (valid alone), so publisher creation MUST still reject it
            // via the effective static segment layout check before `publisher_builder().create()`.
            let svc_quarter_name = "uprotocol/v0/unit/existing_quarter_align";
            let raw_quarter_name = ServiceName::new(svc_quarter_name)
                .map_err(|_| TransportError::InvalidServiceName)?;
            let raw_quarter_align = Alignment::new(QUARTER_USIZE_ALIGN)
                .ok_or(TransportError::InvalidConfig("alignment setup failed"))?;
            let _existing_quarter_service = raw_node
                .service_builder(&raw_quarter_name)
                .publish_subscribe::<[u8]>()
                .user_header::<UProtocolShmHeader>()
                .payload_alignment(raw_quarter_align)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;

            let caller_quarter_cfg =
                ShmServiceConfig::new(svc_quarter_name, 1, 0).with_root_path(&root);
            assert!(caller_quarter_cfg.validate().is_ok());
            // Single-chunk layout (2^62) passes `open_service`, so rejection MUST come from
            // `validate_effective_publisher_layout` checking the effective static segment size.
            assert!(open_service(&caller_quarter_cfg).is_ok());
            assert!(matches!(
                Iceoryx2ShmPublisher::open_or_create(&caller_quarter_cfg),
                Err(TransportError::InvalidConfig(_))
            ));

            // Case 3: Pre-existing service specifies a larger but valid 64-byte alignment while the
            // caller requests default 1-byte alignment; publisher and subscriber succeed cleanly.
            let svc_valid_name = "uprotocol/v0/unit/existing_align64";
            let raw_valid_name =
                ServiceName::new(svc_valid_name).map_err(|_| TransportError::InvalidServiceName)?;
            let raw_valid_align = Alignment::new(64)
                .ok_or(TransportError::InvalidConfig("alignment setup failed"))?;
            let _existing_valid_service = raw_node
                .service_builder(&raw_valid_name)
                .publish_subscribe::<[u8]>()
                .user_header::<UProtocolShmHeader>()
                .payload_alignment(raw_valid_align)
                .max_publishers(4)
                .max_subscribers(8)
                .subscriber_max_buffer_size(16)
                .subscriber_max_borrowed_samples(4)
                .enable_safe_overflow(false)
                .create()
                .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;

            let caller_valid_cfg =
                ShmServiceConfig::new(svc_valid_name, 16, 32).with_root_path(&root);
            let sub = Iceoryx2ShmSubscriber::open_or_create(&caller_valid_cfg)?;
            let mut pub_port = Iceoryx2ShmPublisher::open_or_create(&caller_valid_cfg)?;
            pub_port.update_connections()?;
            sub.update_connections()?;
            let receipt = pub_port.publish(b"meta", b"payload")?;
            assert_eq!(receipt.delivered_subscribers, 1);
            let sample = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(sample.metadata(), b"meta");
            assert_eq!(sample.payload(), b"payload");

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn in_process_shm_publish_loan_drop_and_receive() -> Result<(), TransportError> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = format!("/tmp/up-iox2-unit-{}-{}", std::process::id(), nanos);
        let cfg =
            ShmServiceConfig::new("uprotocol/v0/unit/roundtrip", 64, 256).with_root_path(&root);

        let result = (|| -> Result<(), TransportError> {
            let sub = Iceoryx2ShmSubscriber::open_or_create(&cfg)?;
            let mut pub_port = Iceoryx2ShmPublisher::open_or_create(&cfg)?;
            pub_port.update_connections()?;
            sub.update_connections()?;

            // Empty metadata is rejected fail-closed on transmit (`v0` requires `metadata_len > 0`).
            assert_eq!(
                pub_port.loan_frame(0, 16).err(),
                Some(TransportError::EmptyMetadata)
            );
            assert_eq!(
                pub_port.publish(&[], b"payload").err(),
                Some(TransportError::EmptyMetadata)
            );

            // Unsent loan must not deliver anything and must wipe bytes on drop.
            {
                let mut unsent = pub_port.loan_frame(16, 32)?;
                unsent.metadata_mut().fill(0xFE);
                unsent.payload_mut().fill(0xED);
                assert_eq!(unsent.frame_seq(), 0);
            }
            assert!(sub.receive()?.is_none());

            // Default serialized route (`alignment = 1`) handles odd 51-byte metadata with zero gap
            // (`REC-02` Defect #2).
            let mut meta = [0u8; 51];
            for (idx, b) in meta.iter_mut().enumerate() {
                *b = u8::try_from(idx.wrapping_add(1)).unwrap_or(1);
            }
            let mut payload = [0u8; 77];
            for (idx, b) in payload.iter_mut().enumerate() {
                *b = u8::try_from(idx.wrapping_mul(3) & 0xFF).unwrap_or(0);
            }

            let receipt = pub_port.publish(&meta, &payload)?;
            assert_eq!(receipt.frame_seq, 1);
            assert_eq!(receipt.delivered_subscribers, 1);
            assert_eq!(receipt.header, UProtocolShmHeader::new(51, 51, 77, 1));

            let received = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(received.header(), &receipt.header);
            assert_eq!(received.metadata(), &meta);
            assert_eq!(received.payload(), &payload);
            assert_eq!(received.frame_bytes().len(), 128);
            assert_ne!(received.origin_publisher_id(), 0);

            // Empty payload (metadata-only frame) roundtrips cleanly.
            let empty_receipt = pub_port.publish(&meta, &[])?;
            assert_eq!(empty_receipt.header, UProtocolShmHeader::new(51, 51, 0, 1));
            let empty_rx = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(empty_rx.metadata(), &meta);
            assert_eq!(empty_rx.payload(), &[]);
            assert_eq!(empty_rx.frame_bytes().len(), 51);

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn aligned_gap_route_zeroes_gap_aligns_payload_and_matches_v0_golden(
    ) -> Result<(), TransportError> {
        let root = temp_root("aligned-gap");
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/aligned_gap", 5, 6)
            .with_root_path(&root)
            .with_payload_alignment(16);

        let result = (|| -> Result<(), TransportError> {
            let sub = Iceoryx2ShmSubscriber::open_or_create(&cfg)?;
            let mut pub_port = Iceoryx2ShmPublisher::open_or_create(&cfg)?;
            pub_port.update_connections()?;
            sub.update_connections()?;

            let meta = [0x4Du8, 0x45, 0x54, 0x41, 0x05];
            let payload = [0xDEu8, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE];
            let expected_region: [u8; 22] = [
                0x4D, 0x45, 0x54, 0x41, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE,
            ];

            // Pre-dirty the alignment gap bytes directly on the underlying sample before send to
            // prove `LoanedFrame::send` actively zeroes `[metadata_len..payload_offset)`.
            let mut loan = pub_port.loan_frame(meta.len(), payload.len())?;
            assert_eq!(loan.payload_offset(), 16);
            assert_eq!(loan.alignment(), 16);
            loan.metadata_mut().copy_from_slice(&meta);
            loan.payload_mut().copy_from_slice(&payload);
            if let Some(raw_sample) = loan.sample.as_mut() {
                if let Some(gap) = raw_sample.payload_mut().get_mut(5..16) {
                    gap.fill(0xCC);
                }
            }
            let receipt = loan.send()?;
            assert_eq!(receipt.delivered_subscribers, 1);
            assert_eq!(receipt.header, UProtocolShmHeader::new(5, 16, 6, 16));

            #[cfg(target_endian = "little")]
            {
                let expected_hdr_le: [u8; 40] = [
                    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                    0x00, // version=0, reserved=[0; 7]
                    0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // metadata_len=5
                    0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // payload_offset=16
                    0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // payload_len=6
                    0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // alignment=16
                ];
                assert_eq!(receipt.header.to_native_bytes(), expected_hdr_le);
            }

            let rx = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(rx.header(), &receipt.header);
            assert_eq!(rx.metadata(), &meta);
            assert_eq!(rx.payload(), &payload);
            assert_eq!(rx.frame_bytes(), &expected_region);
            assert!(rx.payload().as_ptr().addr().is_multiple_of(16));

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn nonminimal_nonzero_gap_and_tail_accepted_and_legacy_v1_type_name_rejected(
    ) -> Result<(), TransportError> {
        use iceoryx2::prelude::ZeroCopySend;

        // SAFETY: Test-only `#[repr(C)]` POD control struct with the exact `.v0` type name,
        // 40-byte size, and 8-byte alignment, proving our raw service builder attributes match
        // `open_service` when `type_name` is `.v0`.
        #[allow(unsafe_code)]
        #[repr(C)]
        #[derive(Debug, Clone, Copy, Default, ZeroCopySend)]
        #[type_name("uprotocol.shm.UProtocolShmHeader.v0")]
        struct ControlV0Header {
            raw: [u64; 5],
        }

        // SAFETY: Test-only `#[repr(C)]` POD struct identical to `ControlV0Header` except for the
        // retired `.v1` type name, isolating type-name mismatch refusal in `iceoryx2 0.11.0`.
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
        ) -> Result<PortFactory<ipc::Service, [u8], H>, TransportError> {
            let service_name = ServiceName::new(cfg.service_name)
                .map_err(|_| TransportError::InvalidServiceName)?;
            let alignment = Alignment::new(cfg.limits.payload_alignment)
                .ok_or(TransportError::InvalidConfig("alignment setup failed"))?;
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
                .map_err(|_| TransportError::ServiceOpenOrCreateFailed)
        }

        let root = temp_root("v0-interop");
        let result = (|| -> Result<(), TransportError> {
            let mut iox_cfg = Config::default();
            let root_path =
                Path::new(root.as_bytes()).map_err(|_| TransportError::InvalidRootPath)?;
            iox_cfg.global.set_root_path(&root_path);
            let raw_node = NodeBuilder::new()
                .config(&iox_cfg)
                .signal_handling_mode(SignalHandlingMode::Disabled)
                .create::<ipc::Service>()
                .map_err(|_| TransportError::NodeCreateFailed)?;

            // 1a. Positive control: identical raw service attributes with `.v0` type name MUST
            // allow BOTH `Iceoryx2ShmPublisher::open_or_create` and
            // `Iceoryx2ShmSubscriber::open_or_create` to succeed.
            let ctrl_cfg = ShmServiceConfig::new("uprotocol/v0/unit/control_v0_peer", 32, 96)
                .with_root_path(&root)
                .with_payload_alignment(16);
            let _ctrl_v0_svc =
                create_matching_raw_service::<ControlV0Header>(&raw_node, &ctrl_cfg)?;
            let ctrl_sub = Iceoryx2ShmSubscriber::open_or_create(&ctrl_cfg)?;
            let ctrl_pub = Iceoryx2ShmPublisher::open_or_create(&ctrl_cfg)?;
            drop(ctrl_pub);
            drop(ctrl_sub);

            // 1b. Negative test: changing ONLY `type_name` from `.v0` to `.v1` with the exact
            // same service attributes MUST be rejected by BOTH `v0` publisher and subscriber.
            let v1_cfg = ShmServiceConfig::new("uprotocol/v0/unit/legacy_v1_peer", 32, 96)
                .with_root_path(&root)
                .with_payload_alignment(16);
            let _v1_svc = create_matching_raw_service::<LegacyV1Header>(&raw_node, &v1_cfg)?;
            assert_eq!(
                Iceoryx2ShmPublisher::open_or_create(&v1_cfg).err(),
                Some(TransportError::ServiceOpenOrCreateFailed)
            );
            assert_eq!(
                Iceoryx2ShmSubscriber::open_or_create(&v1_cfg).err(),
                Some(TransportError::ServiceOpenOrCreateFailed)
            );

            // 2. Non-minimal gap filled with `0xCC` + non-zero `0xEE` tail (`v0_nonminimal_gap`:
            // meta=5, offset=32, payload=6, align=16, slice_len=42) MUST be accepted on receive.
            let gap_svc_name = "uprotocol/v0/unit/nonminimal_gap";
            let gap_cfg = ShmServiceConfig::new(gap_svc_name, 64, 256)
                .with_root_path(&root)
                .with_payload_alignment(16);
            let sub = Iceoryx2ShmSubscriber::open_or_create(&gap_cfg)?;

            let raw_gap_name =
                ServiceName::new(gap_svc_name).map_err(|_| TransportError::InvalidServiceName)?;
            let raw_gap_svc = raw_node
                .service_builder(&raw_gap_name)
                .publish_subscribe::<[u8]>()
                .user_header::<UProtocolShmHeader>()
                .open()
                .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;
            let raw_pub = raw_gap_svc
                .publisher_builder()
                .initial_max_slice_len(335)
                .allocation_strategy(AllocationStrategy::Static)
                .create()
                .map_err(|_| TransportError::PublisherCreateFailed)?;
            raw_pub
                .update_connections()
                .map_err(|_| TransportError::ConnectionUpdateFailed)?;
            sub.update_connections()?;

            let meta = [0x4Du8, 0x45, 0x54, 0x41, 0x05];
            let payload = [0xDEu8, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE];
            let mut sample = raw_pub
                .loan_slice(42)
                .map_err(|_| TransportError::LoanFailed)?;
            let dst = sample.payload_mut();
            dst.fill(0xCC);
            if let Some(m) = dst.get_mut(..5) {
                m.copy_from_slice(&meta);
            }
            if let Some(p) = dst.get_mut(32..38) {
                p.copy_from_slice(&payload);
            }
            if let Some(t) = dst.get_mut(38..42) {
                t.fill(0xEE);
            }
            *sample.user_header_mut() = UProtocolShmHeader::new(5, 32, 6, 16);
            let delivered = sample.send().map_err(|_| TransportError::SendFailed)?;
            assert_eq!(delivered, 1);

            let rx = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(rx.header(), &UProtocolShmHeader::new(5, 32, 6, 16));
            assert_eq!(rx.metadata(), &meta);
            assert_eq!(rx.payload(), &payload);
            assert_eq!(rx.frame_bytes().len(), 38);

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn profile_enclosing_ceiling_accepted_and_plus_one_rejected_over_live_shm(
    ) -> Result<(), TransportError> {
        let root = temp_root("enclosing-ceiling");
        let result = (|| -> Result<(), TransportError> {
            let mut iox_cfg = Config::default();
            let root_path =
                Path::new(root.as_bytes()).map_err(|_| TransportError::InvalidRootPath)?;
            iox_cfg.global.set_root_path(&root_path);
            let raw_node = NodeBuilder::new()
                .config(&iox_cfg)
                .signal_handling_mode(SignalHandlingMode::Disabled)
                .create::<ipc::Service>()
                .map_err(|_| TransportError::NodeCreateFailed)?;

            // Route 1: (M=5, P=6, A=16) -> Lean profile ceiling M + P + A - 1 = 26.
            let svc_small = "uprotocol/v0/unit/ceiling_5_6_16";
            let cfg_small = ShmServiceConfig::new(svc_small, 5, 6)
                .with_root_path(&root)
                .with_payload_alignment(16);
            assert_eq!(cfg_small.limits.max_frame_bytes_checked(), Some(26));
            let sub_small = Iceoryx2ShmSubscriber::open_or_create(&cfg_small)?;
            let mut pub_small = Iceoryx2ShmPublisher::open_or_create(&cfg_small)?;
            assert_eq!(pub_small.max_frame_bytes, 26);

            let raw_small_name =
                ServiceName::new(svc_small).map_err(|_| TransportError::InvalidServiceName)?;
            let raw_small_svc = raw_node
                .service_builder(&raw_small_name)
                .publish_subscribe::<[u8]>()
                .user_header::<UProtocolShmHeader>()
                .open()
                .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;
            let raw_small_pub = raw_small_svc
                .publisher_builder()
                .initial_max_slice_len(27)
                .allocation_strategy(AllocationStrategy::Static)
                .create()
                .map_err(|_| TransportError::PublisherCreateFailed)?;
            raw_small_pub
                .update_connections()
                .map_err(|_| TransportError::ConnectionUpdateFailed)?;
            pub_small.update_connections()?;
            sub_small.update_connections()?;

            let meta_small = [0x4Du8, 0x45, 0x54, 0x41, 0x05];
            let payload_small = [0xDEu8, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE];

            // Valid 26-byte slice (meta=5, offset=16, payload=6, tail=4) MUST be accepted.
            let mut ok_26 = raw_small_pub
                .loan_slice(26)
                .map_err(|_| TransportError::LoanFailed)?;
            let dst_26 = ok_26.payload_mut();
            dst_26.fill(0);
            if let Some(m) = dst_26.get_mut(..5) {
                m.copy_from_slice(&meta_small);
            }
            if let Some(p) = dst_26.get_mut(16..22) {
                p.copy_from_slice(&payload_small);
            }
            *ok_26.user_header_mut() = UProtocolShmHeader::new(5, 16, 6, 16);
            assert_eq!(ok_26.send().map_err(|_| TransportError::SendFailed)?, 1);

            let rx_26 = sub_small.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(rx_26.header(), &UProtocolShmHeader::new(5, 16, 6, 16));
            assert_eq!(rx_26.metadata(), &meta_small);
            assert_eq!(rx_26.payload(), &payload_small);
            assert_eq!(rx_26.frame_bytes().len(), 22);
            assert!(rx_26.payload().as_ptr().addr().is_multiple_of(16));

            // 27-byte slice exceeds M + P + A - 1 = 26 and MUST be rejected with SliceExceedsRouteMax.
            let mut bad_27 = raw_small_pub
                .loan_slice(27)
                .map_err(|_| TransportError::LoanFailed)?;
            let dst_27 = bad_27.payload_mut();
            dst_27.fill(0);
            if let Some(m) = dst_27.get_mut(..5) {
                m.copy_from_slice(&meta_small);
            }
            if let Some(p) = dst_27.get_mut(16..22) {
                p.copy_from_slice(&payload_small);
            }
            *bad_27.user_header_mut() = UProtocolShmHeader::new(5, 16, 6, 16);
            assert_eq!(bad_27.send().map_err(|_| TransportError::SendFailed)?, 1);

            assert_eq!(
                sub_small.receive().err(),
                Some(TransportError::InvalidFrame(
                    FrameError::SliceExceedsRouteMax {
                        slice_len: 27,
                        max_frame_bytes: 26,
                    }
                ))
            );

            // Standard publisher on (M=5, P=6, A=16) with max_frame_bytes = 26 still delivers cleanly.
            let receipt_small = pub_small.publish(&meta_small, &payload_small)?;
            assert_eq!(receipt_small.delivered_subscribers, 1);
            let rx_pub = sub_small.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(rx_pub.metadata(), &meta_small);
            assert_eq!(rx_pub.payload(), &payload_small);

            // Route 2: (M=64, P=256, A=16) -> Lean profile ceiling M + P + A - 1 = 335.
            let svc_large = "uprotocol/v0/unit/ceiling_64_256_16";
            let cfg_large = ShmServiceConfig::new(svc_large, 64, 256)
                .with_root_path(&root)
                .with_payload_alignment(16);
            assert_eq!(cfg_large.limits.max_frame_bytes_checked(), Some(335));
            let sub_large = Iceoryx2ShmSubscriber::open_or_create(&cfg_large)?;

            let raw_large_name =
                ServiceName::new(svc_large).map_err(|_| TransportError::InvalidServiceName)?;
            let raw_large_svc = raw_node
                .service_builder(&raw_large_name)
                .publish_subscribe::<[u8]>()
                .user_header::<UProtocolShmHeader>()
                .open()
                .map_err(|_| TransportError::ServiceOpenOrCreateFailed)?;
            let raw_large_pub = raw_large_svc
                .publisher_builder()
                .initial_max_slice_len(336)
                .allocation_strategy(AllocationStrategy::Static)
                .create()
                .map_err(|_| TransportError::PublisherCreateFailed)?;
            raw_large_pub
                .update_connections()
                .map_err(|_| TransportError::ConnectionUpdateFailed)?;
            sub_large.update_connections()?;

            let meta_large = [0x3Au8; 64];
            let payload_large = [0x5Cu8; 256];

            // Valid 335-byte slice (meta=64, offset=64, payload=256, tail=15) MUST be accepted.
            let mut ok_335 = raw_large_pub
                .loan_slice(335)
                .map_err(|_| TransportError::LoanFailed)?;
            let dst_335 = ok_335.payload_mut();
            dst_335.fill(0);
            if let Some(m) = dst_335.get_mut(..64) {
                m.copy_from_slice(&meta_large);
            }
            if let Some(p) = dst_335.get_mut(64..320) {
                p.copy_from_slice(&payload_large);
            }
            *ok_335.user_header_mut() = UProtocolShmHeader::new(64, 64, 256, 16);
            assert_eq!(ok_335.send().map_err(|_| TransportError::SendFailed)?, 1);

            let rx_335 = sub_large.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(rx_335.metadata(), &meta_large);
            assert_eq!(rx_335.payload(), &payload_large);
            assert_eq!(rx_335.frame_bytes().len(), 320);

            // 336-byte slice exceeds M + P + A - 1 = 335 and MUST be rejected with SliceExceedsRouteMax.
            let mut bad_336 = raw_large_pub
                .loan_slice(336)
                .map_err(|_| TransportError::LoanFailed)?;
            let dst_336 = bad_336.payload_mut();
            dst_336.fill(0);
            if let Some(m) = dst_336.get_mut(..64) {
                m.copy_from_slice(&meta_large);
            }
            if let Some(p) = dst_336.get_mut(64..320) {
                p.copy_from_slice(&payload_large);
            }
            *bad_336.user_header_mut() = UProtocolShmHeader::new(64, 64, 256, 16);
            assert_eq!(bad_336.send().map_err(|_| TransportError::SendFailed)?, 1);

            assert_eq!(
                sub_large.receive().err(),
                Some(TransportError::InvalidFrame(
                    FrameError::SliceExceedsRouteMax {
                        slice_len: 336,
                        max_frame_bytes: 335,
                    }
                ))
            );

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[test]
    fn loan_credit_exhaustion_recovers_after_drop() -> Result<(), TransportError> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let root = format!("/tmp/up-iox2-credit-{}-{}", std::process::id(), nanos);
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/credit", 32, 96)
            .with_root_path(&root)
            .with_max_loaned_samples(2);

        let result = (|| -> Result<(), TransportError> {
            let mut pub_port = Iceoryx2ShmPublisher::open_or_create(&cfg)?;
            let loan1 = pub_port.loan_frame(16, 16)?;
            let loan2 = pub_port.loan_frame(16, 16)?;
            assert_eq!(
                pub_port.loan_frame(16, 16).err(),
                Some(TransportError::LoanFailed)
            );
            drop(loan1);
            let loan3 = pub_port.loan_frame(16, 16)?;
            drop(loan2);
            drop(loan3);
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

    fn find_publisher_shm_data_file(pub_id: u128) -> Result<std::path::PathBuf, TransportError> {
        let suffix = format!("_{pub_id}.data");
        let entries = std::fs::read_dir("/dev/shm").map_err(|_| TransportError::ReceiveFailed)?;
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                if name.ends_with(&suffix) {
                    return Ok(entry.path());
                }
            }
        }
        Err(TransportError::ReceiveFailed)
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
        assert!(
            before.iter().all(|&b| b != 0),
            "every byte of test header must start non-zero"
        );

        volatile_zero_header(&mut aligned.0);

        let after = read_header_raw_bytes(&aligned.0);
        assert_eq!(after, [0u8; crate::header::HEADER_SIZE]);
        assert_eq!(aligned.0, UProtocolShmHeader::default());
    }

    #[test]
    #[allow(unsafe_code)]
    fn unsent_loan_drop_volatile_scrubs_recycled_slot_and_header_in_live_shm(
    ) -> Result<(), TransportError> {
        let root = temp_root("unsent-scrub");
        let cfg = ShmServiceConfig::new("uprotocol/v0/unit/unsent_scrub", 32, 96)
            .with_root_path(&root)
            .with_max_publishers(1)
            .with_max_subscribers(1)
            .with_max_loaned_samples(1)
            .with_subscriber_max_buffer_size(1)
            .with_subscriber_max_borrowed_samples(1);

        let result = (|| -> Result<(), TransportError> {
            let sub = Iceoryx2ShmSubscriber::open_or_create(&cfg)?;
            let mut pub_port = Iceoryx2ShmPublisher::open_or_create(&cfg)?;
            pub_port.update_connections()?;
            sub.update_connections()?;

            let pub_id = pub_port.publisher.id().value();
            let shm_path = find_publisher_shm_data_file(pub_id)?;

            let pid_seed = u8::try_from(std::process::id() & 0x7F).unwrap_or(1) | 0x01;
            let mut canary_meta = [0u8; 32];
            for (idx, b) in canary_meta.iter_mut().enumerate() {
                let raw = u8::try_from(idx.wrapping_mul(7).wrapping_add(0x31) & 0xFF).unwrap_or(1);
                *b = (raw ^ pid_seed) | 0x01;
            }
            let mut canary_payload = [0u8; 96];
            for (idx, b) in canary_payload.iter_mut().enumerate() {
                // Distinct prefix vs tail bytes so both written prefix and tail bytes are checked.
                let tag = if idx < 16 { 0x41u8 } else { 0x83u8 };
                let raw = u8::try_from(idx.wrapping_mul(11).wrapping_add(usize::from(tag)) & 0xFF)
                    .unwrap_or(1);
                *b = (raw ^ pid_seed) | 0x01;
            }
            let mut full_canary = [0u8; 128];
            if let Some((m, p)) = full_canary.split_at_mut_checked(32) {
                m.copy_from_slice(&canary_meta);
                p.copy_from_slice(&canary_payload);
            }
            assert!(full_canary.iter().all(|&b| b != 0));

            let nonzero_hdr = make_nonzero_header();
            let hdr_bytes = read_header_raw_bytes(&nonzero_hdr);
            assert!(hdr_bytes.iter().all(|&b| b != 0));

            let orig_payload_addr: usize;
            let hdr_offset: usize;
            let payload_offset: usize;

            {
                let mut unsent = pub_port.loan_frame(32, 96)?;
                unsent.metadata_mut().copy_from_slice(&canary_meta);
                unsent.payload_mut().copy_from_slice(&canary_payload);
                {
                    let raw_sample = unsent.sample.as_mut().ok_or(TransportError::LoanFailed)?;
                    *raw_sample.user_header_mut() = nonzero_hdr;
                    orig_payload_addr = raw_sample.payload().as_ptr().addr();
                }

                // Confirm BOTH header bytes and full 128-byte payload canary are live in `/dev/shm`
                // BEFORE `LoanedFrame::drop` runs.
                let shm_before =
                    std::fs::read(&shm_path).map_err(|_| TransportError::ReceiveFailed)?;
                hdr_offset =
                    find_subslice(&shm_before, &hdr_bytes).ok_or(TransportError::ReceiveFailed)?;
                payload_offset = find_subslice(&shm_before, &full_canary)
                    .ok_or(TransportError::ReceiveFailed)?;
                assert!(
                    hdr_offset < payload_offset,
                    "user header must precede payload inside iceoryx2 chunk"
                );
            }
            // `unsent` dropped without sending.
            assert!(sub.receive()?.is_none());

            // Observation A: Immediately inspect live `/dev/shm` BEFORE any subsequent loan.
            // Both the 40-byte `UProtocolShmHeader` and all 128 loaned bytes MUST be zeroed.
            let shm_after = std::fs::read(&shm_path).map_err(|_| TransportError::ReceiveFailed)?;
            let wiped_hdr = shm_after
                .get(hdr_offset..hdr_offset.saturating_add(crate::header::HEADER_SIZE))
                .ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(
                wiped_hdr,
                &[0u8; crate::header::HEADER_SIZE],
                "unsent LoanedFrame::drop must volatile-scrub all 40 header bytes in live SHM"
            );
            let wiped_payload = shm_after
                .get(payload_offset..payload_offset.saturating_add(128))
                .ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(
                wiped_payload, &[0u8; 128],
                "unsent LoanedFrame::drop must volatile-scrub all 128 loaned bytes in live SHM"
            );
            assert!(find_subslice(&shm_after, &full_canary).is_none());
            assert!(find_subslice(&shm_after, &hdr_bytes).is_none());

            // Observation B: Immediately re-loan via raw `iceoryx2::Publisher::loan_slice_uninit`
            // (which does NOT zero payload bytes) and confirm LIFO reuse of the EXACT same chunk
            // exposes all-zero recycled payload bytes.
            // (Note: `iceoryx2::Publisher::loan_chunk` unconditionally overwrites `user_header`
            // with `Default::default()` on re-loan, so header drop-scrub is proven by Observation A.)
            {
                let reloan = pub_port
                    .publisher
                    .loan_slice_uninit(128)
                    .map_err(|_| TransportError::LoanFailed)?;
                let reloan_slice = reloan.payload();
                assert_eq!(
                    reloan_slice.as_ptr().addr(),
                    orig_payload_addr,
                    "iceoryx2 0.11.0 static pool must LIFO-recycle the exact same chunk"
                );
                for (idx, cell) in reloan_slice.iter().enumerate() {
                    // SAFETY: This exact SHM chunk (`orig_payload_addr`) had all 128 bytes
                    // initialized by the prior loan and drop scrub; `u8` has no invalid bit patterns.
                    let byte = unsafe { core::ptr::read_volatile(cell.as_ptr()) };
                    assert_eq!(
                        byte, 0,
                        "recycled uninit slot byte {idx} was not scrubbed to 0"
                    );
                }
            }

            // Observation C: Pre-send validation error BEFORE `self.sample.take()` MUST still
            // invoke `LoanedFrame::drop`'s volatile whole-slot scrub.
            {
                let mut failing = pub_port.loan_frame(32, 96)?;
                failing.metadata_mut().copy_from_slice(&canary_meta);
                failing.payload_mut().copy_from_slice(&canary_payload);
                failing.metadata_len = 0; // force pre-send validation error before take()
                assert_eq!(failing.send(), Err(TransportError::EmptyMetadata));
            }
            assert!(sub.receive()?.is_none());
            let shm_after_send_err =
                std::fs::read(&shm_path).map_err(|_| TransportError::ReceiveFailed)?;
            assert!(find_subslice(&shm_after_send_err, &full_canary).is_none());

            // Observation D: A sent frame MUST NOT be mutated or scrubbed, even if another unsent
            // loan is acquired and dropped while the subscriber holds `ReceivedSample`.
            let sent_meta = [0x3Cu8; 32];
            let sent_payload = [0x7Eu8; 96];
            let receipt = pub_port.publish(&sent_meta, &sent_payload)?;
            assert_eq!(receipt.delivered_subscribers, 1);
            let rx = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            {
                let mut another_unsent = pub_port.loan_frame(32, 96)?;
                another_unsent.metadata_mut().fill(0xEE);
                another_unsent.payload_mut().fill(0xDD);
            }
            assert_eq!(rx.header(), &receipt.header);
            assert_eq!(rx.metadata(), &sent_meta);
            assert_eq!(rx.payload(), &sent_payload);

            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }
}
