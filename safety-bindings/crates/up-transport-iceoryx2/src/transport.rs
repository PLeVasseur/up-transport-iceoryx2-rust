// SPDX-License-Identifier: Apache-2.0
//! Direct-ownership `Iceoryx2ShmPublisher` and `Iceoryx2ShmSubscriber` over
//! `iceoryx2::service::ipc::Service` dynamic `[u8]` slices with [`UProtocolShmHeader`].

use core::alloc::Layout;
use core::fmt;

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

/// Upper bound on static pool buckets matching `iceoryx2_bb_lock_free::mpmc::unique_index_set`'s
/// `capacity < 2^24 - 1` invariant.
const MAX_POOL_BUCKETS: usize = (1usize << 24) - 2;

/// Conservative byte headroom for `iceoryx2_cal::dynamic_storage`'s wrapper header alongside the
/// pool payload and allocator management buffers.
const STORAGE_HEADER_HEADROOM: usize = 4096;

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
    /// Returns `max_metadata_len + max_payload_len` without overflowing `usize` or `u32`.
    #[must_use]
    pub fn max_frame_bytes_checked(&self) -> Option<usize> {
        let _ = u32::try_from(self.max_metadata_len).ok()?;
        let _ = u32::try_from(self.max_payload_len).ok()?;
        self.max_metadata_len.checked_add(self.max_payload_len)
    }

    /// Validates that route limits are well-formed, fit wire header bounds, and produce a valid
    /// checked `iceoryx2` chunk layout.
    pub fn validate(&self) -> Result<usize, TransportError> {
        if !self.payload_alignment.is_power_of_two() {
            return Err(TransportError::InvalidConfig(
                "payload_alignment must be a power of two",
            ));
        }
        let max_bytes = self
            .max_frame_bytes_checked()
            .ok_or(TransportError::InvalidConfig(
                "route frame limits exceed u32/usize bounds",
            ))?;
        if max_bytes == 0 {
            return Err(TransportError::InvalidConfig(
                "max_metadata_len + max_payload_len must be at least 1 byte",
            ));
        }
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
    /// Creates a conservative default configuration for a bounded SHM route.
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
                payload_alignment: 8,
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
    let _ = validate_chunk_layout(&effective_spec, max_frame_bytes)?;

    Ok((node, service, max_frame_bytes))
}

/// Receipt returned after a loaned sample is handed to iceoryx2 for delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishReceipt {
    /// Sequence number stamped in the published header.
    pub frame_seq: u64,
    /// Number of connected subscribers iceoryx2 reported delivering the sample to.
    pub delivered_subscribers: usize,
    /// Complete 40-byte header written into the sample prior to send.
    pub header: UProtocolShmHeader,
}

/// Exclusive write guard for an initialized, unsent shared-memory sample.
///
/// Owns the underlying `iceoryx2::sample_mut::SampleMut` directly with no shadow refcount table.
/// If dropped without calling [`Self::send`], all loaned payload bytes and the user header are
/// zeroed before the slot is returned to iceoryx2. Once [`Self::send`] is invoked, the frame is
/// never mutated again.
pub struct LoanedFrame {
    sample: Option<SampleMut<ipc::Service, [u8], UProtocolShmHeader>>,
    encoding_id: u16,
    frame_seq: u64,
    metadata_len: usize,
    payload_len: usize,
}

impl fmt::Debug for LoanedFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoanedFrame")
            .field("armed", &self.sample.is_some())
            .field("encoding_id", &self.encoding_id)
            .field("frame_seq", &self.frame_seq)
            .field("metadata_len", &self.metadata_len)
            .field("payload_len", &self.payload_len)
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

    /// Returns the mutable payload slice (`metadata_len..metadata_len + payload_len`) inside shared memory.
    #[must_use]
    pub fn payload_mut(&mut self) -> &mut [u8] {
        let end = self.metadata_len.saturating_add(self.payload_len);
        if let Some(ref mut sample) = self.sample {
            sample
                .payload_mut()
                .get_mut(self.metadata_len..end)
                .unwrap_or(&mut [])
        } else {
            &mut []
        }
    }

    /// Returns the sequence number assigned to this loaned frame.
    #[must_use]
    pub const fn frame_seq(&self) -> u64 {
        self.frame_seq
    }

    /// Stamps the validated [`UProtocolShmHeader`] (including CRC-64/XZ) and sends the sample.
    ///
    /// Consumes `self` so no bytes can be mutated after handoff to iceoryx2.
    pub fn send(mut self) -> Result<PublishReceipt, TransportError> {
        let mut sample = self.sample.take().ok_or(TransportError::SendFailed)?;
        let total_len = self
            .metadata_len
            .checked_add(self.payload_len)
            .ok_or(TransportError::LengthOverflow)?;

        let header = {
            let bytes = sample.payload();
            let metadata = bytes
                .get(..self.metadata_len)
                .ok_or(TransportError::LengthOverflow)?;
            let payload = bytes
                .get(self.metadata_len..total_len)
                .ok_or(TransportError::LengthOverflow)?;
            UProtocolShmHeader::with_crc64(self.encoding_id, self.frame_seq, metadata, payload)
                .ok_or(TransportError::LengthOverflow)?
        };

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
            // Unsent loan remains exclusively owned by this publisher: wipe bytes before return.
            sample.payload_mut().fill(0);
            *sample.user_header_mut() = UProtocolShmHeader::default();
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
    next_seq: u64,
}

impl fmt::Debug for Iceoryx2ShmPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Iceoryx2ShmPublisher")
            .field("limits", &self.limits)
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
            next_seq: 0,
        })
    }

    /// Loans an initialized shared-memory frame of exact size `metadata_len + payload_len`.
    ///
    /// All bytes are zero-initialized prior to handing out mutable views.
    pub fn loan_frame(
        &mut self,
        encoding_id: u16,
        metadata_len: usize,
        payload_len: usize,
    ) -> Result<LoanedFrame, TransportError> {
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
        let total_len = metadata_len
            .checked_add(payload_len)
            .ok_or(TransportError::LengthOverflow)?;
        let next_after = self
            .next_seq
            .checked_add(1)
            .ok_or(TransportError::SequenceExhausted)?;

        let sample = self
            .publisher
            .loan_slice(total_len)
            .map_err(|_| TransportError::LoanFailed)?;

        let frame_seq = self.next_seq;
        self.next_seq = next_after;

        Ok(LoanedFrame {
            sample: Some(sample),
            encoding_id,
            frame_seq,
            metadata_len,
            payload_len,
        })
    }

    /// Loans a shared-memory slice, writes `metadata || payload`, stamps the header, and sends.
    pub fn publish(
        &mut self,
        encoding_id: u16,
        metadata: &[u8],
        payload: &[u8],
    ) -> Result<PublishReceipt, TransportError> {
        let mut loan = self.loan_frame(encoding_id, metadata.len(), payload.len())?;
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

    /// Returns the next frame sequence number that will be assigned.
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
    /// Returns the validated 40-byte [`UProtocolShmHeader`].
    #[must_use]
    pub const fn header(&self) -> &UProtocolShmHeader {
        &self.header
    }

    /// Returns the validated metadata slice borrowed from the underlying shared-memory sample.
    #[must_use]
    pub fn metadata(&self) -> &[u8] {
        self.sample
            .payload()
            .get(..self.layout.metadata_len)
            .unwrap_or(&[])
    }

    /// Returns the validated payload slice borrowed from the underlying shared-memory sample.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        self.sample
            .payload()
            .get(self.layout.metadata_len..self.layout.total_len)
            .unwrap_or(&[])
    }

    /// Returns the full validated `metadata || payload` slice borrowed from the sample.
    #[must_use]
    pub fn frame_bytes(&self) -> &[u8] {
        self.sample
            .payload()
            .get(..self.layout.total_len)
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

    /// Polls one sample from iceoryx2, validating transport length, header, and integrity before
    /// exposing any byte slice.
    ///
    /// Invalid samples are rejected with [`TransportError::InvalidFrame`] without panicking and
    /// their owned `Sample` is dropped immediately.
    pub fn receive(&self) -> Result<Option<ReceivedSample>, TransportError> {
        let Some(sample) = self
            .subscriber
            .receive()
            .map_err(|_| TransportError::ReceiveFailed)?
        else {
            return Ok(None);
        };

        // Check peer-supplied slice length from iceoryx2's header BEFORE forming a `&[u8]` slice.
        let raw_elements = sample.header().number_of_elements();
        let slice_len = usize::try_from(raw_elements)
            .map_err(|_| FrameError::SliceLengthUnrepresentable { raw_elements })?;

        let header = *sample.user_header();
        let layout = header.validate_layout(slice_len, &self.limits)?;

        // Layout and bounds passed; now read the bounded byte region and verify checksum.
        header.verify_bytes(sample.payload(), layout)?;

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

        let zero_total = RouteLimits {
            max_metadata_len: 0,
            max_payload_len: 0,
            payload_alignment: 8,
        };
        assert!(matches!(
            zero_total.validate(),
            Err(TransportError::InvalidConfig(_))
        ));

        let empty_name = ShmServiceConfig::new("", 32, 96);
        assert!(matches!(
            empty_name.validate(),
            Err(TransportError::InvalidConfig(_))
        ));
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

        // AST-14 P0 reproducer: payload_alignment = 1usize << 62 with 1-byte max payload rounds
        // headers + 1 byte to 2^62 each, summing to 2^63 > isize::MAX.
        let cfg_half = ShmServiceConfig::new("uprotocol/v1/reject/half", 0, 1)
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
        let cfg_top = ShmServiceConfig::new("uprotocol/v1/reject/top", 0, 1)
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

        // 1usize << 61 with 1 byte yields a 2^62 single chunk, which fits Layout alone, yet
        // multiplying by the preallocated static segment sample count (>= 3) exceeds isize::MAX.
        let cfg_quarter = ShmServiceConfig::new("uprotocol/v1/reject/quarter", 0, 1)
            .with_root_path(&root)
            .with_payload_alignment(QUARTER_USIZE_ALIGN);
        assert!(cfg_quarter.limits.validate().is_ok());
        assert!(matches!(
            cfg_quarter.validate(),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            Iceoryx2ShmPublisher::open_or_create(&cfg_quarter),
            Err(TransportError::InvalidConfig(_))
        ));

        // Zero and non-power-of-two alignments rejected live before node/service/publisher creation.
        for bad_align in [0usize, 3, 6, 12, usize::MAX] {
            let cfg_bad = ShmServiceConfig::new("uprotocol/v1/reject/nonpow2", 0, 16)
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
                ShmServiceConfig::new("uprotocol/v1/reject/huge-payload", 0, huge_payload)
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

        // u32::MAX payload with large power-of-two alignment passes u32 check, caught by chunk layout.
        #[cfg(target_pointer_width = "64")]
        {
            let max_u32 = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
            let cfg_u32_huge = ShmServiceConfig::new("uprotocol/v1/reject/u32-align", 0, max_u32)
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
            // caller opens it with a normal, valid 8-byte alignment request.
            let svc_half_name = "uprotocol/v1/unit/existing_half_align";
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

            let caller_half_cfg = ShmServiceConfig::new(svc_half_name, 0, 1).with_root_path(&root);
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
            let svc_quarter_name = "uprotocol/v1/unit/existing_quarter_align";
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
                ShmServiceConfig::new(svc_quarter_name, 0, 1).with_root_path(&root);
            assert!(caller_quarter_cfg.validate().is_ok());
            // Single-chunk layout (2^62) passes `open_service`, so rejection MUST come from
            // `validate_effective_publisher_layout` checking the effective static segment size.
            assert!(open_service(&caller_quarter_cfg).is_ok());
            assert!(matches!(
                Iceoryx2ShmPublisher::open_or_create(&caller_quarter_cfg),
                Err(TransportError::InvalidConfig(_))
            ));

            // Case 3: Pre-existing service specifies a larger but valid 64-byte alignment while the
            // caller requests default 8-byte alignment; publisher and subscriber succeed cleanly.
            let svc_valid_name = "uprotocol/v1/unit/existing_align64";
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
            let receipt = pub_port.publish(0x0010, b"meta", b"payload")?;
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
            ShmServiceConfig::new("uprotocol/v1/unit/roundtrip", 64, 256).with_root_path(&root);

        let result = (|| -> Result<(), TransportError> {
            let sub = Iceoryx2ShmSubscriber::open_or_create(&cfg)?;
            let mut pub_port = Iceoryx2ShmPublisher::open_or_create(&cfg)?;
            pub_port.update_connections()?;
            sub.update_connections()?;

            // Unsent loan must not deliver anything and must wipe bytes on drop.
            {
                let mut unsent = pub_port.loan_frame(0x0001, 16, 32)?;
                unsent.metadata_mut().fill(0xFE);
                unsent.payload_mut().fill(0xED);
                assert_eq!(unsent.frame_seq(), 0);
            }
            assert!(sub.receive()?.is_none());

            // Real publish with 128-byte serialized frame (32B metadata + 96B payload).
            let mut meta = [0u8; 32];
            for (idx, b) in meta.iter_mut().enumerate() {
                *b = u8::try_from(idx).unwrap_or(0);
            }
            let mut payload = [0u8; 96];
            for (idx, b) in payload.iter_mut().enumerate() {
                *b = u8::try_from(idx.wrapping_mul(3) & 0xFF).unwrap_or(0);
            }

            let receipt = pub_port.publish(0x0007, &meta, &payload)?;
            assert_eq!(receipt.frame_seq, 1);
            assert_eq!(receipt.delivered_subscribers, 1);

            let received = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(received.header(), &receipt.header);
            assert_eq!(received.metadata(), &meta);
            assert_eq!(received.payload(), &payload);
            assert_eq!(received.frame_bytes().len(), 128);
            assert_ne!(received.origin_publisher_id(), 0);

            // Empty payload (metadata-only frame) roundtrips cleanly.
            let empty_receipt = pub_port.publish(0x0008, &meta, &[])?;
            assert_eq!(empty_receipt.header.metadata_len, 32);
            assert_eq!(empty_receipt.header.payload_len, 0);
            let empty_rx = sub.receive()?.ok_or(TransportError::ReceiveFailed)?;
            assert_eq!(empty_rx.metadata(), &meta);
            assert_eq!(empty_rx.payload(), &[]);
            assert_eq!(empty_rx.frame_bytes().len(), 32);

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
        let cfg = ShmServiceConfig::new("uprotocol/v1/unit/credit", 32, 96)
            .with_root_path(&root)
            .with_max_loaned_samples(2);

        let result = (|| -> Result<(), TransportError> {
            let mut pub_port = Iceoryx2ShmPublisher::open_or_create(&cfg)?;
            let loan1 = pub_port.loan_frame(1, 16, 16)?;
            let loan2 = pub_port.loan_frame(1, 16, 16)?;
            assert_eq!(
                pub_port.loan_frame(1, 16, 16).err(),
                Some(TransportError::LoanFailed)
            );
            drop(loan1);
            let loan3 = pub_port.loan_frame(1, 16, 16)?;
            drop(loan2);
            drop(loan3);
            Ok(())
        })();

        let _ = std::fs::remove_dir_all(&root);
        result
    }
}
