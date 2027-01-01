// SPDX-License-Identifier: Apache-2.0
//! Direct-ownership `Iceoryx2ShmPublisher` and `Iceoryx2ShmSubscriber` over
//! `iceoryx2::service::ipc::Service` dynamic `[u8]` slices with [`UProtocolShmHeader`].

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
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;

use crate::error::{FrameError, TransportError};
use crate::header::{UProtocolShmHeader, ValidatedFrameLayout};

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

    /// Validates that route limits are well-formed and fit wire header bounds.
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
        self.limits.validate()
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

    #[test]
    fn route_limits_validation_rejects_bad_configs() {
        let bad_align = RouteLimits {
            max_metadata_len: 32,
            max_payload_len: 96,
            payload_alignment: 3,
        };
        assert!(bad_align.validate().is_err());

        let zero_total = RouteLimits {
            max_metadata_len: 0,
            max_payload_len: 0,
            payload_alignment: 8,
        };
        assert!(zero_total.validate().is_err());

        let empty_name = ShmServiceConfig::new("", 32, 96);
        assert!(empty_name.validate().is_err());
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
