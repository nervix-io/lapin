use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

/// The bounds on what each consumer of a connection buffers, shared by the connection's
/// consumers, its IO loop and its heartbeat: how many deliveries a stream consumer holds, and how
/// large a body a consumer assembles.
///
/// A consumer marks itself full once it buffers as many deliveries as the bound allows, and no
/// longer full once the application took one of them or the consumer stopped being an active
/// stream consumer (it was cancelled, got a delegate, or was dropped). While any consumer of an
/// open connection is full, the IO loop neither parses nor reads, so TCP flow control holds the
/// server back, and the heartbeat does not count the unread frames as a silent server.
///
/// Without a bound, nothing is ever full and the connection reads as before.
///
/// A consumer refuses a delivery whose content header announces a body larger than the
/// connection's maximum delivery size: it drops the body's frames as they arrive and yields an
/// [`ErrorKind::DeliveryTooLarge`](crate::ErrorKind::DeliveryTooLarge) in place of the delivery.
/// Without a maximum, a consumer assembles every body.
#[derive(Clone, Debug, Default)]
pub(crate) struct ConsumerBufferLimit {
    inner: Arc<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    capacity: Option<NonZeroUsize>,
    max_delivery_size: Option<NonZeroUsize>,
    full_consumers: AtomicUsize,
}

impl ConsumerBufferLimit {
    pub(crate) fn new(
        capacity: Option<NonZeroUsize>,
        max_delivery_size: Option<NonZeroUsize>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                capacity,
                max_delivery_size,
                full_consumers: AtomicUsize::new(0),
            }),
        }
    }

    /// The most deliveries a consumer buffers before the connection stops reading, if bounded.
    pub(crate) fn capacity(&self) -> Option<NonZeroUsize> {
        self.inner.capacity
    }

    /// The largest body, in bytes, a consumer assembles, if bounded.
    pub(crate) fn max_delivery_size(&self) -> Option<NonZeroUsize> {
        self.inner.max_delivery_size
    }

    /// Whether some consumer filled its buffer and the application has not taken half of it yet.
    pub(crate) fn holds_reads(&self) -> bool {
        self.inner.full_consumers.load(Ordering::Acquire) > 0
    }

    /// One more consumer filled its buffer.
    pub(crate) fn hold(&self) {
        self.inner.full_consumers.fetch_add(1, Ordering::AcqRel);
    }

    /// A consumer that filled its buffer has room again. Each call follows one call to
    /// [`Self::hold`] by the same consumer.
    pub(crate) fn release(&self) {
        self.inner.full_consumers.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_are_held_while_any_consumer_is_full() {
        let limit = ConsumerBufferLimit::new(NonZeroUsize::new(2), None);
        assert_eq!(limit.capacity(), NonZeroUsize::new(2));
        assert!(!limit.holds_reads());

        limit.hold();
        limit.hold();
        assert!(limit.holds_reads());

        limit.release();
        assert!(limit.holds_reads(), "the other consumer is still full");

        limit.release();
        assert!(!limit.holds_reads());
    }

    #[test]
    fn an_unbounded_limit_has_no_capacity() {
        let limit = ConsumerBufferLimit::default();
        assert_eq!(limit.capacity(), None);
        assert_eq!(limit.max_delivery_size(), None);
        assert!(!limit.holds_reads());
    }

    #[test]
    fn the_maximum_delivery_size_is_kept_apart_from_the_capacity() {
        let limit = ConsumerBufferLimit::new(None, NonZeroUsize::new(1024));
        assert_eq!(limit.capacity(), None);
        assert_eq!(limit.max_delivery_size(), NonZeroUsize::new(1024));
        assert!(!limit.holds_reads());
    }
}
