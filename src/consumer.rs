use crate::{
    BasicProperties, Error, Result,
    channel_closer::ChannelCloser,
    consumer_buffer_limit::ConsumerBufferLimit,
    consumer_canceler::ConsumerCanceler,
    consumer_status::{ConsumerState, ConsumerStatus},
    error_holder::ErrorHolder,
    internal_rpc::InternalRPCHandle,
    listener::Listener,
    message::{Delivery, DeliveryResult},
    options::BasicConsumeOptions,
    types::{ChannelId, PayloadSize},
    types::{FieldTable, ShortString},
};
use flume::{Receiver, Sender};
use futures_core::stream::Stream;
use std::{
    fmt,
    future::{self, Future},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll},
};
use tracing::{error, trace};

/// Callback-based alternative to polling a [`Consumer`] stream.
///
/// Implement this trait and pass your implementation to `Consumer::set_delegate`
/// to have deliveries dispatched automatically instead of polling the stream.
/// Any `async Fn(DeliveryResult) -> ()` closure also implements this trait.
pub trait ConsumerDelegate: Send + Sync {
    /// Called for each new delivery (or cancellation / error) from the server.
    fn on_new_delivery(&self, delivery: DeliveryResult)
    -> Pin<Box<dyn Future<Output = ()> + Send>>;
    /// Called when the consumer is asked to discard any buffered messages (e.g. on channel close).
    fn drop_prefetched_messages(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(future::ready(()))
    }
}

impl<
    F: Future<Output = ()> + Send + 'static,
    DeliveryHandler: Fn(DeliveryResult) -> F + Send + Sync + 'static,
> ConsumerDelegate for DeliveryHandler
{
    fn on_new_delivery(
        &self,
        delivery: DeliveryResult,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(self(delivery))
    }
}

/// Continuously consumes message from a Queue.
///
/// A consumer represents a stream of messages created from
/// the [basic.consume](https://www.rabbitmq.com/amqp-0-9-1-quickref.html#basic.consume) AMQP command.
/// It continuously receives messages from the queue, as opposed to the
/// [basic.get](https://www.rabbitmq.com/amqp-0-9-1-quickref.html#basic.get) command, which
/// retrieves only a single message.
///
/// A consumer is obtained by calling [`Channel::basic_consume`](crate::Channel::basic_consume) with the queue name.
///
/// New messages from this consumer can be accessed by obtaining the iterator from the consumer.
/// This iterator returns new messages and the associated channel in the form of a
/// [`DeliveryResult`] for as long as the consumer is subscribed to the queue.
///
/// It is also possible to set a delegate to be spawned via [`set_delegate`](Consumer::set_delegate).
///
/// ## Message acknowledgment
///
/// There are two ways of acknowledging a message:
///
/// * If the flag [`BasicConsumeOptions::no_ack`](crate::options::BasicConsumeOptions::no_ack) is set to `true` while obtaining the consumer from
///   [`Channel::basic_consume`](crate::Channel::basic_consume), the server implicitely acknowledges each message after it has been
///   sent.
/// * If the flag [`BasicConsumeOptions::no_ack`](crate::options::BasicConsumeOptions::no_ack) is set to `false`, a message has to be explicitly
///   acknowledged or rejected with [`Acker::ack`](crate::Acker::ack),
///   [`Acker::nack`](crate::Acker::nack) or [`Acker::reject`](crate::Acker::reject). See the documentation at [`Delivery`]
///   for further information.
///
/// Also see the RabbitMQ documentation about
/// [Acknowledgement Modes](https://www.rabbitmq.com/consumers.html#acknowledgement-modes).
///
/// ## Consumer Prefetch
///
/// To limit the maximum number of unacknowledged messages arriving, you can call [`Channel::basic_qos`](crate::Channel::basic_qos)
/// before creating the consumer.
///
/// Also see the RabbitMQ documentation about
/// [Consumer Prefetch](https://www.rabbitmq.com/consumer-prefetch.html).
///
/// ## Cancel subscription
///
/// To stop receiving messages, call [`Channel::basic_cancel`](crate::Channel::basic_cancel) with the consumer tag of this
/// consumer.
///
/// ## Example
/// ```rust,no_run
/// use async_rs::{Runtime, traits::*};
/// use lapin::{options::*, types::FieldTable, Connection, ConnectionProperties, Result};
/// use futures_lite::stream::StreamExt;
/// use std::future::Future;
///
/// fn main() -> Result<()> {
///     let addr = std::env::var("AMQP_ADDR").unwrap_or_else(|_| "amqp://127.0.0.1:5672/%2f".into());
///     let runtime = lapin::runtime::default_runtime().unwrap();
///
///     runtime.clone().block_on(async move {
///         let conn = Connection::connect_with_runtime(
///             &addr,
///             ConnectionProperties::default(),
///             runtime,
///         )
///         .await?;
///         let channel = conn.create_channel().await?;
///         let mut consumer = channel
///             .basic_consume(
///                 "hello".into(),
///                 "my_consumer".into(),
///                 BasicConsumeOptions::default(),
///                 FieldTable::default(),
///             )
///             .await?;
///
///         while let Some(delivery) = consumer.next().await {
///             let delivery = delivery.expect("error in consumer");
///             delivery
///                 .ack(BasicAckOptions::default())
///                 .await?;
///         }
///         Ok(())
///     })
/// }
/// ```
#[derive(Clone)]
pub struct Consumer {
    consumer_tag: ShortString,
    inner: Arc<Mutex<Inner>>,
    status: ConsumerStatus,
    internal_rpc: InternalRPCHandle,
    channel_closer: Option<Arc<ChannelCloser>>,
    consumer_canceler: Option<Arc<ConsumerCanceler>>,
    queue: ShortString,
    options: BasicConsumeOptions,
    arguments: FieldTable,
    deliveries_in: Sender<DeliveryResult>,
    listener: Listener,
    error: ErrorHolder,
}

impl Consumer {
    pub(crate) fn new(
        consumer_tag: ShortString,
        internal_rpc: InternalRPCHandle,
        channel_closer: Option<Arc<ChannelCloser>>,
        queue: ShortString,
        options: BasicConsumeOptions,
        arguments: FieldTable,
        buffer_limit: ConsumerBufferLimit,
    ) -> Self {
        let (sender, receiver) = flume::unbounded();
        let status = ConsumerStatus::default();
        Self {
            consumer_tag: consumer_tag.clone(),
            inner: Arc::new(Mutex::new(Inner::new(
                consumer_tag,
                receiver,
                internal_rpc.clone(),
                buffer_limit,
            ))),
            status,
            internal_rpc,
            channel_closer,
            consumer_canceler: None,
            queue,
            options,
            arguments,
            deliveries_in: sender,
            listener: Listener::default(),
            error: ErrorHolder::default(),
        }
    }

    pub(crate) fn external(&self, channel_id: ChannelId) -> Self {
        let mut consumer = self.clone();
        consumer.consumer_canceler = Some(Arc::new(ConsumerCanceler::new(
            channel_id,
            self.consumer_tag.clone(),
            self.status.clone(),
            self.internal_rpc.clone(),
        )));
        consumer
    }

    /// Gets the consumer tag.
    ///
    /// If no consumer tag was specified when obtaining the consumer from the channel,
    /// this contains the server generated consumer tag.
    #[must_use]
    pub fn tag(&self) -> ShortString {
        self.consumer_tag.clone()
    }

    /// Get the name of the queue we're consuming
    #[must_use]
    pub fn queue(&self) -> ShortString {
        self.queue.clone()
    }

    pub(crate) fn options(&self) -> BasicConsumeOptions {
        self.options
    }

    pub(crate) fn arguments(&self) -> FieldTable {
        self.arguments.clone()
    }

    /// Automatically spawns the delegate on the executor for each message.
    ///
    /// Enables parallel handling of the messages.
    pub fn set_delegate<D: ConsumerDelegate + 'static>(&self, delegate: D) {
        let mut inner = self.lock_inner();
        let mut status = self.status.write();
        while let Some(delivery) = inner.next_delivery() {
            self.internal_rpc
                .spawn_infallible(delegate.on_new_delivery(delivery));
        }
        status.set_delegate(Some(Arc::new(delegate)));
        inner.refresh_hold(status.state());
    }

    pub(crate) fn reset(&self) {
        let mut inner = self.lock_inner();
        inner.reset(self.options.no_ack, self.status.delegate());
        inner.refresh_hold(self.status.state());
    }

    pub(crate) fn start_new_delivery(&self, delivery: Delivery) {
        self.lock_inner().current_message = Some(delivery);
    }

    pub(crate) fn handle_content_header_frame(
        &self,
        size: PayloadSize,
        properties: BasicProperties,
    ) {
        let mut inner = self.lock_inner();
        let delivery = inner.handle_content_header_frame(size, properties);
        self.check_new_delivery(&mut inner, delivery);
    }

    pub(crate) fn handle_body_frame(&self, remaining_size: PayloadSize, payload: Vec<u8>) {
        let mut inner = self.lock_inner();
        let delivery = inner.handle_body_frame(remaining_size, payload);
        self.check_new_delivery(&mut inner, delivery);
    }

    pub(crate) fn drop_prefetched_messages(&self) {
        let mut inner = self.lock_inner();
        inner.drop_prefetched_messages(self.status.delegate());
        inner.refresh_hold(self.status.state());
    }

    pub(crate) fn start_cancel(&self) {
        self.status.write().start_cancel();
        self.refresh_hold();
    }

    pub(crate) fn cancel(&self) {
        trace!(consumer_tag=%self.consumer_tag, "cancel");
        {
            let mut status = self.status.write();
            self.dispatch(
                Ok(None),
                "failed to send cancel to consumer",
                status.delegate(),
            );
            status.cancel();
        }
        self.refresh_hold();
    }

    pub(crate) fn send_error(&self, error: Error) {
        trace!(consumer_tag=%self.consumer_tag, "send_error");
        self.dispatch(
            Err(error),
            "failed to send error to consumer",
            self.status.delegate(),
        );
        self.refresh_hold();
    }

    pub(crate) fn set_error(&self, error: Error) {
        trace!(consumer_tag=%self.consumer_tag, "set_error");
        if let Err(cascading) = self.error.set(error.clone()) {
            error!(%cascading, consumer_tag=%self.consumer_tag, "consumer already has an error");
        }
        self.send_error(error);
        self.cancel();
    }

    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn next_delivery(&self) -> Option<DeliveryResult> {
        let mut inner = self.lock_inner();
        trace!(consumer_tag=%inner.tag, "consumer poll; acquired inner lock");
        let delivery = inner.next_delivery();
        if delivery.is_some() {
            inner.refresh_hold(self.status.state());
        }
        delivery
    }

    /// Whether this consumer holds the connection's reads follows what it buffers and its state:
    /// see [`Inner::refresh_hold`].
    fn refresh_hold(&self) {
        let mut inner = self.lock_inner();
        inner.refresh_hold(self.status.state());
    }

    fn check_new_delivery(&self, inner: &mut Inner, delivery: Option<Delivery>) {
        if let Some(delivery) = delivery {
            self.dispatch(
                Ok(Some(delivery)),
                "failed to send delivery to consumer",
                self.status.delegate(),
            );
            inner.refresh_hold(self.status.state());
        }
    }

    fn dispatch(
        &self,
        delivery: DeliveryResult,
        error: &'static str,
        delegate: Option<Arc<dyn ConsumerDelegate>>,
    ) {
        if let Some(delegate) = delegate {
            self.internal_rpc
                .spawn_infallible(delegate.on_new_delivery(delivery));
        } else if let Err(err) = self.deliveries_in.send(delivery) {
            error!(?err, error);
        }
        self.listener.notify();
    }
}

impl fmt::Debug for Consumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Consumer");
        if let Ok(inner) = self.inner.try_lock() {
            debug.field("tag", &inner.tag);
        }
        if let Some(status) = self.status.try_read() {
            debug.field("state", &status.state());
        }
        debug.finish()
    }
}

// This impl is there only to silence warnings
impl Drop for Consumer {
    fn drop(&mut self) {
        drop(self.consumer_canceler.take());
        drop(self.channel_closer.take());
    }
}

struct Inner {
    current_message: Option<Delivery>,
    deliveries_out: Receiver<DeliveryResult>,
    internal_rpc: InternalRPCHandle,
    tag: ShortString,
    buffer_limit: ConsumerBufferLimit,
    /// Whether this consumer counts as full in `buffer_limit`, holding the connection's reads.
    holds_reads: bool,
}

impl Inner {
    fn new(
        consumer_tag: ShortString,
        deliveries_out: Receiver<DeliveryResult>,
        internal_rpc: InternalRPCHandle,
        buffer_limit: ConsumerBufferLimit,
    ) -> Self {
        Self {
            current_message: None,
            deliveries_out,
            internal_rpc,
            tag: consumer_tag,
            buffer_limit,
            holds_reads: false,
        }
    }

    /// Holds the connection's reads once this consumer is an active stream consumer that
    /// buffers as many deliveries as the connection's bound allows, and releases them, waking the
    /// IO loop up, once the application took half of them (rounded up), or as soon as it stops
    /// being an active stream consumer: once it is being cancelled, was cancelled, or has a
    /// delegate. Reading on only after half the buffer is free lets the IO loop parse that half
    /// in one go, instead of waking up for every delivery the application takes.
    fn refresh_hold(&mut self, state: ConsumerState) {
        let Some(capacity) = self.buffer_limit.capacity() else {
            return;
        };
        let buffered = self.deliveries_out.len();
        let full = state == ConsumerState::Active
            && if self.holds_reads {
                buffered > capacity.get() / 2
            } else {
                buffered >= capacity.get()
            };
        if full == self.holds_reads {
            return;
        }
        self.holds_reads = full;
        if full {
            trace!(consumer_tag=%self.tag, "consumer buffer full, holding the connection's reads");
            self.buffer_limit.hold();
        } else {
            trace!(consumer_tag=%self.tag, "consumer buffer has room, releasing the connection's reads");
            self.release_hold();
        }
    }

    fn release_hold(&self) {
        self.buffer_limit.release();
        self.internal_rpc.wake_io_loop();
    }

    fn reset(&mut self, no_ack: bool, delegate: Option<Arc<dyn ConsumerDelegate>>) {
        if !no_ack {
            self.drop_prefetched_messages(delegate);
        }
        self.current_message = None;
    }

    fn next_delivery(&mut self) -> Option<DeliveryResult> {
        self.deliveries_out.try_recv().ok()
    }

    fn handle_content_header_frame(
        &mut self,
        size: PayloadSize,
        properties: BasicProperties,
    ) -> Option<Delivery> {
        if let Some(delivery) = self.current_message.as_mut() {
            delivery.properties = properties;
        }
        self.check_new_delivery_complete(size == 0)
    }

    fn handle_body_frame(
        &mut self,
        remaining_size: PayloadSize,
        payload: Vec<u8>,
    ) -> Option<Delivery> {
        if let Some(delivery) = self.current_message.as_mut() {
            delivery.receive_content(payload);
        }
        self.check_new_delivery_complete(remaining_size == 0)
    }

    fn check_new_delivery_complete(&mut self, complete: bool) -> Option<Delivery> {
        if !complete {
            return None;
        }
        self.current_message
            .take()
            .inspect(|_| trace!(consumer_tag=%self.tag, "new_delivery"))
    }

    fn drop_prefetched_messages(&mut self, delegate: Option<Arc<dyn ConsumerDelegate>>) {
        trace!(consumer_tag=%self.tag, "drop_prefetched_messages");
        if let Some(delegate) = delegate {
            self.internal_rpc
                .spawn_infallible(delegate.drop_prefetched_messages());
        }
        while let Some(delivery) = self.next_delivery() {
            if let Ok(Some(delivery)) = delivery {
                delivery.acker.invalidate();
            }
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // The last handle on this consumer is gone: nothing will take what it buffers.
        if self.holds_reads {
            self.holds_reads = false;
            self.release_hold();
        }
    }
}

impl Stream for Consumer {
    type Item = Result<Delivery>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        trace!("consumer poll_next");
        loop {
            self.listener.arm();
            let delivery = self.next_delivery();
            if delivery.is_none() {
                trace!(consumer_tag=%self.consumer_tag, "delivery; status=NotReady");
            }
            if let Some(delivery) = delivery {
                self.listener.disarm();
                return match delivery {
                    Ok(Some(delivery)) => {
                        trace!(
                            consumer_tag=%self.consumer_tag,
                            delivery_tag=?delivery.delivery_tag,
                            "delivery"
                        );
                        Poll::Ready(Some(Ok(delivery)))
                    }
                    Ok(None) => {
                        trace!(consumer_tag=%self.consumer_tag, "consumer canceled");
                        Poll::Ready(None)
                    }
                    Err(error) => Poll::Ready(Some(Err(error))),
                };
            }
            match self.listener.poll(cx) {
                Poll::Ready(()) => {}
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    use crate::{
        ConnectionStatus, ErrorKind, auth::DefaultAuthProvider, frames::Frames,
        heartbeat::Heartbeat, internal_rpc::InternalRPC, runtime, secret_update::SecretUpdate,
        socket_state::SocketState, types::DeliveryTag, uri::AMQPUri,
    };

    use std::{
        num::NonZeroUsize,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
    };

    use futures_lite::stream::StreamExt;

    struct Counter(AtomicUsize);

    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn create_consumer(tag: &str, queue: &str) -> Consumer {
        let uri = AMQPUri::default();
        let status = ConnectionStatus::new(&uri);
        let runtime = runtime::default_runtime().unwrap();
        let heartbeat = Heartbeat::new(
            status.clone(),
            runtime.clone(),
            ConsumerBufferLimit::default(),
        );
        let auth_provider = Arc::new(DefaultAuthProvider::new(&uri));
        let secret_update = SecretUpdate::new(status.clone(), runtime.clone(), auth_provider);
        let socket_state = SocketState::default();
        let internal_rpc = InternalRPC::new(
            runtime,
            heartbeat,
            secret_update,
            Frames::default(),
            socket_state.handle(),
        );
        Consumer::new(
            ShortString::from(tag),
            internal_rpc.handle(),
            None,
            queue.into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
            ConsumerBufferLimit::default(),
        )
    }

    fn create_bounded_consumer(limit: ConsumerBufferLimit) -> (Consumer, SocketState) {
        let uri = AMQPUri::default();
        let status = ConnectionStatus::new(&uri);
        let runtime = runtime::default_runtime().unwrap();
        let heartbeat = Heartbeat::new(status.clone(), runtime.clone(), limit.clone());
        let auth_provider = Arc::new(DefaultAuthProvider::new(&uri));
        let secret_update = SecretUpdate::new(status.clone(), runtime.clone(), auth_provider);
        let socket_state = SocketState::default();
        let internal_rpc = InternalRPC::new(
            runtime,
            heartbeat,
            secret_update,
            Frames::default(),
            socket_state.handle(),
        );
        let consumer = Consumer::new(
            ShortString::from("bounded-consumer"),
            internal_rpc.handle(),
            None,
            "test".into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
            limit,
        );
        (consumer, socket_state)
    }

    fn bounded(capacity: usize) -> ConsumerBufferLimit {
        ConsumerBufferLimit::new(NonZeroUsize::new(capacity))
    }

    /// The IO loop hands `consumer` a complete delivery with an empty body.
    fn deliver(consumer: &Consumer, delivery_tag: DeliveryTag) {
        consumer.start_new_delivery(Delivery::new(
            1,
            delivery_tag,
            "".into(),
            "".into(),
            false,
            None,
            ErrorHolder::default(),
        ));
        consumer.handle_content_header_frame(0, BasicProperties::default());
    }

    fn take(consumer: &mut Consumer) -> Poll<Option<Result<Delivery>>> {
        let mut cx = Context::from_waker(Waker::noop());
        Pin::new(&mut consumer.next()).poll(&mut cx)
    }

    #[test]
    fn a_full_consumer_holds_the_reads_until_the_application_takes_a_delivery() {
        let limit = bounded(2);
        let (mut consumer, socket_state) = create_bounded_consumer(limit.clone());

        deliver(&consumer, 1);
        assert!(!limit.holds_reads(), "one delivery leaves room for another");
        deliver(&consumer, 2);
        assert!(limit.holds_reads(), "two deliveries fill a buffer of two");

        let wakeups = socket_state.pending_events();
        assert!(matches!(take(&mut consumer), Poll::Ready(Some(Ok(_)))));
        assert!(!limit.holds_reads(), "taking a delivery makes room");
        assert_eq!(
            socket_state.pending_events(),
            wakeups + 1,
            "the IO loop is woken up to read again"
        );

        deliver(&consumer, 3);
        assert!(
            limit.holds_reads(),
            "the next delivery fills the buffer again"
        );
    }

    #[test]
    fn a_full_consumer_reads_on_once_the_application_took_half_of_its_buffer() {
        let limit = bounded(4);
        let (mut consumer, socket_state) = create_bounded_consumer(limit.clone());
        for delivery_tag in 1..=4 {
            deliver(&consumer, delivery_tag);
        }
        assert!(limit.holds_reads(), "four deliveries fill a buffer of four");

        let wakeups = socket_state.pending_events();
        assert!(matches!(take(&mut consumer), Poll::Ready(Some(Ok(_)))));
        assert!(
            limit.holds_reads(),
            "three of four deliveries still wait for the application"
        );
        assert_eq!(socket_state.pending_events(), wakeups);
        assert!(matches!(take(&mut consumer), Poll::Ready(Some(Ok(_)))));
        assert!(
            !limit.holds_reads(),
            "the application took half of the buffer: the connection reads on"
        );
        assert_eq!(
            socket_state.pending_events(),
            wakeups + 1,
            "the IO loop is woken up once for the half"
        );

        deliver(&consumer, 5);
        assert!(
            !limit.holds_reads(),
            "three deliveries leave room in a buffer of four"
        );
        deliver(&consumer, 6);
        assert!(limit.holds_reads(), "the buffer is full again");
    }

    #[test]
    fn a_consumer_being_cancelled_releases_the_reads() {
        let limit = bounded(1);
        let (consumer, _socket_state) = create_bounded_consumer(limit.clone());
        deliver(&consumer, 1);
        assert!(limit.holds_reads());

        consumer.start_cancel();
        assert!(
            !limit.holds_reads(),
            "the connection must read on to receive the cancellation's reply"
        );
        deliver(&consumer, 2);
        assert!(
            !limit.holds_reads(),
            "deliveries sent before the cancellation completed do not hold the reads"
        );
    }

    #[test]
    fn a_cancelled_consumer_releases_the_reads() {
        let limit = bounded(1);
        let (consumer, _socket_state) = create_bounded_consumer(limit.clone());
        deliver(&consumer, 1);
        assert!(limit.holds_reads());

        consumer.cancel();
        assert!(!limit.holds_reads());
    }

    #[test]
    fn a_consumer_whose_buffer_was_dropped_releases_the_reads() {
        let limit = bounded(1);
        let (consumer, _socket_state) = create_bounded_consumer(limit.clone());
        deliver(&consumer, 1);
        assert!(limit.holds_reads());

        consumer.drop_prefetched_messages();
        assert!(!limit.holds_reads());
    }

    #[test]
    fn dropping_a_full_consumer_releases_the_reads() {
        let limit = bounded(1);
        let (consumer, socket_state) = create_bounded_consumer(limit.clone());
        deliver(&consumer, 1);
        assert!(limit.holds_reads());

        let wakeups = socket_state.pending_events();
        drop(consumer);
        assert!(!limit.holds_reads(), "nothing will take what it buffered");
        assert_eq!(socket_state.pending_events(), wakeups + 1);
    }

    #[test]
    fn a_full_consumer_holds_the_reads_while_any_other_consumer_is_full() {
        let limit = bounded(1);
        let (mut first, _first_socket) = create_bounded_consumer(limit.clone());
        let (mut second, _second_socket) = create_bounded_consumer(limit.clone());
        deliver(&first, 1);
        deliver(&second, 1);

        assert!(matches!(take(&mut first), Poll::Ready(Some(Ok(_)))));
        assert!(limit.holds_reads(), "the second consumer is still full");
        assert!(matches!(take(&mut second), Poll::Ready(Some(Ok(_)))));
        assert!(!limit.holds_reads());
    }

    #[test]
    fn an_unbounded_consumer_never_holds_the_reads() {
        let limit = ConsumerBufferLimit::default();
        let (consumer, _socket_state) = create_bounded_consumer(limit.clone());
        for delivery_tag in 1..=1_000 {
            deliver(&consumer, delivery_tag);
        }
        assert!(!limit.holds_reads());
    }

    #[test]
    fn stream_on_cancel() {
        let awoken_count = Arc::new(Counter(AtomicUsize::new(0)));
        let waker = Waker::from(awoken_count.clone());
        let mut cx = Context::from_waker(&waker);

        let mut consumer = create_consumer("test-consumer", "test");
        {
            let mut next = consumer.next();

            assert_eq!(awoken_count.0.load(Ordering::SeqCst), 0);
            assert_eq!(Pin::new(&mut next).poll(&mut cx), Poll::Pending);
        }

        consumer.cancel();

        {
            let mut next = consumer.next();

            assert_eq!(awoken_count.0.load(Ordering::SeqCst), 1);
            assert_eq!(Pin::new(&mut next).poll(&mut cx), Poll::Ready(None));
        }
    }

    #[test]
    fn stream_on_error() {
        let awoken_count = Arc::new(Counter(AtomicUsize::new(0)));
        let waker = Waker::from(awoken_count.clone());
        let mut cx = Context::from_waker(&waker);

        let mut consumer = create_consumer("test-consumer", "test");
        {
            let mut next = consumer.next();

            assert_eq!(awoken_count.0.load(Ordering::SeqCst), 0);
            assert_eq!(Pin::new(&mut next).poll(&mut cx), Poll::Pending);
        }

        consumer.set_error(ErrorKind::ChannelsLimitReached.into());

        {
            let mut next = consumer.next();

            assert_eq!(awoken_count.0.load(Ordering::SeqCst), 1);
            assert_eq!(
                Pin::new(&mut next).poll(&mut cx),
                Poll::Ready(Some(Err(ErrorKind::ChannelsLimitReached.into())))
            );
        }
    }
}
