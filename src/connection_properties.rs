use crate::{
    auth::AuthProvider,
    types::{AMQPValue, FieldTable, LongString, ShortString},
};
use backon::ExponentialBuilder;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Configuration for establishing a [`Connection`] to the broker.
///
/// Build one with [`Default::default`] and then chain the `with_*` / `enable_*`
/// builder methods to customise it.
///
/// # Example
///
/// ```rust,no_run
/// use lapin::{Connection, ConnectionProperties, Result};
/// # async fn example() -> Result<()> {
/// let props = ConnectionProperties::default()
///     .with_connection_name("my-app".into())
///     .enable_auto_recover();
/// let conn = Connection::connect("amqp://localhost", props).await?;
/// # Ok(()) }
/// ```
///
/// [`Connection`]: crate::Connection
#[derive(Clone)]
pub struct ConnectionProperties {
    pub(crate) locale: ShortString,
    pub(crate) client_properties: FieldTable,
    pub(crate) auth_provider: Option<Arc<dyn AuthProvider>>,
    pub(crate) backoff: ExponentialBuilder,
    pub(crate) auto_recover: bool,
    pub(crate) max_buffered_deliveries: Option<NonZeroUsize>,
    pub(crate) max_delivery_size: Option<NonZeroUsize>,
    backoff_configured: bool,
}

impl Default for ConnectionProperties {
    fn default() -> Self {
        Self {
            locale: "en_US".into(),
            client_properties: FieldTable::default(),
            auth_provider: None,
            backoff: ExponentialBuilder::default().with_max_times(0 /* no retry by default */),
            auto_recover: false,
            max_buffered_deliveries: None,
            max_delivery_size: None,
            backoff_configured: false,
        }
    }
}

impl ConnectionProperties {
    /// Override the AMQP locale sent to the server (default: `"en_US"`).
    #[must_use]
    pub fn with_locale(mut self, locale: ShortString) -> Self {
        self.locale = locale;
        self
    }

    /// Add an arbitrary client property sent to the server during the AMQP handshake.
    #[must_use]
    pub fn with_client_property(mut self, key: ShortString, value: LongString) -> Self {
        self.client_properties
            .insert(key, AMQPValue::LongString(value));
        self
    }

    /// Set the connection name shown in the RabbitMQ management UI.
    #[must_use]
    pub fn with_connection_name(self, connection_name: LongString) -> Self {
        self.with_client_property("connection_name".into(), connection_name)
    }

    /// Use a custom authentication provider instead of the default PLAIN/AMQPLAIN mechanism.
    ///
    /// See [`crate::auth::AuthProvider`] for how to implement one.
    #[must_use]
    pub fn with_auth_provider<AP: AuthProvider>(mut self, provider: AP) -> Self {
        self.auth_provider = Some(Arc::new(provider));
        self
    }

    /// Replace the TCP reconnect backoff strategy entirely.
    ///
    /// The default has zero retries; calling [`enable_auto_recover`] bumps it
    /// to 16. Use this when you need full control over the retry schedule.
    ///
    /// [`enable_auto_recover`]: Self::enable_auto_recover
    #[must_use]
    pub fn with_backoff(mut self, backoff: ExponentialBuilder) -> Self {
        self.backoff = backoff;
        self.backoff_configured = true;
        self
    }

    /// Modify the TCP reconnect backoff strategy via a closure.
    ///
    /// Receives the current [`ExponentialBuilder`] and must return a new one.
    #[must_use]
    pub fn configure_backoff(
        mut self,
        conf: impl Fn(ExponentialBuilder) -> ExponentialBuilder,
    ) -> Self {
        self.backoff = conf(self.backoff);
        self.backoff_configured = true;
        self
    }

    /// Enable automatic connection and topology recovery after failures.
    ///
    /// When enabled the IO loop will transparently reconnect on network errors
    /// and replay the exchange/queue/binding/consumer topology, along with the
    /// publisher confirms and QoS settings, on the new connection. Also sets a
    /// default TCP reconnect backoff (16 attempts with exponential delay)
    /// unless you have already called [`with_backoff`] or
    /// [`configure_backoff`].
    ///
    /// After catching a recoverable error on a channel, call
    /// [`Channel::wait_for_recovery`] to wait until recovery is complete.
    ///
    /// [`with_backoff`]: Self::with_backoff
    /// [`configure_backoff`]: Self::configure_backoff
    /// [`Channel::wait_for_recovery`]: crate::Channel::wait_for_recovery
    #[must_use]
    pub fn enable_auto_recover(mut self) -> Self {
        self.auto_recover = true;
        if !self.backoff_configured {
            // Arbitrary value to make sure we retry the TCP connection itself a few times
            // Don't touch anything if the user already explicitely configured the backoff
            self.backoff = self.backoff.with_max_times(16);
            self.backoff_configured = true;
        }
        self
    }

    /// Stop reading from the connection once one of its consumers holds `capacity` deliveries
    /// that the application has not taken yet, and read on once it took half of them, rounded
    /// up: one of one or of two, two of three or of four.
    ///
    /// A consumer buffers what the server sends it until the application takes it. With manual
    /// acknowledgements, [`Channel::basic_qos`] bounds that, but nothing bounds a consumer with
    /// automatic acknowledgements (`no_ack`): the server sends it every message as fast as the
    /// network allows, and RabbitMQ does not let a client pause a channel with `Channel.Flow`.
    /// With this bound, a consumer that falls behind makes the connection stop reading, so TCP
    /// flow control holds the server back and the messages it has not sent stay in the queue.
    /// Reading on only once half the buffer is free lets the connection parse that half in one
    /// go rather than wake up for every delivery taken, so a bound of a few deliveries reads as
    /// fast as no bound, while a bound of one wakes the connection up for each delivery.
    ///
    /// While reading is stopped, the connection still sends its heartbeats and does not take the
    /// frames it leaves unread for a silent server. Every channel of the connection waits for
    /// the full consumer, so a consumer that is never read stops the whole connection: give such
    /// consumers a connection of their own. Consumers with a delegate and consumers being
    /// cancelled never stop the connection, and a closing connection always reads, so that its
    /// close completes.
    ///
    /// Without this setting, consumers buffer without a bound.
    ///
    /// [`Channel::basic_qos`]: crate::Channel::basic_qos
    #[must_use]
    pub fn with_max_buffered_deliveries(mut self, capacity: NonZeroUsize) -> Self {
        self.max_buffered_deliveries = Some(capacity);
        self
    }

    /// Refuse a consumer delivery whose body is larger than `limit` bytes, without assembling it.
    ///
    /// A consumer assembles the body of each delivery in memory as its frames arrive, so nothing
    /// but the server's own maximum message size bounds what one delivery holds, and the server
    /// does not announce that maximum: RabbitMQ's `max_message_size` can be raised to 512 MiB.
    /// The content header of a delivery announces the size of its body before any of it arrives.
    /// AMQP gives a client no way to decline a body, so once a header announces more than `limit`
    /// bytes, the connection reads the body's frames and drops each one as it arrives: it never
    /// holds more than one frame of that body.
    ///
    /// Once the body has passed, the consumer yields, in place of the delivery, an
    /// [`ErrorKind::DeliveryTooLarge`] error. It carries an [`OversizedDelivery`]: the delivery's
    /// tag, envelope and properties, the size its header announced, this limit, and an
    /// [`Acker`] to settle it with. With manual acknowledgements the server keeps the message
    /// unacknowledged until then: reject it without requeueing it to drop it, or to dead-letter
    /// it where its queue has a dead-letter exchange. Unlike other consumer errors, this one
    /// does not end the consumer: the deliveries that follow arrive as usual.
    ///
    /// The limit applies to the deliveries of [`Channel::basic_consume`], whether a consumer is
    /// read as a stream or through a delegate. [`Channel::basic_get`] and returned messages
    /// assemble their bodies whatever their size.
    ///
    /// Without this setting, a consumer assembles every body, whatever its size.
    ///
    /// [`Acker`]: crate::Acker
    /// [`Channel::basic_consume`]: crate::Channel::basic_consume
    /// [`Channel::basic_get`]: crate::Channel::basic_get
    /// [`ErrorKind::DeliveryTooLarge`]: crate::ErrorKind::DeliveryTooLarge
    /// [`OversizedDelivery`]: crate::message::OversizedDelivery
    #[must_use]
    pub fn with_max_delivery_size(mut self, limit: NonZeroUsize) -> Self {
        self.max_delivery_size = Some(limit);
        self
    }
}

impl fmt::Debug for ConnectionProperties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionProperties")
            .field("locale", &self.locale)
            .field("client_properties", &self.client_properties)
            .field("backoff", &self.backoff)
            .field("auto_recover", &self.auto_recover)
            .field("max_buffered_deliveries", &self.max_buffered_deliveries)
            .field("max_delivery_size", &self.max_delivery_size)
            .finish()
    }
}
