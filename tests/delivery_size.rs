//! A consumer on a connection that refuses deliveries larger than its maximum delivery size: the
//! broker sends the whole message, the consumer reads past its body without assembling it and
//! yields its refusal in its place, and the messages around it arrive as usual.

use futures_lite::stream::StreamExt;
use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties, Consumer, ErrorKind,
    message::{Delivery, OversizedDelivery},
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicRejectOptions,
        ConfirmSelectOptions, QueueDeclareOptions, QueueDeleteOptions,
    },
    types::{AMQPValue, FieldTable},
};
use std::{num::NonZeroUsize, time::Duration};

/// The largest body the consuming connection assembles.
const LIMIT: usize = 1024;

/// Larger than RabbitMQ's default `frame_max` of 128 KiB, so that its body spans several frames,
/// and well within the broker's own `max_message_size`.
const OVERSIZED_BYTES: usize = 300 * 1024;

fn addr() -> String {
    std::env::var("AMQP_ADDR").unwrap_or_else(|_| "amqp://127.0.0.1:5672/%2f".into())
}

fn queue_name(test: &str) -> String {
    format!("delivery_size_{test}_{}", std::process::id())
}

async fn publisher() -> (Connection, Channel) {
    let connection = Connection::connect(&addr(), ConnectionProperties::default())
        .await
        .unwrap();
    let channel = connection.create_channel().await.unwrap();
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    (connection, channel)
}

async fn declare(channel: &Channel, queue: &str, arguments: FieldTable) {
    channel
        .queue_declare(queue.into(), QueueDeclareOptions::default(), arguments)
        .await
        .unwrap();
}

/// Publishes a small message, one larger than [`LIMIT`], and another small one.
async fn publish_around_an_oversized_message(channel: &Channel, queue: &str) {
    for body in [
        b"before".to_vec(),
        vec![7; OVERSIZED_BYTES],
        b"after".to_vec(),
    ] {
        channel
            .basic_publish(
                "".into(),
                queue.into(),
                BasicPublishOptions::default(),
                &body,
                BasicProperties::default().with_message_id("order".into()),
            )
            .await
            .unwrap();
    }
    channel.wait_for_confirms().await.unwrap();
}

async fn consume(queue: &str, no_ack: bool) -> (Connection, Channel, Consumer) {
    let connection = Connection::connect(
        &addr(),
        ConnectionProperties::default().with_max_delivery_size(NonZeroUsize::new(LIMIT).unwrap()),
    )
    .await
    .unwrap();
    let channel = connection.create_channel().await.unwrap();
    let consumer = channel
        .basic_consume(
            queue.into(),
            "delivery_size".into(),
            BasicConsumeOptions {
                no_ack,
                ..BasicConsumeOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
    (connection, channel, consumer)
}

async fn next(consumer: &mut Consumer) -> lapin::Result<Delivery> {
    tokio::time::timeout(Duration::from_secs(30), consumer.next())
        .await
        .expect("the next delivery arrives")
        .expect("the consumer is still open")
}

async fn delivery(consumer: &mut Consumer) -> Delivery {
    next(consumer)
        .await
        .expect("a message within the limit arrives as a delivery")
}

async fn refusal(consumer: &mut Consumer) -> OversizedDelivery {
    match next(consumer).await {
        Ok(delivery) => panic!(
            "a body of {} bytes, larger than the limit of {LIMIT}, was assembled",
            delivery.data.len()
        ),
        Err(error) => match error.kind() {
            ErrorKind::DeliveryTooLarge(refused) => {
                assert_eq!(refused.body_size, OVERSIZED_BYTES as u64);
                assert_eq!(refused.limit.get(), LIMIT);
                assert_eq!(
                    refused
                        .properties
                        .message_id()
                        .as_ref()
                        .map(|id| id.as_str()),
                    Some("order")
                );
                (**refused).clone()
            }
            _ => panic!("the consumer failed instead of refusing the delivery: {error}"),
        },
    }
}

async fn message_count(channel: &Channel, queue: &str) -> u32 {
    channel
        .queue_declare(
            queue.into(),
            QueueDeclareOptions {
                passive: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap()
        .message_count()
}

#[tokio::test]
async fn a_refused_delivery_rejected_without_requeue_leaves_the_queue() {
    let _ = tracing_subscriber::fmt::try_init();
    let queue = queue_name("ack");
    let (_publisher, channel) = publisher().await;
    declare(&channel, &queue, FieldTable::default()).await;
    publish_around_an_oversized_message(&channel, &queue).await;

    let (consuming, consumer_channel, mut consumer) = consume(&queue, false).await;
    let before = delivery(&mut consumer).await;
    assert_eq!(before.data, b"before");
    before.ack(BasicAckOptions::default()).await.unwrap();
    let refused = refusal(&mut consumer).await;
    assert!(
        refused
            .acker
            .reject(BasicRejectOptions { requeue: false })
            .await
            .unwrap(),
        "the refused delivery can be settled"
    );
    let after = delivery(&mut consumer).await;
    assert_eq!(after.data, b"after", "the consumer goes on after a refusal");
    after.ack(BasicAckOptions::default()).await.unwrap();

    // Closing the channel would put back any message it had not settled.
    consumer_channel.close(200, "done".into()).await.unwrap();
    consuming.close(200, "done".into()).await.unwrap();
    assert_eq!(
        message_count(&channel, &queue).await,
        0,
        "the rejected message does not come back"
    );
    channel
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_no_ack_consumer_refuses_a_delivery_and_goes_on() {
    let _ = tracing_subscriber::fmt::try_init();
    let queue = queue_name("no_ack");
    let (_publisher, channel) = publisher().await;
    declare(&channel, &queue, FieldTable::default()).await;
    publish_around_an_oversized_message(&channel, &queue).await;

    let (consuming, _consumer_channel, mut consumer) = consume(&queue, true).await;
    assert_eq!(delivery(&mut consumer).await.data, b"before");
    refusal(&mut consumer).await;
    assert_eq!(delivery(&mut consumer).await.data, b"after");

    consuming.close(200, "done".into()).await.unwrap();
    assert_eq!(
        message_count(&channel, &queue).await,
        0,
        "the broker removed every message it sent"
    );
    channel
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_rejected_refused_delivery_reaches_the_dead_letter_queue_whole() {
    let _ = tracing_subscriber::fmt::try_init();
    let queue = queue_name("dead_letter_source");
    let dead_letters = queue_name("dead_letters");
    let (_publisher, channel) = publisher().await;
    declare(&channel, &dead_letters, FieldTable::default()).await;
    let mut arguments = FieldTable::default();
    arguments.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString("".into()),
    );
    arguments.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString(dead_letters.as_str().into()),
    );
    declare(&channel, &queue, arguments).await;
    publish_around_an_oversized_message(&channel, &queue).await;

    let (consuming, _consumer_channel, mut consumer) = consume(&queue, false).await;
    delivery(&mut consumer)
        .await
        .ack(BasicAckOptions::default())
        .await
        .unwrap();
    refusal(&mut consumer)
        .await
        .acker
        .reject(BasicRejectOptions { requeue: false })
        .await
        .unwrap();
    delivery(&mut consumer)
        .await
        .ack(BasicAckOptions::default())
        .await
        .unwrap();
    consuming.close(200, "done".into()).await.unwrap();

    // A connection without a limit reads the dead-lettered message whole.
    let dead_letter = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(message) = channel
                .basic_get(
                    dead_letters.as_str().into(),
                    lapin::options::BasicGetOptions { no_ack: true },
                )
                .await
                .unwrap()
            {
                break message;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the rejected message reaches the dead-letter queue");
    assert_eq!(dead_letter.delivery.data, vec![7; OVERSIZED_BYTES]);

    for queue in [queue, dead_letters] {
        channel
            .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
            .await
            .unwrap();
    }
}
