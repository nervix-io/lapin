//! A consumer with automatic acknowledgements on a connection that bounds what each consumer
//! buffers: while the application takes nothing, the connection stops reading, the broker keeps
//! what it has not sent in the queue, and every message still arrives once the application reads.

use futures_lite::stream::StreamExt;
use lapin::{
    BasicProperties, Connection, ConnectionProperties,
    options::{
        BasicConsumeOptions, BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions,
        QueueDeleteOptions,
    },
    types::FieldTable,
};
use std::{num::NonZeroUsize, time::Duration};

/// Enough bytes that neither the two TCP buffers nor the broker's own flow-control credit can
/// hold half of them: 10,000 messages of 4 KiB.
const MESSAGES: u32 = 10_000;
const PAYLOAD_BYTES: usize = 4 * 1024;

fn payload(index: u32) -> Vec<u8> {
    let mut payload = vec![0; PAYLOAD_BYTES];
    payload[..4].copy_from_slice(&index.to_be_bytes());
    payload
}

#[tokio::test]
async fn a_full_no_ack_consumer_holds_the_broker_back_and_loses_nothing() {
    let _ = tracing_subscriber::fmt::try_init();
    let addr = std::env::var("AMQP_ADDR").unwrap_or_else(|_| "amqp://127.0.0.1:5672/%2f".into());
    let queue = format!("consumer_buffer_{}", std::process::id());

    let publisher = Connection::connect(&addr, ConnectionProperties::default())
        .await
        .unwrap();
    let channel = publisher.create_channel().await.unwrap();
    channel
        .queue_declare(
            queue.as_str().into(),
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await
        .unwrap();
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    for index in 0..MESSAGES {
        channel
            .basic_publish(
                "".into(),
                queue.as_str().into(),
                BasicPublishOptions::default(),
                &payload(index),
                BasicProperties::default(),
            )
            .await
            .unwrap();
    }
    channel.wait_for_confirms().await.unwrap();

    // A one-second heartbeat: lapin closes a connection it hears nothing from for two of them,
    // and this consumer leaves the broker unread for longer than that.
    let consumer_addr = format!(
        "{addr}{}heartbeat=1",
        if addr.contains('?') { '&' } else { '?' }
    );
    let consuming = Connection::connect(
        &consumer_addr,
        ConnectionProperties::default().with_max_buffered_deliveries(NonZeroUsize::MIN),
    )
    .await
    .unwrap();
    let consumer_channel = consuming.create_channel().await.unwrap();
    let mut consumer = consumer_channel
        .basic_consume(
            queue.as_str().into(),
            "consumer_buffer".into(),
            BasicConsumeOptions {
                no_ack: true,
                ..BasicConsumeOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();

    // The application takes nothing for longer than two heartbeats.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let waiting = channel
        .queue_declare(
            queue.as_str().into(),
            QueueDeclareOptions {
                passive: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap()
        .message_count();
    assert!(
        waiting >= MESSAGES / 2,
        "the broker keeps what the consumer cannot hold: {waiting} of {MESSAGES} messages are \
         still in the queue"
    );
    assert!(
        consuming.status().connected(),
        "a connection left unread for a full consumer is not taken for a silent server"
    );

    for index in 0..MESSAGES {
        let delivery = tokio::time::timeout(Duration::from_secs(30), consumer.next())
            .await
            .expect("the next delivery arrives once the consumer has room")
            .expect("the consumer is still open")
            .expect("the delivery arrives without an error");
        assert_eq!(
            delivery.data,
            payload(index),
            "every message arrives once, in order"
        );
    }

    channel
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
}
