use super::*;
use crate::rollups::nitro::feed::test_utils::{connect_ws, empty_msg, recv_broadcast_msg};
use crate::rollups::nitro::types::L1IncomingMessage;

#[tokio::test]
async fn test_capacity_reconnect_uses_bounded_frames() {
    let server = WsBroadcastServer::new(
        WsBroadcastServerConfig {
            addr: "127.0.0.1".into(),
            port: 0,
            ..Default::default()
        },
        33139,
        512,
    );
    let addr = server.start().await.unwrap();
    let messages = (1..=501)
        .map(|seq| {
            Some(BroadcastFeedMessage {
                sequence_number: seq,
                message: crate::rollups::nitro::types::MessageWithMetadata {
                    message: Some(L1IncomingMessage {
                        l2msg: vec![0x5a; 15777],
                        ..Default::default()
                    }),
                    ..empty_msg()
                },
                signature: vec![0; 65],
                block_metadata: vec![],
                cumulative_sum_msg_size: 0,
                block_hash: None,
            })
        })
        .collect();
    server.broadcast(BroadcastMessage {
        version: 1,
        messages,
        confirmed_sequence_number_message: None,
    });
    let mut ws = connect_ws(addr, 1).await;
    let mut next = 1;
    while next <= 501 {
        let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap();
        if frame.opcode() != OpCode::Text {
            continue;
        }
        let bm = recv_broadcast_msg(frame);
        assert!(
            bm.messages.len() <= 100,
            "reconnect must not serialize the entire retained queue into one frame: {}",
            bm.messages.len()
        );
        for message in bm.messages.into_iter().flatten() {
            assert_eq!(message.sequence_number, next);
            next += 1;
        }
    }
    server.stop();
}

#[tokio::test]
#[ignore = "explicit 10k/20k signed-payload host qualification"]
async fn test_capacity_signed_websocket_reconnect_and_slow_consumer() {
    use crate::rollups::nitro::feed::test_utils::{capacity_entries, capacity_feed_message};
    let cap = capacity_entries();
    let started = std::time::Instant::now();
    let server = WsBroadcastServer::new(
        WsBroadcastServerConfig {
            addr: "127.0.0.1".into(),
            port: 0,
            ..Default::default()
        },
        33139,
        4,
    );
    let addr = server.start().await.unwrap();
    let messages = (1..=cap)
        .map(|s| Some(capacity_feed_message(s as u64)))
        .collect::<Vec<_>>();
    let l2_bytes: usize = messages
        .iter()
        .flatten()
        .map(|m| m.message.message.as_ref().unwrap().l2msg.len())
        .sum();
    server.broadcast(BroadcastMessage {
        version: 1,
        messages,
        confirmed_sequence_number_message: None,
    });
    let mut max_frame_bytes = 0;
    let mut frames = 0;
    for first in [1, cap / 2 + 1] {
        let mut ws = connect_ws(addr, first as u64).await;
        // A deliberately delayed reader exercises write backpressure during replay.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let mut next = first;
        while next <= cap {
            let frame = tokio::time::timeout(Duration::from_secs(10), ws.next())
                .await
                .unwrap()
                .expect("reconnect closed before complete backlog");
            if frame.opcode() != OpCode::Text {
                continue;
            }
            assert!(frame.payload().len() <= 512 * 1024);
            max_frame_bytes = max_frame_bytes.max(frame.payload().len());
            let bm = recv_broadcast_msg(frame);
            assert!(bm.messages.len() <= 100);
            frames += 1;
            for m in bm.messages.into_iter().flatten() {
                assert_eq!(m.sequence_number, next as u64);
                next += 1;
            }
        }
        drop(ws);
    }
    // A live consumer that lags the bounded broadcast ring is disconnected;
    // reconnecting from its next sequence must recover the retained tail.
    let mut slow = connect_ws(addr, cap as u64 + 1).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    for seq in cap + 1..=cap + 1000 {
        server.broadcast(BroadcastMessage {
            version: 1,
            messages: vec![Some(capacity_feed_message(seq as u64))],
            confirmed_sequence_number_message: None,
        });
    }
    tokio::task::yield_now().await;
    let mut ws = connect_ws(addr, cap as u64 + 1).await;
    let mut next = cap + 1;
    while next <= cap + 1000 {
        let frame = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .unwrap()
            .expect("recovery closed");
        if frame.opcode() != OpCode::Text {
            continue;
        }
        let bm = recv_broadcast_msg(frame);
        for m in bm.messages.into_iter().flatten() {
            assert_eq!(m.sequence_number, next as u64);
            next += 1;
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(5), slow.next())
            .await
            .unwrap()
            .is_none(),
        "lagged consumer must disconnect"
    );
    server.broadcast(BroadcastMessage {
        version: 1,
        messages: vec![],
        confirmed_sequence_number_message: Some(
            super::super::message::ConfirmedSequenceNumberMessage {
                sequence_number: (cap + 1000) as u64,
            },
        ),
    });
    assert_eq!(server.backlog().count(), 0);
    server.stop();
    println!(
        "CAPACITY_METRIC {{\"test\":\"signed_websocket_reconnect_slow_consumer\",\"cap\":{cap},\"retained_l2_bytes\":{l2_bytes},\"max_frame_bytes\":{max_frame_bytes},\"reconnect_frames\":{frames},\"elapsed_seconds\":{}}}",
        started.elapsed().as_secs_f64()
    );
}

#[test]
fn test_capacity_backlog_snapshot_survives_pruning_and_append() {
    fn feed(seq: u64) -> BroadcastFeedMessage {
        BroadcastFeedMessage {
            sequence_number: seq,
            message: empty_msg(),
            signature: vec![],
            block_metadata: vec![],
            cumulative_sum_msg_size: 0,
            block_hash: None,
        }
    }
    let backlog = Backlog::new();
    let (tx, mut rx) = broadcast::channel(4);
    let initial = BroadcastMessage {
        version: 1,
        messages: (1..=250).map(|s| Some(feed(s))).collect(),
        confirmed_sequence_number_message: None,
    };
    backlog.append(&initial);
    let _unused = tx.subscribe();
    let tail = backlog.last_sequence_number().unwrap();
    assert_eq!(backlog.get_range(1, tail).len(), 100);
    // Parent finality may remove only the confirmed prefix during replay.
    backlog.confirm(150);
    let live = Arc::new(BroadcastMessage {
        version: 1,
        messages: (251..=260).map(|s| Some(feed(s))).collect(),
        confirmed_sequence_number_message: None,
    });
    backlog.append(&live);
    tx.send(live).unwrap();
    let remainder = backlog.get_range(101, tail);
    assert_eq!(
        remainder
            .iter()
            .map(|m| m.sequence_number)
            .collect::<Vec<_>>(),
        (151..=250).collect::<Vec<_>>()
    );
    // The snapshot excludes appended messages; the subscribed live ring retains them.
    let pending = rx.try_recv().unwrap();
    assert!(should_send(&pending, Some(250)));
    assert_eq!(
        pending
            .messages
            .iter()
            .flatten()
            .map(|m| m.sequence_number)
            .collect::<Vec<_>>(),
        (251..=260).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn test_capacity_reconnect_at_max_sequence_terminates() {
    let server = WsBroadcastServer::new(
        WsBroadcastServerConfig {
            addr: "127.0.0.1".into(),
            port: 0,
            ..Default::default()
        },
        33139,
        4,
    );
    let addr = server.start().await.unwrap();
    server.broadcast(BroadcastMessage {
        version: 1,
        messages: vec![Some(BroadcastFeedMessage {
            sequence_number: u64::MAX,
            message: empty_msg(),
            signature: vec![],
            block_metadata: vec![],
            cumulative_sum_msg_size: 0,
            block_hash: None,
        })],
        confirmed_sequence_number_message: None,
    });
    let mut ws = connect_ws(addr, u64::MAX).await;
    let frame = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        recv_broadcast_msg(frame).messages[0]
            .as_ref()
            .unwrap()
            .sequence_number,
        u64::MAX
    );
    server.stop();
}

#[tokio::test]
async fn test_capacity_single_message_over_soft_budget_is_preserved() {
    let server = WsBroadcastServer::new(
        WsBroadcastServerConfig {
            addr: "127.0.0.1".into(),
            port: 0,
            ..Default::default()
        },
        33139,
        4,
    );
    let addr = server.start().await.unwrap();
    let payload = vec![0x5a; 400_000];
    let message = BroadcastFeedMessage {
        sequence_number: 1,
        message: crate::rollups::nitro::types::MessageWithMetadata {
            message: Some(L1IncomingMessage {
                l2msg: payload.clone(),
                ..Default::default()
            }),
            ..empty_msg()
        },
        signature: vec![],
        block_metadata: vec![],
        cumulative_sum_msg_size: 0,
        block_hash: None,
    };
    server.broadcast(BroadcastMessage {
        version: 1,
        messages: vec![Some(message)],
        confirmed_sequence_number_message: None,
    });
    let mut ws = connect_ws(addr, 1).await;
    let frame = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .unwrap()
        .unwrap();
    assert!(frame.payload().len() > 512 * 1024);
    let bm = recv_broadcast_msg(frame);
    assert_eq!(bm.messages.len(), 1);
    assert_eq!(
        bm.messages[0]
            .as_ref()
            .unwrap()
            .message
            .message
            .as_ref()
            .unwrap()
            .l2msg,
        payload
    );
    server.stop();
}
