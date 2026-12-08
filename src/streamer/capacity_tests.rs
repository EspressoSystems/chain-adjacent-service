//! Explicit, synthetic host qualification. Not enclave or mainnet end-to-end proof.
use super::*;
use crate::config::RollupType;
use crate::espresso_client::light_client::LightClientEspressoReader;
use crate::rollups::nitro::feed::test_utils::{capacity_entries, capacity_feed_message};
use crate::rollups::nitro::{
    config::NitroConfig,
    types::{BatchCursor, BatchMessage, Nitro},
};
use alloy::{primitives::Bytes, signers::local::PrivateKeySigner};
use async_trait::async_trait;
use std::sync::Mutex;

struct CapacityReader {
    blocks: BTreeMap<u64, Vec<Transaction>>,
    fail_once: Mutex<bool>,
}
#[async_trait]
impl EspressoReader for CapacityReader {
    async fn block_height(&self) -> Result<u64, LightClientError> {
        Ok(self.blocks.len() as u64 + 1)
    }
    async fn namespace_transactions_in_range(
        &self,
        _: NamespaceId,
        start: u64,
        end: u64,
    ) -> Result<Vec<Vec<Transaction>>, LightClientError> {
        if std::mem::take(&mut *self.fail_once.lock().unwrap()) {
            return Err(LightClientError::Verification(anyhow::anyhow!(
                "injected historical read failure"
            )));
        }
        Ok((start..end)
            .map(|h| self.blocks.get(&h).cloned().unwrap_or_default())
            .collect())
    }
}
fn config(cap: usize) -> StreamerConfig {
    StreamerConfig {
        max_full_queue_entries: cap,
        starting_pos: 1,
        starting_hotshot_height: 1,
        retry_broadcast_delay_ms: 1,
        ..Default::default()
    }
}
fn rollup() -> RollupConfig<NitroConfig> {
    let mut stack = NitroConfig {
        chain_id: 33139,
        ..Default::default()
    };
    stack.feed.client.trusted_sequencer_addresses =
        vec![PrivateKeySigner::from_slice(&[1; 32]).unwrap().address()];
    RollupConfig {
        namespace_id: 33139,
        ty: RollupType::Nitro,
        stack,
    }
}

#[tokio::test]
#[ignore = "explicit 10k/20k signed-payload host qualification"]
async fn test_capacity_signed_retention_finality_retry_and_recovery() {
    let cap = capacity_entries();
    // Fail fast if an isolated fixture/config change stops exercising the real
    // Nitro signature-verifying parser.
    let mut probe = vec![capacity_feed_message(1)];
    let probe_tx = Transaction::new(
        NamespaceId::from(33139u64),
        Nitro::build_espresso_tx_payload(&mut probe),
    );
    assert_eq!(
        Nitro::parse_hotshot_transactions(&rollup().stack, vec![vec![probe_tx]], 1).len(),
        1
    );
    let started = std::time::Instant::now();
    let overflow = 3000;
    let total = cap + overflow;
    let mut blocks = BTreeMap::new();
    let mut l2_bytes = 0usize;
    let mut espresso_bytes = 0usize;
    let namespace = NamespaceId::from(33139u64);
    let mut height = 1;
    for first in (1..=total).step_by(50) {
        let mut messages = (first..=(first + 49).min(total))
            .map(|s| capacity_feed_message(s as u64))
            .collect::<Vec<_>>();
        l2_bytes += messages
            .iter()
            .map(|m| m.message.message.as_ref().unwrap().l2msg.len())
            .sum::<usize>();
        let mut txs = Vec::new();
        while !messages.is_empty() {
            let payload = Nitro::build_espresso_tx_payload(&mut messages);
            espresso_bytes += payload.len();
            txs.push(Transaction::new(namespace, payload));
        }
        blocks.insert(height, txs);
        height += 1;
    }
    let reader = Arc::new(CapacityReader {
        blocks,
        fail_once: Mutex::new(false),
    });
    let mut s = Streamer::<Nitro>::new(
        reader.clone(),
        config(cap),
        rollup(),
        AdvancedConfig::default(),
        None,
    );
    let (tx, mut rx) = mpsc::channel(100);
    let (retry_tx, mut retry_rx) = mpsc::channel(1);
    let mut retry = BroadcastRetry::new(retry_tx);
    for (h, block) in &reader.blocks {
        s.handle_hotshot_transactions(vec![block.clone()], *h, tx.clone(), &mut retry)
            .await;
    }
    assert_eq!(s.queue.len(), cap);
    assert_eq!(s.stubs.len(), overflow);
    let retained_l2_bytes: usize = s
        .queue
        .iter()
        .map(|e| e.feed_message.message.message.as_ref().unwrap().l2msg.len())
        .sum();
    let mut next = 1;
    while next <= cap {
        while let Ok(m) = rx.try_recv() {
            assert_eq!(m.sequence_number, next as u64);
            next += 1;
        }
        if next <= cap {
            tokio::time::timeout(Duration::from_secs(2), retry_rx.recv())
                .await
                .unwrap()
                .unwrap();
            retry.scheduled = false;
            s.try_broadcast_feed_message(tx.clone(), &mut retry).await;
        }
    }
    // Several posted batch cursors advance while parent finality remains fixed.
    let batch_size = 1500;
    for first in (1..=cap).step_by(batch_size) {
        let last = (first + batch_size - 1).min(cap);
        let batch = s.queue[first - 1..last]
            .iter()
            .map(|e| {
                BatchMessage::L2Msg(Bytes::copy_from_slice(
                    &e.feed_message.message.message.as_ref().unwrap().l2msg,
                ))
            })
            .collect::<Vec<_>>();
        let result = Nitro::verify_batch_messages(
            &batch,
            &s.queue,
            &BatchCursor {
                next_batch_start_pos: first as u64,
                last_batch_delayed_messages_read: s.queue[first - 1]
                    .feed_message
                    .message
                    .delayed_messages_read,
            },
        );
        assert!(result.success, "posted batch starting at {first}");
        assert_eq!(result.end_message_position, last as u64);
        assert_eq!(
            s.queue.len(),
            cap,
            "posted cursor must not prune before parent finality"
        );
    }
    // A failed history read must retain stubs and recover on an equal finality tick.
    *reader.fail_once.lock().unwrap() = true;
    s.handle_finalization(batch_size as u64).await;
    assert_eq!(s.queue.len(), cap - batch_size);
    assert_eq!(s.stubs.len(), overflow);
    s.handle_finalization(batch_size as u64).await;
    assert_eq!(s.queue.len(), cap);
    assert_eq!(s.stubs.len(), overflow - batch_size);
    for finalized in ((batch_size * 2)..=total)
        .step_by(batch_size)
        .chain(std::iter::once(total))
    {
        s.handle_finalization(finalized as u64).await;
        assert!(s.queue.len() <= cap);
    }
    assert!(s.queue.is_empty());
    assert!(s.stubs.is_empty());
    // Model a crash: rebuild from a parent checkpoint and replay verified-format data.
    drop(s);
    let checkpoint = cap / 2;
    let mut recovered = Streamer::<Nitro>::new(
        reader.clone(),
        config(cap),
        rollup(),
        AdvancedConfig::default(),
        None,
    );
    recovered.handle_finalization(checkpoint as u64).await;
    for (h, block) in reader
        .blocks
        .range((checkpoint as u64 / 50 + 1)..=(checkpoint as u64 / 50 + 20))
    {
        recovered.filter_messages(Nitro::parse_hotshot_transactions(
            &rollup().stack,
            vec![block.clone()],
            *h,
        ));
    }
    recovered.handle_finalization(checkpoint as u64).await;
    assert_eq!(
        recovered.queue.first().unwrap().sequence_number(),
        checkpoint as u64 + 1
    );
    assert_eq!(recovered.queue.len(), 1000);
    println!(
        "CAPACITY_METRIC {{\"test\":\"signed_retention_finality_retry_recovery\",\"cap\":{cap},\"synthetic_messages\":{total},\"retained_l2_bytes\":{retained_l2_bytes},\"total_l2_bytes\":{l2_bytes},\"espresso_payload_bytes\":{espresso_bytes},\"elapsed_seconds\":{}}}",
        started.elapsed().as_secs_f64()
    );
}

struct TrackedEntry {
    seq: u64,
    payload: Vec<u8>,
    clones: Arc<std::sync::atomic::AtomicUsize>,
}
impl Clone for TrackedEntry {
    fn clone(&self) -> Self {
        self.clones
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            seq: self.seq,
            payload: self.payload.clone(),
            clones: self.clones.clone(),
        }
    }
}
impl RollupQueueEntry for TrackedEntry {
    fn sequence_number(&self) -> u64 {
        self.seq
    }
    fn hotshot_height(&self) -> u64 {
        1
    }
}
struct TrackedRollup;
impl Rollup for TrackedRollup {
    type StackConfig = ();
    type Error = std::convert::Infallible;
    type Entry = TrackedEntry;
    type FeedMessage = TrackedEntry;
    type BatchMessage = crate::espresso_e2e::mock_rollup::MockBatchMessage;
    type BatchCursor = crate::espresso_e2e::mock_rollup::MockBatchCursor;
    type L1Monitor = crate::espresso_e2e::mock_rollup::MockL1Monitor;
    fn parse_batch_data(_: Bytes) -> Result<Vec<Self::BatchMessage>> {
        unreachable!()
    }
    fn convert_entry_to_feed_message(entry: Self::Entry) -> Self::FeedMessage {
        entry
    }
    fn build_espresso_tx_payload(_: &mut Vec<Self::FeedMessage>) -> Vec<u8> {
        unreachable!()
    }
    async fn start_feed_relay(
        _: (),
        _: mpsc::Sender<Self::FeedMessage>,
        _: mpsc::Receiver<Self::FeedMessage>,
        _: watch::Receiver<u64>,
    ) -> Result<(), Self::Error> {
        unreachable!()
    }
    fn parse_hotshot_transactions(_: &(), _: Vec<Vec<Transaction>>, _: u64) -> Vec<Self::Entry> {
        unreachable!()
    }
    fn verify_batch_messages(
        _: &[Self::BatchMessage],
        _: &[Self::Entry],
        _: &Self::BatchCursor,
    ) -> crate::VerificationResult {
        unreachable!()
    }
    async fn create_l1_monitor(_: &()) -> Result<Self::L1Monitor, Self::Error> {
        unreachable!()
    }
    fn resolve_config_with_checkpoint(
        _: crate::config::ServiceConfig<()>,
        _: Self::BatchCursor,
        _: Option<u64>,
    ) -> crate::config::ServiceConfig<()> {
        unreachable!()
    }
    fn rollup_type() -> RollupType {
        RollupType::Nitro
    }
}

#[tokio::test]
async fn test_capacity_full_channel_does_not_clone_and_resumes_in_order() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let reader = Arc::new(
        LightClientEspressoReader::new_for_test(url::Url::parse("http://127.0.0.1").unwrap()).await,
    );
    let mut s = Streamer::<TrackedRollup>::new(
        reader,
        config(20_000),
        RollupConfig {
            namespace_id: 33139,
            ty: RollupType::Nitro,
            stack: (),
        },
        AdvancedConfig::default(),
        None,
    );
    let clones = Arc::new(AtomicUsize::new(0));
    s.queue = (1..=20_000)
        .map(|seq| TrackedEntry {
            seq,
            payload: vec![0x5a; 1236],
            clones: clones.clone(),
        })
        .collect();
    let (tx, mut rx) = mpsc::channel(100);
    for _ in 0..100 {
        tx.try_send(TrackedEntry {
            seq: 0,
            payload: vec![],
            clones: clones.clone(),
        })
        .unwrap_or_else(|_| panic!("fill channel"));
    }
    let (retry_tx, _retry_rx) = mpsc::channel(1);
    let mut retry = BroadcastRetry::new(retry_tx);
    s.try_broadcast_feed_message(tx.clone(), &mut retry).await;
    assert_eq!(s.last_broadcast_position, 0);
    assert_eq!(
        clones.load(Ordering::Relaxed),
        0,
        "full channel cloned queued payloads"
    );
    while rx.try_recv().is_ok() {}
    let mut next = 1;
    while next <= 20_000 {
        let before = clones.load(Ordering::Relaxed);
        s.try_broadcast_feed_message(tx.clone(), &mut retry).await;
        assert!(clones.load(Ordering::Relaxed) - before <= 100);
        while let Ok(entry) = rx.try_recv() {
            assert_eq!(entry.seq, next);
            next += 1;
        }
    }
    assert_eq!(clones.load(Ordering::Relaxed), 20_000);
    assert_eq!(s.last_broadcast_position, 20_000);
}
