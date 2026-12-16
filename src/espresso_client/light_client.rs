//! Trustless consumption of Espresso data via the `light-client` crate. The write side
//! (submission, self-confirmation) stays on the plain query-service client.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Error;
use async_trait::async_trait;
use espresso_types::{NamespaceId, Transaction};
use light_client::LightClient;
use light_client::client::{FallbackClient, QueryServiceClient};
use light_client::state::{Genesis, LightClientOptions};
use light_client::storage::{LightClientSqliteOptions, SqlStorage};
use reqwest::Url;
use thiserror::Error;

#[cfg(test)]
use serde_json::Value;

/// Errors from the trustless read path.
#[derive(Debug, Error)]
pub enum LightClientError {
    /// Opening the verified-state storage failed.
    #[error("failed to open light client storage: {0}")]
    Storage(Error),

    /// Constructing the read client (e.g. the fallback client over the query URLs) failed.
    #[error("failed to build light client: {0}")]
    Client(Error),

    /// A requested block height did not fit in `usize` on this platform.
    #[error("block height {0} exceeds usize")]
    HeightOverflow(u64),

    /// Fetching or verifying data against HotShot consensus failed — e.g. an unreachable or
    /// dishonest query node, or a proof that did not verify against the stake table.
    #[error("verified fetch failed: {0}")]
    Verification(Error),
}

/// The streamer's read interface over Espresso. The production impl ([`LightClientEspressoReader`])
/// verifies every block against HotShot consensus. Tests can substitute a non-verifying impl
/// (e.g. [`UnverifiedEspressoReader`]) to drive the streamer without proof checks.
#[async_trait]
pub trait EspressoReader: Send + Sync {
    async fn block_height(&self) -> Result<u64, LightClientError>;

    async fn namespace_transactions_in_range(
        &self,
        namespace: NamespaceId,
        start: u64,
        end: u64,
    ) -> Result<Vec<Vec<Transaction>>, LightClientError>;
}

/// A read-only, trustless view of Espresso data: every block it returns is verified against
/// HotShot consensus (rooted in the configured [`Genesis`]), so the query node is untrusted.
///
/// Reads go through a [`FallbackClient`] over the configured query URLs: each request is tried
/// on the next node when one is down or lagging, so a single flaky node does not stall catch-up.
pub struct LightClientEspressoReader {
    inner: Arc<LightClient<SqlStorage, FallbackClient<QueryServiceClient>>>,
}

impl LightClientEspressoReader {
    /// `genesis` is the root of trust and must match the network the query nodes serve.
    /// `query_urls` is tried in order (primary first) via [`FallbackClient`]; must be non-empty.
    /// `db_path` persists the verified-state cache across restarts; `None` keeps it in memory
    /// (rebuilt via catch-up each start).
    pub async fn new(
        genesis: Genesis,
        query_urls: Vec<Url>,
        db_path: Option<PathBuf>,
        num_stake_tables_in_memory: usize,
        fallback_delay: Duration,
    ) -> Result<Self, LightClientError> {
        // The chain id comes from the trusted (PCR0-measured) genesis and is not checked
        // against the query node; log it so a mismatch is easy to spot.
        match genesis.chain_id {
            id if id == espresso_types::MAINNET_CHAIN_ID => {
                tracing::info!("espresso chain id: {id}, name: mainnet")
            }
            id if id == espresso_types::DECAF_CHAIN_ID => {
                tracing::info!("espresso chain id: {id}, name: decaf")
            }
            id => tracing::warn!("espresso chain id: {id}, name: unknown"),
        }

        let storage = LightClientSqliteOptions {
            lc_path: db_path,
            ..Default::default()
        }
        .connect()
        .await
        .map_err(LightClientError::Storage)?;

        let clients: Vec<QueryServiceClient> = query_urls
            .into_iter()
            .map(QueryServiceClient::new)
            .collect();
        let server = FallbackClient::builder()
            .clients(clients)
            .fallback_delay(fallback_delay)
            .build()
            .map_err(|e| LightClientError::Client(anyhow::anyhow!("fallback client: {e}")))?;
        let inner = LightClient::from_genesis_with_options(
            storage,
            server,
            genesis,
            LightClientOptions {
                num_stake_tables_in_memory,
            },
        );

        Ok(Self {
            inner: Arc::new(inner),
        })
    }
}

#[async_trait]
impl EspressoReader for LightClientEspressoReader {
    /// Latest verified HotShot block height. May underestimate (the light client never
    /// reports a height it hasn't verified); the streamer tolerates this by polling again.
    async fn block_height(&self) -> Result<u64, LightClientError> {
        self.inner
            .block_height()
            .await
            .map_err(LightClientError::Verification)
    }

    /// Verified namespace transactions for the half-open range `[start, end)` — one inner
    /// `Vec` per height (including empty blocks), which the streamer's positional parsing
    /// relies on. No inclusion proof is returned: verification already happened inside the
    /// light client, and nothing downstream needs the proof.
    async fn namespace_transactions_in_range(
        &self,
        namespace: NamespaceId,
        start: u64,
        end: u64,
    ) -> Result<Vec<Vec<Transaction>>, LightClientError> {
        let start_usize =
            usize::try_from(start).map_err(|_| LightClientError::HeightOverflow(start))?;
        let end_usize = usize::try_from(end).map_err(|_| LightClientError::HeightOverflow(end))?;
        self.inner
            .fetch_namespaces_in_range(start_usize, end_usize, namespace)
            .await
            .map_err(LightClientError::Verification)
    }
}

/// Non-verifying reader over the plain query client: reads Espresso data directly from the query
/// node **without** verifying it against consensus. Compiled only under the `unverified-reader`
/// feature (a deliberate, separately-attested trusted build) or `e2e` (tests that exercise
/// streamer behavior rather than verification). It is absent from the default trustless binary.
#[cfg(any(feature = "unverified-reader", feature = "e2e"))]
pub struct UnverifiedEspressoReader {
    client: crate::espresso_client::client::EspressoClient,
}

#[cfg(any(feature = "unverified-reader", feature = "e2e"))]
impl UnverifiedEspressoReader {
    pub fn new(config: crate::espresso_client::client::Config) -> Self {
        Self {
            client: crate::espresso_client::client::EspressoClient::from_config(config),
        }
    }
}

#[cfg(any(feature = "unverified-reader", feature = "e2e"))]
#[async_trait]
impl EspressoReader for UnverifiedEspressoReader {
    async fn block_height(&self) -> Result<u64, LightClientError> {
        self.client
            .fetch_latest_hotshot_block_height()
            .await
            .map_err(LightClientError::Verification)
    }

    async fn namespace_transactions_in_range(
        &self,
        namespace: NamespaceId,
        start: u64,
        end: u64,
    ) -> Result<Vec<Vec<Transaction>>, LightClientError> {
        let ranges = self
            .client
            .fetch_namespace_transactions_in_range(namespace, start, end)
            .await
            .map_err(LightClientError::Verification)?;
        Ok(ranges.into_iter().map(|r| r.transactions).collect())
    }
}

#[cfg(test)]
impl LightClientEspressoReader {
    /// In-memory reader with an empty genesis, for tests that exercise streamer queue logic
    /// without fetching data. Verification against it is meaningless — don't read real blocks.
    pub async fn new_for_test(query_url: Url) -> Self {
        let genesis = serde_json::from_str(
            r#"{"epoch_height":100,"first_epoch_with_dynamic_stake_table":1,"stake_table":[],"chain_id":0}"#,
        )
        .expect("valid test genesis");
        Self::new(
            genesis,
            vec![query_url],
            None,
            100,
            Duration::from_millis(300),
        )
        .await
        .expect("failed to build in-memory test light client")
    }
}

/// Derive the trusted genesis from a node's `/config/hotshot` — stake table + epoch params,
/// with `first_epoch = epoch_start_block / epoch_height + 3`. Lets tests derive the genesis
/// from the node they verify against rather than committing validator-key blobs.
#[cfg(test)]
pub(crate) async fn genesis_from_node(
    query_url: &Url,
    chain_id: espresso_types::ChainId,
) -> Genesis {
    let config_url = query_url.join("config/hotshot").expect("join config url");
    let response: Value = reqwest::Client::new()
        .get(config_url)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .expect("fetch /config/hotshot")
        .json()
        .await
        .expect("parse /config/hotshot");

    let config = &response["config"];
    let epoch_height = config["epoch_height"]
        .as_u64()
        .expect("config.epoch_height");
    let epoch_start_block = config["epoch_start_block"]
        .as_u64()
        .expect("config.epoch_start_block");
    let stake_table: Vec<Value> = config["known_nodes_with_stake"]
        .as_array()
        .expect("config.known_nodes_with_stake")
        .iter()
        .map(|node| node["stake_table_entry"].clone())
        .collect();

    Genesis {
        epoch_height,
        first_epoch_with_dynamic_stake_table: hotshot_types::data::EpochNumber::new(
            epoch_start_block / epoch_height + 3,
        ),
        stake_table: serde_json::from_value(Value::Array(stake_table))
            .expect("parse stake table from node config"),
        chain_id,
    }
}

/// Verifies the reader against a dockerized dev node (started in-test via `EspressoDevNode`,
/// so it runs in CI). Genesis-regime only. Decaf on the devnet covers dynamic catch-up.
#[cfg(test)]
mod light_client_tests {

    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::espresso_e2e::espresso_dev_node::EspressoDevNode;

    /// Logging as the binary sets it up; `CAS_LOG_FILTER` stands in for the secret's
    /// `log_filter` override.
    fn init_test_logging() {
        let log_filter = crate::init_logging();
        if let Ok(filter) = std::env::var("CAS_LOG_FILTER") {
            log_filter.apply_override(&filter);
        }
    }
    use espresso_types::{ChainId, DECAF_CHAIN_ID, MAINNET_CHAIN_ID};

    /// Verified tx payloads for `namespace` over `[0, height)`.
    async fn payloads(
        reader: &LightClientEspressoReader,
        namespace: NamespaceId,
        height: u64,
    ) -> Vec<Vec<u8>> {
        if height == 0 {
            return Vec::new();
        }
        reader
            .namespace_transactions_in_range(namespace, 0, height)
            .await
            .expect("verified namespace range")
            .into_iter()
            .flatten()
            .map(|tx| tx.payload().to_vec())
            .collect()
    }

    // Each namespace returns exactly its own verified tx (content + isolation); an unused
    // namespace verifies as empty (absence).
    #[tokio::test]
    async fn verifies_namespace_content_isolation_and_absence() {
        let node = EspressoDevNode::start().await;
        let url = node.client.config.base_url.clone();
        let reader = LightClientEspressoReader::new(
            genesis_from_node(&url, ChainId::default()).await,
            vec![url],
            None,
            100,
            Duration::from_millis(300),
        )
        .await
        .expect("build reader");

        let ns_a = NamespaceId::from(1u64);
        let ns_b = NamespaceId::from(2u64);
        let ns_unused = NamespaceId::from(3u64);
        let tx_a = b"tx-a".to_vec();
        let tx_b = b"tx-b".to_vec();
        for (ns, tx) in [(ns_a, &tx_a), (ns_b, &tx_b)] {
            node.client
                .submit_transaction(Transaction::new(ns, tx.clone()))
                .await
                .expect("submit transaction");
        }

        // Wait until both submitted txs are verified-visible (exits as soon as they appear).
        let deadline = Instant::now() + Duration::from_secs(30);
        let height = loop {
            let height = reader.block_height().await.expect("verified block height");
            if !payloads(&reader, ns_a, height).await.is_empty()
                && !payloads(&reader, ns_b, height).await.is_empty()
            {
                break height;
            }
            assert!(
                Instant::now() < deadline,
                "submitted txs not verified in time"
            );
            sleep(Duration::from_millis(500)).await;
        };

        assert_eq!(payloads(&reader, ns_a, height).await, vec![tx_a]);
        assert_eq!(payloads(&reader, ns_b, height).await, vec![tx_b]);
        let unused = payloads(&reader, ns_unused, height).await;
        assert!(unused.is_empty(), "unused namespace must verify as empty");
    }

    // Decaf /light-client/leaf/27770979. The old decoder expected a top-level
    // "data" field on Timeout3 and stalled the streamer at this height.
    #[test]
    fn decodes_decaf_timeout3_leaf_proof() {
        use hotshot_types::data::ViewChangeEvidence2;
        use light_client::consensus::leaf::LeafProof;

        let proof: LeafProof =
            serde_json::from_str(include_str!("fixtures/decaf_leaf_27770979.json"))
                .expect("decode Decaf timeout proof");
        let leaf = proof.leaves().first().expect("requested leaf");
        assert_eq!(leaf.height(), 27_770_979);
        assert!(matches!(
            &leaf.view_change_evidence,
            Some(ViewChangeEvidence2::Timeout3(_))
        ));
    }

    // The genesis chain id must deserialize from config JSON; Decaf behaviour keys off it.
    #[test]
    fn genesis_chain_id_round_trips_through_config() {
        use crate::config::ServiceConfig;
        use crate::rollups::nitro::config::NitroConfig;

        let json = r#"{
            "espresso_client": {
                "base_url": "http://placeholder.invalid/",
                "light_client": {
                    "genesis": { "epoch_height": 3000, "first_epoch_with_dynamic_stake_table": 1056, "stake_table": [], "chain_id": "0xdecaf" }
                }
            },
            "rollup": {
                "type": "nitro", "namespace_id": 1,
                "stack": { "chain_id": 412346, "feed": { "web_socket_url": "PLACEHOLDER", "current_message_count": 0 }, "l1_ws_url": "PLACEHOLDER", "l1_http_url": "PLACEHOLDER", "sequencer_inbox_address": "0x0000000000000000000000000000000000000000" }
            },
            "key_manager": { "tee_verifier_address": "0x0000000000000000000000000000000000000000", "attestation_verifier_url": "http://localhost:8080/", "tee_type": "test" }
        }"#;
        let config: ServiceConfig<NitroConfig> =
            serde_json::from_str(json).expect("config must deserialize");
        assert_eq!(
            config.espresso_client.light_client.genesis.chain_id,
            DECAF_CHAIN_ID
        );
    }

    // A genesis without `chain_id` is rejected at parse time rather than defaulted.
    #[test]
    fn genesis_without_chain_id_is_rejected() {
        let res: Result<crate::config::LightClientConfig, _> = serde_json::from_str(
            r#"{ "genesis": { "epoch_height": 1, "first_epoch_with_dynamic_stake_table": 1, "stake_table": [] } }"#,
        );
        assert!(res.is_err(), "missing chain_id must not deserialize");
    }

    // Verifies that `decaf: true` is accepted and the reader constructs successfully.
    // The full behavioral test (catching up past epoch roots without next_stake_table_hash)
    // requires a real decaf node and is covered by the devnet deployment.
    #[tokio::test]
    async fn decaf_flag_accepted() {
        let node = EspressoDevNode::start().await;
        let url = node.client.config.base_url.clone();
        // dev node doesn't trigger the decaf path but the flag must be accepted without error
        LightClientEspressoReader::new(
            genesis_from_node(&url, DECAF_CHAIN_ID).await,
            vec![url],
            None,
            100,
            Duration::from_millis(300),
        )
        .await
        .expect("reader with decaf=true must construct successfully");
        node.stop();
    }

    // Reproduces the exact devnet failure: decaf epoch root headers prior to the DRB upgrade
    // lack `next_stake_table_hash`, causing the light client to stall at block 3164996
    // (epoch 1056 = first_epoch_with_dynamic_stake_table on decaf) without `decaf: true`.
    //
    // Run manually:
    //   cargo test --lib light_client_tests::decaf_catches_up_past_missing_stake_table_hash -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "requires network access to cache.decaf.testnet.espresso.network"]
    async fn decaf_catches_up_past_missing_stake_table_hash() {
        let decaf_url = url::Url::parse("https://cache.decaf.testnet.espresso.network/")
            .expect("valid decaf URL");

        // Genesis fetched from decaf — same values as in the light-client-genesis secret.
        let genesis = genesis_from_node(&decaf_url, DECAF_CHAIN_ID).await;
        assert_eq!(genesis.epoch_height, 3000, "unexpected decaf epoch_height");
        assert_eq!(
            *genesis.first_epoch_with_dynamic_stake_table, 1056,
            "unexpected first dynamic epoch"
        );
        assert!(
            !genesis.stake_table.is_empty(),
            "stake table must not be empty"
        );
        // first_epoch_with_dynamic_stake_table = 1056 on decaf

        // With decaf: false — stake table catch-up must fail at epoch 1056 because those epoch
        // root headers lack next_stake_table_hash (pre-DRB upgrade on decaf). Force catch-up by
        // requesting the stake table quorum for epoch 1057 (just past the boundary).
        let reader_no_decaf = LightClientEspressoReader::new(
            Genesis {
                chain_id: MAINNET_CHAIN_ID,
                ..genesis.clone()
            },
            vec![decaf_url.clone()],
            None,
            100,
            Duration::from_millis(300),
        )
        .await
        .expect("build reader");
        // The stall happens when catching up through epoch 1056 to reach epoch 1057.
        // epoch 1056 is first_epoch_with_dynamic_stake_table; its root header (at block
        // 3000 * 1054 = 3162000) lacks next_stake_table_hash on decaf pre-DRB.
        // quorum_for_epoch(1057) triggers catch-up through epoch 1056.
        let err = reader_no_decaf
            .inner
            .quorum_for_epoch(hotshot_types::data::EpochNumber::new(1057))
            .await;
        assert!(
            err.is_err(),
            "expected catch-up failure at epoch 1057 with decaf=false; got Ok"
        );
        let err_msg = format!("{:#}", err.as_ref().unwrap_err());
        assert!(
            err_msg.contains("does not have next stake table hash")
                || err_msg.contains("stake table hash"),
            "expected stake table hash error, got: {err_msg}"
        );

        // With decaf: true — same catch-up must succeed.
        let reader_decaf = LightClientEspressoReader::new(
            genesis,
            vec![decaf_url],
            None,
            4096,
            Duration::from_millis(300),
        )
        .await
        .expect("build reader");
        reader_decaf
            .inner
            .quorum_for_epoch(hotshot_types::data::EpochNumber::new(1057))
            .await
            .expect("catch-up to epoch 1057 must succeed with decaf=true");
    }

    // Check of the committed Decaf light-client genesis (tee-image-builder
    // chain-configs/cas/genesis/decaf.json), the file devnets bake into their enclaves.
    // Rooted in that genesis, the light client must catch up through the first dynamic epoch
    // (1056), whose pre-DRB epoch-root headers lack `next_stake_table_hash` and need the
    // Decaf trust bypass selected by `chain_id`. Stops at the handoff: a catchup to the
    // current Decaf epoch would replay thousands of epochs.
    //
    // Run manually:
    //   DECAF_GENESIS=<PATH_TO_REPO>/tee-image-builder/chain-configs/cas/genesis/decaf.json \
    //   cargo test --lib light_client_tests::decaf_genesis_catches_up -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "requires network access to cache.decaf.testnet.espresso.network"]
    async fn decaf_genesis_catches_up() {
        init_test_logging();

        let genesis_path = std::env::var("DECAF_GENESIS")
            .expect("set DECAF_GENESIS to the committed decaf.json path");
        let genesis: Genesis =
            serde_json::from_str(&std::fs::read_to_string(&genesis_path).expect("read decaf.json"))
                .expect("decaf.json must deserialize as Genesis (including chain_id)");

        // Guard the known Decaf parameters so a wrong or stale file fails loudly.
        assert_eq!(genesis.chain_id, DECAF_CHAIN_ID, "unexpected chain_id");
        assert_eq!(genesis.epoch_height, 3000, "unexpected epoch_height");
        assert_eq!(
            *genesis.first_epoch_with_dynamic_stake_table, 1056,
            "unexpected first dynamic epoch"
        );
        assert_eq!(
            genesis.stake_table.len(),
            100,
            "unexpected stake table size"
        );

        let decaf_url = url::Url::parse("https://cache.decaf.testnet.espresso.network/")
            .expect("valid decaf URL");
        let reader = LightClientEspressoReader::new(
            genesis,
            vec![decaf_url],
            None,
            4096,
            Duration::from_millis(300),
        )
        .await
        .expect("build decaf reader");

        // Reaching epoch 1058 requires catching up through 1056 and 1057, the genesis ->
        // dynamic stake table handoff on Decaf.
        reader
            .inner
            .quorum_for_epoch(hotshot_types::data::EpochNumber::new(1058))
            .await
            .expect("decaf catch-up through the dynamic-stake-table boundary must succeed");
    }

    // End-to-end check of the committed mainnet light-client genesis (tee-image-builder
    // chain-configs/cas/genesis/mainnet.json) against Espresso mainnet: rooted in that genesis,
    // the light client must catch its stake table up through the first dynamic epoch (277),
    // where the stake table switches from the genesis set to the contract-derived one. No L1
    // RPC is needed: dynamic stake tables are learned from Espresso epoch-root headers.
    //
    // Logs go through the same subscriber as the binary. CAS_LOG_FILTER stands in for the
    // secret's `log_filter` override; without it, RUST_LOG applies, then `info`.
    //
    // Run manually:
    //   MAINNET_GENESIS=../tee-image-builder/chain-configs/cas/genesis/mainnet.json \
    //   CAS_LOG_FILTER=info,light_client=debug \
    //   cargo test --lib light_client_tests::mainnet_genesis_catches_up -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "requires network access to cache.main.net.espresso.network"]
    async fn mainnet_genesis_catches_up() {
        init_test_logging();

        let genesis_path = std::env::var("MAINNET_GENESIS")
            .expect("set MAINNET_GENESIS to the committed mainnet.json path");
        let genesis: Genesis = serde_json::from_str(
            &std::fs::read_to_string(&genesis_path).expect("read mainnet.json"),
        )
        .expect("mainnet.json must deserialize as Genesis (including chain_id)");

        // Guard the known mainnet parameters so a wrong or stale file fails loudly.
        assert_eq!(genesis.chain_id, MAINNET_CHAIN_ID, "unexpected chain_id");
        assert_eq!(genesis.epoch_height, 40000, "unexpected epoch_height");
        assert_eq!(
            *genesis.first_epoch_with_dynamic_stake_table, 277,
            "unexpected first dynamic epoch"
        );
        assert_eq!(
            genesis.stake_table.len(),
            100,
            "unexpected stake table size"
        );
        let genesis_regime_end =
            (*genesis.first_epoch_with_dynamic_stake_table - 1) * genesis.epoch_height;

        let mainnet_url =
            url::Url::parse("https://cache.main.net.espresso.network/").expect("valid mainnet URL");
        let reader = LightClientEspressoReader::new(
            genesis,
            vec![mainnet_url],
            None,
            4096,
            Duration::from_millis(300),
        )
        .await
        .expect("build mainnet reader");

        // Reaching epoch 278 requires catching up through epoch 277, the genesis -> dynamic
        // stake table handoff.
        reader
            .inner
            .quorum_for_epoch(hotshot_types::data::EpochNumber::new(278))
            .await
            .expect("mainnet catch-up through the dynamic-stake-table boundary must succeed");

        let height = reader.block_height().await.expect("verified block height");
        tracing::info!(height, "mainnet light client verified height");
        assert!(
            height > genesis_regime_end,
            "verified height {height} should be past the genesis regime (block {genesis_regime_end})"
        );
    }
}
