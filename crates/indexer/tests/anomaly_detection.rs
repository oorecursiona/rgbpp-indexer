//! The two anomaly detectors, end to end: a scripted Bitcoin data source on one side
//! and a real PostgreSQL on the other.
//!
//! Like `crates/store/tests/schema.rs`, each test gets its own schema and skips
//! without `TEST_DATABASE_URL`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rgbpp_btc::{BtcBlockRef, BtcDataSource, BtcTip, BtcTxInfo, BtcTxOutput, BtcUtxo};
use rgbpp_ckb::CkbClient;
use rgbpp_indexer::verify::CommitmentVerifier;
use rgbpp_indexer::{Reconciler, Sweeper};
use rgbpp_store::models::{BlockRecord, IndexBatch, NewCell, NewTransition};
use rgbpp_store::state::CKB_STREAM;
use rgbpp_store::Store;
use rgbpp_types::asset::AssetKind;
use rgbpp_types::bitcoin::BtcBlockHash;
use rgbpp_types::config::Config;
use rgbpp_types::{BtcOutPoint, BtcTxid, LockKind, OutpointSpendStatus, TransitionKind};
use sqlx::postgres::PgPoolOptions;

const CONFIG: &str = r#"
[database]
url = "postgres://unused"

[ckb]
rpc_url = "http://127.0.0.1:1"
start_block = 100

[btc]
source = "esplora"
base_url = "http://127.0.0.1:1"

[protocol.rgbpp_lock]
code_hash = "0xbc6c568a1a0d0a09f6844dc9d74ddb4343c32143ff25f727c59edf4fb72d6936"
hash_type = "type"

[protocol.btc_time_lock]
code_hash = "0x70d64497a075bd651e98ac030455ea200637ee325a12ad08aff03f1a117e5a62"
hash_type = "type"

[sweep]
# One outpoint per page, so every test walks the paging path.
batch_size = 1
misspend_grace_confirmations = 6
"#;

/// A Bitcoin data source that knows exactly the transactions it was given, and
/// counts how often it is asked for one.
#[derive(Debug, Default)]
struct ScriptedBtc {
    tip: AtomicU32,
    txs: Mutex<HashMap<BtcTxid, BtcTxInfo>>,
    tx_requests: AtomicUsize,
}

impl ScriptedBtc {
    fn add_tx(&self, byte: u8, height: u32, commitment: Option<[u8; 32]>) {
        let mut outputs = vec![BtcTxOutput {
            value: 546,
            script_pubkey: vec![0x51],
            address: None,
        }];
        if let Some(commitment) = commitment {
            // OP_RETURN, push 32 bytes.
            let mut script = vec![0x6a, 0x20];
            script.extend_from_slice(&commitment);
            outputs.insert(
                0,
                BtcTxOutput {
                    value: 0,
                    script_pubkey: script,
                    address: None,
                },
            );
        }
        let txid = btc_txid(byte);
        self.txs.lock().unwrap().insert(
            txid,
            BtcTxInfo {
                txid,
                confirmation: Some(BtcBlockRef {
                    height,
                    hash: block_hash(),
                    time: 1_700_000_000,
                }),
                inputs: vec![],
                outputs,
                fee: None,
            },
        );
    }
}

#[async_trait]
impl BtcDataSource for ScriptedBtc {
    fn name(&self) -> &'static str {
        "scripted"
    }

    async fn tip(&self) -> rgbpp_btc::Result<BtcTip> {
        Ok(BtcTip {
            height: self.tip.load(Ordering::SeqCst),
            hash: block_hash(),
        })
    }

    async fn block_hash_at(&self, _height: u32) -> rgbpp_btc::Result<Option<BtcBlockHash>> {
        Ok(None)
    }

    async fn transaction(&self, txid: &BtcTxid) -> rgbpp_btc::Result<Option<BtcTxInfo>> {
        self.tx_requests.fetch_add(1, Ordering::SeqCst);
        Ok(self.txs.lock().unwrap().get(txid).cloned())
    }

    async fn outpoint_status(
        &self,
        _outpoint: &BtcOutPoint,
    ) -> rgbpp_btc::Result<OutpointSpendStatus> {
        Ok(OutpointSpendStatus::Unknown)
    }

    async fn address_utxos(&self, _address: &str) -> rgbpp_btc::Result<Vec<BtcUtxo>> {
        Ok(vec![])
    }
}

struct Harness {
    store: Store,
    btc: Arc<ScriptedBtc>,
    reconciler: Reconciler,
    config: Arc<Config>,
}

impl Harness {
    fn sweeper(&self) -> Sweeper {
        Sweeper::new(
            self.store.clone(),
            self.reconciler.clone(),
            self.config.clone(),
        )
    }

    fn verifier(&self) -> CommitmentVerifier {
        CommitmentVerifier::new(
            self.store.clone(),
            self.reconciler.clone(),
            self.config.clone(),
        )
    }

    /// Open anomalies as `(kind, bitcoin txid byte or ckb tx hash byte)`, sorted.
    async fn open_anomalies(&self) -> Vec<(String, u8)> {
        let mut found: Vec<(String, u8)> = self
            .store
            .list_anomalies(None, false, 100)
            .await
            .unwrap()
            .into_iter()
            .map(|row| {
                let subject = row.ckb_tx_hash.or(row.btc_txid).unwrap();
                (row.kind, subject[0])
            })
            .collect();
        found.sort();
        found
    }
}

/// Build an isolated harness, or return `None` when no test database is configured.
async fn harness(test_name: &str) -> Option<Harness> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let schema = format!("test_indexer_{test_name}");

    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect to the test database");
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&admin)
        .await
        .expect("drop schema");
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .expect("create schema");
    admin.close().await;

    let search_path = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            let search_path = search_path.clone();
            Box::pin(async move {
                sqlx::query(&format!("SET search_path TO {search_path}"))
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .expect("connect with an isolated schema");

    let store = Store::from_pool(pool);
    store.migrate().await.expect("migrations apply cleanly");
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let config = Arc::new(Config::from_toml_str(CONFIG).unwrap());
    let btc = Arc::new(ScriptedBtc::default());
    // Never called by either detector; it only has to exist.
    let ckb = Arc::new(
        CkbClient::new(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Duration::from_secs(1),
            10,
        )
        .unwrap(),
    );
    let reconciler = Reconciler::new(store.clone(), btc.clone(), ckb, config.clone());

    Some(Harness {
        store,
        btc,
        reconciler,
        config,
    })
}

fn btc_txid(byte: u8) -> BtcTxid {
    BtcTxid::from_display_bytes([byte; 32])
}

fn block_hash() -> BtcBlockHash {
    BtcBlockHash::from_hex(&"00".repeat(32)).unwrap()
}

fn hash(byte: u8) -> Vec<u8> {
    vec![byte; 32]
}

/// A live RGB++ cell bound to output 0 of the Bitcoin transaction `btc_byte`.
fn bound_cell(index: i32, btc_byte: u8) -> NewCell {
    NewCell {
        ckb_tx_hash: hash(1),
        output_index: index,
        lock_kind: LockKind::Rgbpp,
        btc_txid: btc_txid(btc_byte).to_display_vec(),
        btc_vout: Some(0),
        btc_time_after: None,
        btc_time_target_lock_hash: None,
        btc_time_target_lock: None,
        lock_hash: hash(btc_byte),
        lock_args: vec![],
        type_hash: Some(hash(0xaa)),
        type_script: None,
        asset_kind: AssetKind::Xudt,
        udt_amount: None,
        capacity: 0,
        cell_data: vec![],
        created_block_number: 100,
        created_block_hash: hash(100),
        created_tx_index: 0,
    }
}

fn transition(
    ckb_byte: u8,
    block: i64,
    kind: TransitionKind,
    btc_byte: u8,
    expected: [u8; 32],
) -> NewTransition {
    NewTransition {
        ckb_tx_hash: hash(ckb_byte),
        block_number: block,
        block_hash: hash(block as u8),
        tx_index: 0,
        block_timestamp: None,
        kind,
        btc_txid: Some(btc_txid(btc_byte).to_display_vec()),
        input_cell_count: 1,
        output_cell_count: 1,
        expected_commitment: Some(expected.to_vec()),
    }
}

/// A batch that leaves the stream fully caught up at `number`, which is what lets
/// misspend detection run at all.
fn batch(number: i64) -> IndexBatch {
    IndexBatch {
        blocks: vec![BlockRecord {
            number,
            hash: hash(number as u8),
            parent_hash: hash((number - 1) as u8),
            timestamp: chrono::Utc::now(),
            has_rgbpp_activity: true,
        }],
        checkpoint_number: number,
        checkpoint_hash: Some(hash(number as u8)),
        chain_tip: number + 24,
        target: number,
        reorg_lag: 24,
        ..Default::default()
    }
}

async fn observe_spent(store: &Store, bound: u8, spender: u8, height: Option<u32>) {
    let spender = btc_txid(spender);
    let status = match height {
        Some(height) => OutpointSpendStatus::SpentConfirmed { spender, height },
        None => OutpointSpendStatus::SpentUnconfirmed { spender },
    };
    store
        .upsert_observation(&btc_txid(bound).to_display_vec(), 0, status, None, "test")
        .await
        .unwrap();
}

#[tokio::test]
async fn misspends_are_paged_reported_once_and_resolved() {
    let Some(h) = harness("misspends").await else {
        return;
    };

    // Five bindings, each spent on Bitcoin, none consumed on CKB.
    let mut b = batch(100);
    for (index, bound) in [0x0a, 0x0b, 0x0c, 0x0d, 0x0e].into_iter().enumerate() {
        b.cells.push(bound_cell(index as i32, bound));
    }
    // 0x0d's spender did reach CKB: there is a transition naming it.
    b.transitions
        .push(transition(9, 100, TransitionKind::Transfer, 0xd1, [0; 32]));
    h.store.apply_batch(&b).await.unwrap();

    observe_spent(&h.store, 0x0a, 0xa1, Some(100)).await; // deep, spender commits
    observe_spent(&h.store, 0x0b, 0xb1, Some(109)).await; // still inside the grace period
    observe_spent(&h.store, 0x0c, 0xc1, Some(100)).await; // deep, spender commits to nothing
    observe_spent(&h.store, 0x0d, 0xd1, Some(100)).await; // deep, but answered on CKB
    observe_spent(&h.store, 0x0e, 0xe1, None).await; // unconfirmed
    h.btc.add_tx(0xa1, 100, Some([0x77; 32]));
    h.btc.add_tx(0xc1, 100, None);
    h.btc.tip.store(110, Ordering::SeqCst);

    let sweeper = h.sweeper();

    // With a page size of one, finding both means the whole set was walked.
    let report = sweeper.detect_misspends().await.unwrap();
    assert_eq!((report.flagged, report.new), (2, 2));
    assert_eq!(
        h.open_anomalies().await,
        vec![
            ("btc_spent_without_ckb".to_string(), 0x0a),
            ("no_commitment_in_spender".to_string(), 0x0c),
        ]
    );
    assert_eq!(h.btc.tx_requests.load(Ordering::SeqCst), 2);

    // The same findings again are not news, and cost no Bitcoin requests: both
    // spenders are confirmed, so their commitments come from the cache.
    let report = sweeper.detect_misspends().await.unwrap();
    assert_eq!((report.flagged, report.new), (2, 0));
    assert_eq!(h.btc.tx_requests.load(Ordering::SeqCst), 2);

    // Ten blocks on, 0x0b has outlived its grace period.
    h.btc.tip.store(120, Ordering::SeqCst);
    let report = sweeper.detect_misspends().await.unwrap();
    assert_eq!((report.flagged, report.new), (3, 1));

    // The CKB side of 0x0a's spend lands late: the finding closes itself.
    let mut b = batch(101);
    b.transitions
        .push(transition(10, 101, TransitionKind::Transfer, 0xa1, [0; 32]));
    h.store.apply_batch(&b).await.unwrap();
    let report = sweeper.detect_misspends().await.unwrap();
    assert_eq!((report.flagged, report.new), (2, 0));
    assert_eq!(
        h.open_anomalies().await,
        vec![
            ("no_commitment_in_spender".to_string(), 0x0b),
            ("no_commitment_in_spender".to_string(), 0x0c),
        ]
    );
}

#[tokio::test]
async fn misspend_detection_waits_for_the_ckb_index() {
    let Some(h) = harness("misspends_behind").await else {
        return;
    };

    let mut b = batch(100);
    b.cells.push(bound_cell(0, 0x0a));
    // Far behind its target: "no transition exists" means nothing yet.
    b.target = 100_000;
    h.store.apply_batch(&b).await.unwrap();
    observe_spent(&h.store, 0x0a, 0xa1, Some(100)).await;
    h.btc.tip.store(200, Ordering::SeqCst);

    let report = h.sweeper().detect_misspends().await.unwrap();
    assert_eq!((report.flagged, report.new), (0, 0));
    assert!(h.open_anomalies().await.is_empty());
}

#[tokio::test]
async fn missing_commitment_is_an_anomaly_only_where_one_is_required() {
    let Some(h) = harness("missing_commitment").await else {
        return;
    };

    let mut b = batch(100);
    // A transfer spent RGB++ cells, so its Bitcoin transaction must commit to it.
    b.transitions.push(transition(
        1,
        100,
        TransitionKind::Transfer,
        0x51,
        [0xab; 32],
    ));
    // A time unlock that also created RGB++ cells names a pre-existing UTXO's
    // transaction, which never committed to anything.
    b.transitions.push(transition(
        2,
        100,
        TransitionKind::BtcTimeUnlock,
        0x52,
        [0xab; 32],
    ));
    b.transitions.push(transition(
        3,
        100,
        TransitionKind::Transfer,
        0x53,
        [0xab; 32],
    ));
    h.store.apply_batch(&b).await.unwrap();

    h.btc.add_tx(0x51, 100, None);
    h.btc.add_tx(0x52, 100, None);
    h.btc.add_tx(0x53, 100, Some([0xab; 32]));

    let report = h.verifier().verify_once().await.unwrap();
    assert_eq!(report.checked, 3);
    assert_eq!(report.matched, 1);
    assert_eq!(report.missing_commitment, 2);

    // Both are labelled `missing`; only the transfer is a finding.
    for ckb_byte in [1, 2] {
        let row = h
            .store
            .transition_by_ckb_tx(&hash(ckb_byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.commitment_status, "missing");
    }
    assert_eq!(
        h.open_anomalies().await,
        vec![("missing_commitment".to_string(), 1)]
    );
    let anomaly = &h.store.list_anomalies(None, false, 10).await.unwrap()[0];
    assert_eq!(anomaly.detail["transition_kind"], "transfer");
    assert_eq!(anomaly.detail["btc_txid"], btc_txid(0x51).to_hex());
    assert_eq!(anomaly.detail["expected"], hex::encode([0xab; 32]));
}
