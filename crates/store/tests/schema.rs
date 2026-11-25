//! Schema and query tests against a real PostgreSQL.
//!
//! The store writes runtime SQL, so these are the only thing validating it. Each test
//! gets its own schema and they run in parallel; without `TEST_DATABASE_URL` they
//! skip.

use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::Utc;
use rgbpp_store::models::*;
use rgbpp_store::state::CKB_STREAM;
use rgbpp_store::timeseries::{ActivityDimension, ActivityStatsQuery, StatsInterval};
use rgbpp_store::Store;
use rgbpp_types::asset::AssetKind;
use rgbpp_types::bitcoin::BtcTxid;
use rgbpp_types::protocol::LockKind;
use rgbpp_types::state::{AnomalyKind, OutpointSpendStatus, TransitionKind};
use sqlx::postgres::PgPoolOptions;

/// Build an isolated store, or return `None` when no test database is configured.
async fn store_for(test_name: &str) -> Option<Store> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let schema = format!("test_{test_name}");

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
    Some(store)
}

fn txid(byte: u8) -> Vec<u8> {
    BtcTxid::from_display_bytes([byte; 32]).to_display_vec()
}

fn hash(byte: u8) -> Vec<u8> {
    vec![byte; 32]
}

fn rgbpp_cell(tx_byte: u8, index: i32, btc_byte: u8, vout: i32, block: i64) -> NewCell {
    NewCell {
        ckb_tx_hash: hash(tx_byte),
        output_index: index,
        lock_kind: LockKind::Rgbpp,
        btc_txid: txid(btc_byte),
        btc_vout: Some(vout),
        btc_time_after: None,
        btc_time_target_lock_hash: None,
        btc_time_target_lock: None,
        lock_hash: hash(tx_byte.wrapping_add(100)),
        lock_args: vec![1, 2, 3],
        type_hash: Some(hash(0xaa)),
        type_script: Some(serde_json::json!({
            "code_hash": "0x00", "hash_type": "type", "args": "0x"
        })),
        asset_kind: AssetKind::Xudt,
        udt_amount: Some(BigDecimal::from_str("340282366920938463463374607431768211455").unwrap()),
        capacity: 100 * 100_000_000,
        cell_data: vec![0xff; 16],
        created_block_number: block,
        created_block_hash: hash(block as u8),
        created_tx_index: 0,
    }
}

fn block_record(number: i64) -> BlockRecord {
    BlockRecord {
        number,
        hash: hash(number as u8),
        parent_hash: hash((number - 1) as u8),
        timestamp: Utc::now(),
        has_rgbpp_activity: true,
    }
}

fn batch(number: i64) -> IndexBatch {
    IndexBatch {
        blocks: vec![block_record(number)],
        checkpoint_number: number,
        checkpoint_hash: Some(hash(number as u8)),
        chain_tip: number + 24,
        target: number,
        reorg_lag: 24,
        ..Default::default()
    }
}

#[tokio::test]
async fn cell_status_derivation() {
    let Some(store) = store_for("lifecycle").await else {
        eprintln!("skipping: TEST_DATABASE_URL is not set");
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    // A u128 amount at its maximum: the reason the column is NUMERIC(40, 0) and the
    // API renders amounts as strings.
    let cell = rgbpp_cell(1, 0, 0x77, 3, 100);
    let mut first = batch(100);
    first.cells.push(cell.clone());
    first.transitions.push(NewTransition {
        ckb_tx_hash: hash(1),
        block_number: 100,
        block_hash: hash(100),
        tx_index: 0,
        block_timestamp: Some(Utc::now()),
        kind: TransitionKind::Issuance,
        btc_txid: Some(txid(0x77)),
        input_cell_count: 0,
        output_cell_count: 1,
        expected_commitment: Some(vec![0xab; 32]),
    });
    let stats = store.apply_batch(&first).await.unwrap();
    assert_eq!(stats.cells, 1);
    assert_eq!(stats.transitions, 1);

    // No Bitcoin observation yet: the cell reads as live.
    let rows = store
        .cells_by_btc_outpoints(&[txid(0x77)], &[3], false)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "live");
    assert_eq!(
        rows[0].udt_amount.as_ref().unwrap().to_string(),
        "340282366920938463463374607431768211455"
    );

    // Bitcoin says the bound UTXO is spent; CKB has not caught up. This is the gap
    // the whole on-demand path exists to expose.
    let changed = store
        .upsert_observation(
            &txid(0x77),
            3,
            OutpointSpendStatus::SpentUnconfirmed {
                spender: BtcTxid::from_display_bytes([0x99; 32]),
            },
            Some("bc1qexample"),
            "test",
        )
        .await
        .unwrap();
    assert!(changed, "a first observation counts as a change");

    let rows = store
        .cells_by_btc_outpoints(&[txid(0x77)], &[3], false)
        .await
        .unwrap();
    assert_eq!(rows[0].status, "pending_ckb");
    assert_eq!(rows[0].btc_address.as_deref(), Some("bc1qexample"));

    // Re-observing the same status is not a change.
    let changed = store
        .upsert_observation(
            &txid(0x77),
            3,
            OutpointSpendStatus::SpentUnconfirmed {
                spender: BtcTxid::from_display_bytes([0x99; 32]),
            },
            None,
            "test",
        )
        .await
        .unwrap();
    assert!(!changed);
    // ... and the address survives an observation that did not carry one.
    let observation = store
        .get_observation(&txid(0x77), 3)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observation.address.as_deref(), Some("bc1qexample"));

    // The CKB transition lands: the cell is now unambiguously spent.
    let mut second = batch(101);
    second.spends.push(CellSpend {
        ckb_tx_hash: hash(1),
        output_index: 0,
        consumed_block_number: 101,
        consumed_block_hash: hash(101),
        consumed_tx_hash: hash(2),
        consumed_tx_index: 1,
        consumed_input_index: 0,
    });
    let stats = store.apply_batch(&second).await.unwrap();
    assert_eq!(stats.spends, 1, "the spend attached to a known cell");

    let rows = store
        .cells_by_btc_outpoints(&[txid(0x77)], &[3], true)
        .await
        .unwrap();
    assert_eq!(rows[0].status, "spent");
    assert_eq!(rows[0].consumed_block_number, Some(101));

    // Spent cells are excluded unless asked for.
    let live = store
        .cells_by_btc_outpoints(&[txid(0x77)], &[3], false)
        .await
        .unwrap();
    assert!(live.is_empty());

    // The checkpoint moved with the data, in the same transaction.
    let state = store.get_stream_state(CKB_STREAM).await.unwrap().unwrap();
    assert_eq!(state.last_block_number, 101);
    assert_eq!(state.reorg_lag, 24);

    let counts = store.counts().await.unwrap();
    assert_eq!(counts.total_cells, 1);
    assert_eq!(counts.live_cells, 0);
    assert_eq!(counts.transitions, 1);
}

/// The status rule exists twice: as SQL in the `rgbpp_cell_status` view, and as Rust
/// in `rgbpp_types::state::derive_cell_status`. Two implementations of one rule drift,
/// and the drift would be invisible — the view feeds the API while the Rust function
/// feeds everything reasoning in-process. This pins them together.
#[tokio::test]
async fn view_matches_rust_status() {
    let Some(store) = store_for("status_parity").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let spender = BtcTxid::from_display_bytes([0x99; 32]);
    let cases = [
        (0x11u8, false, OutpointSpendStatus::Unknown),
        (0x22, false, OutpointSpendStatus::Unspent),
        (
            0x33,
            false,
            OutpointSpendStatus::SpentUnconfirmed { spender },
        ),
        (
            0x44,
            false,
            OutpointSpendStatus::SpentConfirmed {
                spender,
                height: 800_000,
            },
        ),
        (0x55, true, OutpointSpendStatus::Unspent),
        (
            0x66,
            true,
            OutpointSpendStatus::SpentConfirmed {
                spender,
                height: 800_000,
            },
        ),
    ];

    let mut b = batch(100);
    for (index, (btc_byte, _, _)) in cases.iter().enumerate() {
        b.cells.push(rgbpp_cell(1, index as i32, *btc_byte, 0, 100));
    }
    store.apply_batch(&b).await.unwrap();

    let mut consumed = batch(101);
    for (index, (_, is_consumed, _)) in cases.iter().enumerate() {
        if *is_consumed {
            consumed.spends.push(CellSpend {
                ckb_tx_hash: hash(1),
                output_index: index as i32,
                consumed_block_number: 101,
                consumed_block_hash: hash(101),
                consumed_tx_hash: hash(2),
                consumed_tx_index: 0,
                consumed_input_index: index as i32,
            });
        }
    }
    store.apply_batch(&consumed).await.unwrap();

    for (btc_byte, _, status) in cases {
        if status != OutpointSpendStatus::Unknown {
            store
                .upsert_observation(&txid(btc_byte), 0, status, None, "test")
                .await
                .unwrap();
        }
    }

    for (index, (btc_byte, is_consumed, status)) in cases.iter().enumerate() {
        let row = store
            .cell_by_out_point(&hash(1), index as i32)
            .await
            .unwrap()
            .unwrap();
        let from_rust = rgbpp_types::state::derive_cell_status(*is_consumed, *status);
        assert_eq!(
            row.status,
            from_rust.as_str(),
            "view and Rust disagree for btc {btc_byte:#x} (consumed: {is_consumed}, btc: {status:?})"
        );
    }
}

#[tokio::test]
async fn orphan_spend_reports_zero() {
    let Some(store) = store_for("orphan_spend").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    b.spends.push(CellSpend {
        ckb_tx_hash: hash(0xee),
        output_index: 0,
        consumed_block_number: 100,
        consumed_block_hash: hash(100),
        consumed_tx_hash: hash(2),
        consumed_tx_index: 0,
        consumed_input_index: 0,
    });
    // The scanner relies on this count to notice gaps it has to backfill.
    assert_eq!(store.apply_batch(&b).await.unwrap().spends, 0);
}

#[tokio::test]
async fn refresh_queue_lifecycle() {
    let Some(store) = store_for("queue").await else {
        return;
    };

    store
        .enqueue_refresh(&txid(1), 0, "sweep", rgbpp_store::queue::priority::SWEEP)
        .await
        .unwrap();
    // Re-queueing at higher urgency promotes the existing entry rather than duplicating it.
    store
        .enqueue_refresh(&txid(1), 0, "api", rgbpp_store::queue::priority::ON_DEMAND)
        .await
        .unwrap();
    store
        .enqueue_refresh_many(
            &[(txid(2), 1), (txid(3), 0)],
            "sweep",
            rgbpp_store::queue::priority::SWEEP,
        )
        .await
        .unwrap();
    assert_eq!(store.refresh_queue_depth().await.unwrap(), 3);

    let claimed = store.claim_refresh_batch(10).await.unwrap();
    assert_eq!(claimed.len(), 3);
    assert_eq!(claimed[0].priority, rgbpp_store::queue::priority::ON_DEMAND);
    assert_eq!(claimed[0].attempts, 1);

    // Backoff was applied at claim time, so nothing is immediately due again.
    assert!(store.claim_refresh_batch(10).await.unwrap().is_empty());

    store.complete_refresh(&txid(1), 0).await.unwrap();
    assert_eq!(store.refresh_queue_depth().await.unwrap(), 2);

    store
        .fail_refresh(&txid(2), 1, "upstream timeout")
        .await
        .unwrap();
    let dropped = store.drop_exhausted_refreshes(1).await.unwrap();
    assert_eq!(
        dropped.len(),
        2,
        "both remaining entries hit the attempt cap"
    );
    assert_eq!(store.refresh_queue_depth().await.unwrap(), 0);
}

#[tokio::test]
async fn anomaly_dedup_and_reopen() {
    let Some(store) = store_for("anomalies").await else {
        return;
    };
    let key = rgbpp_store::anomalies::dedup_key(AnomalyKind::BtcSpentWithoutCkb, "abc:0");

    for (confirmations, news) in [(6, true), (7, false)] {
        let is_new = store
            .record_anomaly(
                AnomalyKind::BtcSpentWithoutCkb,
                &key,
                Some(&txid(1)),
                Some(0),
                None,
                None,
                serde_json::json!({ "confirmations": confirmations }),
            )
            .await
            .unwrap();
        assert_eq!(is_new, news, "only the first detection is news");
    }
    let open = store.list_anomalies(None, false, 10).await.unwrap();
    assert_eq!(open.len(), 1, "the same finding is one row, not two");
    assert_eq!(open[0].detail["confirmations"], 7, "detail is refreshed");
    assert_eq!(store.open_anomaly_count().await.unwrap(), 1);

    assert!(store.resolve_anomaly(&key).await.unwrap());
    assert!(
        !store.resolve_anomaly(&key).await.unwrap(),
        "already resolved"
    );
    assert!(store
        .list_anomalies(None, false, 10)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(store.list_anomalies(None, true, 10).await.unwrap().len(), 1);

    // Resolved today: the series shows both halves of the finding's life.
    let today = Utc::now()
        .date_naive()
        .and_time(chrono::NaiveTime::MIN)
        .and_utc();
    let (since, until) = (
        today - chrono::Duration::days(7),
        today + chrono::Duration::days(1),
    );
    let daily = store
        .anomaly_stats(since, until, StatsInterval::Day)
        .await
        .unwrap();
    assert_eq!(daily.len(), 1);
    assert_eq!(daily[0].bucket_start, today);
    assert_eq!(daily[0].bucket_end, until);
    assert_eq!(daily[0].kind, "btc_spent_without_ckb");
    assert_eq!((daily[0].detected, daily[0].resolved), (1, 1));

    // As one bucket, the bucket is the range that was asked for.
    let whole = store
        .anomaly_stats(since, until, StatsInterval::All)
        .await
        .unwrap();
    assert_eq!(whole.len(), 1);
    assert_eq!((whole[0].bucket_start, whole[0].bucket_end), (since, until));
    assert_eq!((whole[0].detected, whole[0].resolved), (1, 1));

    // A range that ends before today sees nothing.
    assert!(store
        .anomaly_stats(since, today, StatsInterval::Day)
        .await
        .unwrap()
        .is_empty());

    // A finding that comes back reopens rather than staying silently closed.
    let reopened = store
        .record_anomaly(
            AnomalyKind::BtcSpentWithoutCkb,
            &key,
            Some(&txid(1)),
            Some(0),
            None,
            None,
            serde_json::json!({}),
        )
        .await
        .unwrap();
    assert!(reopened, "coming back after being resolved is news again");
    assert_eq!(
        store.list_anomalies(None, false, 10).await.unwrap().len(),
        1
    );

    // Reopening clears `resolved_at`, so the finding counts once, as detected.
    let daily = store
        .anomaly_stats(since, until, StatsInterval::Day)
        .await
        .unwrap();
    assert_eq!((daily[0].detected, daily[0].resolved), (1, 0));

    store
        .record_anomaly(
            AnomalyKind::MissingCommitment,
            &rgbpp_store::anomalies::dedup_key(AnomalyKind::MissingCommitment, "cafe"),
            Some(&txid(2)),
            None,
            Some(&hash(7)),
            None,
            serde_json::json!({}),
        )
        .await
        .unwrap();
    let by_kind: Vec<(String, i64, i64)> = store
        .anomaly_counts_by_kind()
        .await
        .unwrap()
        .into_iter()
        .map(|c| (c.kind, c.open, c.resolved))
        .collect();
    assert_eq!(
        by_kind,
        vec![
            ("btc_spent_without_ckb".to_string(), 1, 0),
            ("missing_commitment".to_string(), 1, 0),
        ]
    );

    // Resolving by outpoint is what happens when the CKB transition finally lands.
    assert_eq!(
        store
            .resolve_anomalies_for_outpoint(&txid(1), 0)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn work_lists_derived() {
    let Some(store) = store_for("worklists").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    b.cells.push(rgbpp_cell(1, 0, 0x11, 0, 100));
    b.cells.push(rgbpp_cell(1, 1, 0x22, 1, 100));
    store.apply_batch(&b).await.unwrap();

    // An address's UTXO set is mostly not RGB++. Only the bound outpoints are kept,
    // so this table tracks protocol activity rather than total wallet activity.
    let recorded = store
        .record_outpoint_addresses(
            &[txid(0x11), txid(0xde), txid(0xad)],
            &[0, 0, 7],
            "bc1qalice",
        )
        .await
        .unwrap();
    assert_eq!(
        recorded, 1,
        "only the outpoint with a bound cell is recorded"
    );

    let believed = store
        .live_bound_outpoints_for_address("bc1qalice")
        .await
        .unwrap();
    assert_eq!(believed, vec![(txid(0x11), 0)]);

    store
        .upsert_observation(&txid(0x11), 0, OutpointSpendStatus::Unspent, None, "test")
        .await
        .unwrap();

    // Paging over the sweep work list.
    let page = store.live_bound_outpoints_after(None, 0, 1).await.unwrap();
    assert_eq!(page.len(), 1);
    let next = store
        .live_bound_outpoints_after(Some(&page[0].0), page[0].1, 10)
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_ne!(next[0], page[0]);

    // A spent binding with no CKB transition is exactly the pending window.
    store
        .upsert_observation(
            &txid(0x22),
            1,
            OutpointSpendStatus::SpentConfirmed {
                spender: BtcTxid::from_display_bytes([0x99; 32]),
                height: 800_000,
            },
            None,
            "test",
        )
        .await
        .unwrap();
    let pending = store
        .pending_ckb_outpoints_after(None, 0, 10)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].vout, 1);
    assert_eq!(
        pending[0].spend_status().unwrap(),
        OutpointSpendStatus::SpentConfirmed {
            spender: BtcTxid::from_display_bytes([0x99; 32]),
            height: 800_000,
        }
    );

    let counts = store.counts().await.unwrap();
    assert_eq!(counts.pending_ckb_cells, 1);
    assert_eq!(counts.live_cells, 2);

    // The pending list is paged by outpoint, and an outpoint carrying several cells
    // is still one entry: the misspend check walks all of it, a page at a time.
    let mut b = batch(101);
    b.cells.push(rgbpp_cell(2, 0, 0x22, 1, 101));
    b.cells.push(rgbpp_cell(2, 1, 0x33, 0, 101));
    store.apply_batch(&b).await.unwrap();
    store
        .upsert_observation(
            &txid(0x33),
            0,
            OutpointSpendStatus::SpentUnconfirmed {
                spender: BtcTxid::from_display_bytes([0x98; 32]),
            },
            None,
            "test",
        )
        .await
        .unwrap();

    let first = store.pending_ckb_outpoints_after(None, 0, 1).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!((first[0].txid.clone(), first[0].vout), (txid(0x22), 1));
    let second = store
        .pending_ckb_outpoints_after(Some(&first[0].txid), first[0].vout, 1)
        .await
        .unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!((second[0].txid.clone(), second[0].vout), (txid(0x33), 0));
    assert!(store
        .pending_ckb_outpoints_after(Some(&second[0].txid), second[0].vout, 1)
        .await
        .unwrap()
        .is_empty());
}

/// The misspend check re-examines open findings on every pass, so it reads a
/// spender's commitment from the cache — but only once the transaction is confirmed,
/// since an unconfirmed one can still be replaced.
#[tokio::test]
async fn confirmed_tx_commitment_cache() {
    let Some(store) = store_for("txcache").await else {
        return;
    };
    let cached = |byte: u8| {
        let store = store.clone();
        async move {
            store
                .confirmed_btc_tx_commitment(&txid(byte))
                .await
                .unwrap()
        }
    };

    assert_eq!(cached(1).await, None, "never fetched");

    store
        .upsert_btc_tx(
            &txid(1),
            None,
            None,
            None,
            Some(&[0xcc; 32]),
            1,
            2,
            None,
            "test",
        )
        .await
        .unwrap();
    assert_eq!(cached(1).await, None, "unconfirmed: ask the data source");

    store
        .upsert_btc_tx(
            &txid(1),
            Some(800_000),
            Some(&hash(8)),
            Some(Utc::now()),
            Some(&[0xcc; 32]),
            1,
            2,
            None,
            "test",
        )
        .await
        .unwrap();
    assert_eq!(cached(1).await, Some(Some(vec![0xcc; 32])));

    store
        .upsert_btc_tx(
            &txid(2),
            Some(800_001),
            Some(&hash(9)),
            None,
            None,
            1,
            1,
            None,
            "test",
        )
        .await
        .unwrap();
    assert_eq!(
        cached(2).await,
        Some(None),
        "confirmed without a commitment is an answer, not a miss"
    );
}

/// Ownership must come from the funding transaction, not from an address's live UTXO
/// listing. The listing can only ever label bindings that are still unspent when
/// someone asks, so a binding spent before first contact would be permanently
/// unattributable — and spent bindings are exactly what transaction history is made
/// of.
#[tokio::test]
async fn binding_address_from_funding_tx() {
    let Some(store) = store_for("binding_addresses").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    b.cells.push(rgbpp_cell(1, 0, 0x11, 0, 100)); // funded by tx 0x11, vout 0
    b.cells.push(rgbpp_cell(1, 1, 0x11, 2, 100)); // same funding tx, vout 2
    b.cells.push(rgbpp_cell(1, 2, 0x22, 0, 100)); // a different funding tx
    store.apply_batch(&b).await.unwrap();

    assert_eq!(store.bindings_missing_address().await.unwrap(), 3);

    // One funding transaction labels every bound output it created. Outputs with no
    // RGB++ cell (vout 1 here) are not stored: a funding transaction is mostly change
    // and payment outputs that mean nothing to this indexer.
    let labelled = store
        .record_binding_addresses(
            &txid(0x11),
            &[
                (0, "bc1qalice".to_string()),
                (1, "bc1qchange".to_string()),
                (2, "bc1qalice".to_string()),
            ],
        )
        .await
        .unwrap();
    assert_eq!(labelled, 2, "only the two outputs carrying cells");
    assert_eq!(store.bindings_missing_address().await.unwrap(), 1);

    assert!(store
        .get_observation(&txid(0x11), 1)
        .await
        .unwrap()
        .is_none());

    let believed = store
        .live_bound_outpoints_for_address("bc1qalice")
        .await
        .unwrap();
    assert_eq!(believed, vec![(txid(0x11), 0), (txid(0x11), 2)]);

    // The whole point: a binding stays attributable after it is spent, because the
    // funding transaction does not change.
    let mut spend = batch(101);
    spend.spends.push(CellSpend {
        ckb_tx_hash: hash(1),
        output_index: 0,
        consumed_block_number: 101,
        consumed_block_hash: hash(101),
        consumed_tx_hash: hash(2),
        consumed_tx_index: 0,
        consumed_input_index: 0,
    });
    store.apply_batch(&spend).await.unwrap();

    let row = store
        .get_observation(&txid(0x11), 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.address.as_deref(), Some("bc1qalice"));
}

/// Labelling says nothing about whether an outpoint is spent, so it must not disturb
/// the observation or make a stale one look fresh.
#[tokio::test]
async fn labelling_isolated_from_status() {
    let Some(store) = store_for("labelling_isolation").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    b.cells.push(rgbpp_cell(1, 0, 0x33, 0, 100));
    store.apply_batch(&b).await.unwrap();

    let spender = BtcTxid::from_display_bytes([0x99; 32]);
    store
        .upsert_observation(
            &txid(0x33),
            0,
            OutpointSpendStatus::SpentConfirmed {
                spender,
                height: 800_000,
            },
            None,
            "esplora",
        )
        .await
        .unwrap();
    let before = store
        .get_observation(&txid(0x33), 0)
        .await
        .unwrap()
        .unwrap();

    store
        .record_binding_addresses(&txid(0x33), &[(0, "bc1qbob".to_string())])
        .await
        .unwrap();

    let after = store
        .get_observation(&txid(0x33), 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.address.as_deref(), Some("bc1qbob"));
    assert_eq!(
        after.spend_status().unwrap(),
        OutpointSpendStatus::SpentConfirmed {
            spender,
            height: 800_000
        }
    );
    assert_eq!(after.observed_at, before.observed_at, "freshness untouched");
    assert_eq!(
        after.source, "esplora",
        "the observation source is not overwritten"
    );
}

/// The worker walks funding transactions, not bindings, so one request fills every
/// binding that transaction created.
#[tokio::test]
async fn backfill_work_list() {
    let Some(store) = store_for("backfill_worklist").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    b.cells.push(rgbpp_cell(1, 0, 0x11, 0, 100));
    b.cells.push(rgbpp_cell(1, 1, 0x11, 1, 100)); // same funding tx
    b.cells.push(rgbpp_cell(1, 2, 0x22, 0, 100));
    b.cells.push(rgbpp_cell(1, 3, 0x33, 0, 100));
    store.apply_batch(&b).await.unwrap();

    let pending = store.funding_txids_missing_address(None, 10).await.unwrap();
    assert_eq!(
        pending,
        vec![txid(0x11), txid(0x22), txid(0x33)],
        "four bindings, three requests"
    );

    // The cursor lets a pass step past a transaction that cannot be resolved.
    let after_first = store
        .funding_txids_missing_address(Some(&txid(0x11)), 10)
        .await
        .unwrap();
    assert_eq!(after_first, vec![txid(0x22), txid(0x33)]);

    // Resolved transactions drop out on their own, which is what makes the in-memory
    // cursor safe to lose on restart.
    store
        .record_binding_addresses(&txid(0x11), &[(0, "a".into()), (1, "a".into())])
        .await
        .unwrap();
    let pending = store.funding_txids_missing_address(None, 10).await.unwrap();
    assert_eq!(pending, vec![txid(0x22), txid(0x33)]);
    assert_eq!(store.bindings_missing_address().await.unwrap(), 2);
}

#[tokio::test]
async fn balances_on_read() {
    let Some(store) = store_for("balances").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    for (index, btc_byte, vout) in [(0i32, 0x11u8, 0i32), (1, 0x11, 1), (2, 0x22, 0)] {
        let mut cell = rgbpp_cell(1, index, btc_byte, vout, 100);
        cell.udt_amount = Some(BigDecimal::from(1_000));
        b.cells.push(cell);
    }
    store.apply_batch(&b).await.unwrap();

    let txids = vec![txid(0x11), txid(0x11), txid(0x22)];
    let vouts = vec![0, 1, 0];
    let balances = store
        .asset_balances_for_outpoints(&txids, &vouts, false)
        .await
        .unwrap();
    assert_eq!(balances.len(), 1, "one asset");
    assert_eq!(balances[0].cell_count, 3);
    assert_eq!(
        balances[0].total_amount.as_ref().unwrap().to_string(),
        "3000"
    );
    assert_eq!(
        balances[0].total_capacity.as_ref().unwrap().to_string(),
        (3 * 100 * 100_000_000i64).to_string()
    );

    // One binding moves on Bitcoin. The conservative view drops it; the pending view keeps it.
    store
        .upsert_observation(
            &txid(0x22),
            0,
            OutpointSpendStatus::SpentUnconfirmed {
                spender: BtcTxid::from_display_bytes([0x99; 32]),
            },
            None,
            "test",
        )
        .await
        .unwrap();

    let conservative = store
        .asset_balances_for_outpoints(&txids, &vouts, false)
        .await
        .unwrap();
    assert_eq!(conservative[0].cell_count, 2);
    assert_eq!(
        conservative[0].total_amount.as_ref().unwrap().to_string(),
        "2000"
    );

    let optimistic = store
        .asset_balances_for_outpoints(&txids, &vouts, true)
        .await
        .unwrap();
    assert_eq!(optimistic[0].cell_count, 3);
}

/// A holder is an owning address, not a seal: two seals at one address are one holder.
/// Spent cells, BTC time lock cells and unresolved bindings are not holders, and the
/// last are reported so the count can be read as a lower bound.
#[tokio::test]
async fn asset_holders() {
    let Some(store) = store_for("asset_holders").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    b.cells.push(rgbpp_cell(1, 0, 0x11, 0, 100)); // alice
    b.cells.push(rgbpp_cell(1, 1, 0x11, 1, 100)); // alice again
    b.cells.push(rgbpp_cell(1, 2, 0x22, 0, 100)); // bob
    b.cells.push(rgbpp_cell(1, 3, 0x33, 0, 100)); // not resolved yet
    b.cells.push(rgbpp_cell(1, 4, 0x44, 0, 100)); // carol, spent below
    let mut in_transit = rgbpp_cell(1, 5, 0x66, 0, 100);
    in_transit.lock_kind = LockKind::BtcTime;
    in_transit.btc_vout = None;
    in_transit.btc_time_after = Some(6);
    b.cells.push(in_transit);
    let mut other = rgbpp_cell(2, 0, 0x55, 0, 100); // alice, a different asset
    other.type_hash = Some(hash(0xbb));
    b.cells.push(other);
    store.apply_batch(&b).await.unwrap();

    for (funding, vout, address) in [
        (0x11, 0, "alice"),
        (0x11, 1, "alice"),
        (0x22, 0, "bob"),
        (0x44, 0, "carol"),
        (0x55, 0, "alice"),
    ] {
        store
            .record_binding_addresses(&txid(funding), &[(vout, address.to_string())])
            .await
            .unwrap();
    }

    let mut spend = batch(101);
    spend.spends.push(CellSpend {
        ckb_tx_hash: hash(1),
        output_index: 4,
        consumed_block_number: 101,
        consumed_block_hash: hash(101),
        consumed_tx_hash: hash(3),
        consumed_tx_index: 0,
        consumed_input_index: 0,
    });
    store.apply_batch(&spend).await.unwrap();

    let kinds = vec!["xudt".to_string()];
    let listed = store.list_assets(&kinds, 10, 0).await.unwrap();
    let a = listed.iter().find(|r| r.type_hash == hash(0xaa)).unwrap();
    assert_eq!(a.holder_count, 2, "alice and bob");
    assert_eq!(a.unlabelled_seal_count, 1);
    assert_eq!(a.live_seal_count, 5, "four RGB++ seals and the time lock");
    let b = listed.iter().find(|r| r.type_hash == hash(0xbb)).unwrap();
    assert_eq!((b.holder_count, b.unlabelled_seal_count), (1, 0));

    // Paging still applies before holders are counted.
    assert_eq!(store.list_assets(&kinds, 1, 0).await.unwrap().len(), 1);

    let by_hash = store
        .assets_by_type_hashes(&[hash(0xbb), hash(0xcc)])
        .await
        .unwrap();
    assert_eq!(by_hash.len(), 1, "an unseen hash is absent");
    assert_eq!(by_hash[0].type_hash, hash(0xbb));
    assert_eq!(by_hash[0].holder_count, 1);
}

#[tokio::test]
async fn transition_commitment_status() {
    let Some(store) = store_for("transitions").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let mut b = batch(100);
    b.transitions.push(NewTransition {
        ckb_tx_hash: hash(1),
        block_number: 100,
        block_hash: hash(100),
        tx_index: 0,
        block_timestamp: Some(Utc::now()),
        kind: TransitionKind::Transfer,
        btc_txid: Some(txid(0x55)),
        input_cell_count: 1,
        output_cell_count: 1,
        expected_commitment: Some(vec![0xab; 32]),
    });
    store.apply_batch(&b).await.unwrap();

    assert_eq!(store.unchecked_transitions(10).await.unwrap().len(), 1);
    store
        .set_commitment_result(&hash(1), Some(&[0xab; 32]), CommitmentStatus::Match)
        .await
        .unwrap();
    assert!(store.unchecked_transitions(10).await.unwrap().is_empty());

    let row = store.transition_by_ckb_tx(&hash(1)).await.unwrap().unwrap();
    assert_eq!(row.commitment_status, "match");
    assert_eq!(
        store
            .transitions_by_btc_txid(&txid(0x55))
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(store.recent_transitions(10).await.unwrap().len(), 1);

    let batch = store
        .transitions_by_ckb_txs(&[hash(9), hash(1), hash(1)])
        .await
        .unwrap();
    assert_eq!(batch.len(), 1, "misses are absent, repeats collapse");
}

/// Activity is the join `address -> bindings -> cells -> transitions`. The half that
/// matters most is the outgoing one: a transfer shows up because the address *lost* a
/// cell, and that cell's binding is spent by then.
#[tokio::test]
async fn activity_both_sides() {
    let Some(store) = store_for("activity").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    // Block 100: Alice receives a cell bound to 0x11:0.
    let mut b = batch(100);
    b.cells.push(rgbpp_cell(1, 0, 0x11, 0, 100));
    b.transitions.push(NewTransition {
        ckb_tx_hash: hash(1),
        block_number: 100,
        block_hash: hash(100),
        tx_index: 0,
        block_timestamp: Some(Utc::now()),
        kind: TransitionKind::Issuance,
        btc_txid: Some(txid(0x11)),
        input_cell_count: 0,
        output_cell_count: 1,
        expected_commitment: None,
    });
    store.apply_batch(&b).await.unwrap();

    // Block 101: she spends it. The new cell belongs to someone else.
    let mut b = batch(101);
    b.cells.push(rgbpp_cell(2, 0, 0x22, 0, 101));
    b.spends.push(CellSpend {
        ckb_tx_hash: hash(1),
        output_index: 0,
        consumed_block_number: 101,
        consumed_block_hash: hash(101),
        consumed_tx_hash: hash(2),
        consumed_tx_index: 3,
        consumed_input_index: 0,
    });
    b.transitions.push(NewTransition {
        ckb_tx_hash: hash(2),
        block_number: 101,
        block_hash: hash(101),
        tx_index: 3,
        block_timestamp: Some(Utc::now()),
        kind: TransitionKind::Transfer,
        btc_txid: Some(txid(0x22)),
        input_cell_count: 1,
        output_cell_count: 1,
        expected_commitment: None,
    });
    store.apply_batch(&b).await.unwrap();

    // Ownership from the funding transaction. Note 0x11:0 is already spent by now --
    // an address's live UTXO listing could never have labelled it.
    store
        .record_binding_addresses(&txid(0x11), &[(0, "bc1qalice".into())])
        .await
        .unwrap();
    store
        .record_binding_addresses(&txid(0x22), &[(0, "bc1qbob".into())])
        .await
        .unwrap();

    let alice = store.address_activity("bc1qalice", None, 10).await.unwrap();
    assert_eq!(alice.len(), 2, "the receive and the send");
    assert_eq!(alice[0].block_number, 101, "newest first");
    assert_eq!(alice[0].tx_index, 3);
    assert_eq!(alice[1].block_number, 100);

    let hashes: Vec<Vec<u8>> = alice.iter().map(|r| r.ckb_tx_hash.clone()).collect();
    let cells = store
        .address_activity_cells("bc1qalice", &hashes)
        .await
        .unwrap();
    assert_eq!(cells.len(), 2);

    let sent: Vec<_> = cells.iter().filter(|c| c.role == "sent").collect();
    assert_eq!(sent.len(), 1, "the outgoing half is the point");
    assert_eq!(sent[0].tx_hash, hash(2));
    assert_eq!(sent[0].cell_tx_hash, hash(1));

    let received: Vec<_> = cells.iter().filter(|c| c.role == "received").collect();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].tx_hash, hash(1));

    // Bob sees only his side.
    let bob = store.address_activity("bc1qbob", None, 10).await.unwrap();
    assert_eq!(bob.len(), 1);
    assert_eq!(bob[0].block_number, 101);

    // An address nobody has labelled has no history rather than everyone's.
    assert!(store
        .address_activity("bc1qnobody", None, 10)
        .await
        .unwrap()
        .is_empty());
}

/// Keyset pagination, because an offset drifts as the scanner appends and would
/// silently repeat or skip entries mid-scroll.
#[tokio::test]
async fn activity_keyset_paging() {
    let Some(store) = store_for("activity_paging").await else {
        return;
    };
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    // Three transitions in one block: a block number alone cannot separate them.
    let mut b = batch(100);
    for (i, tx_index) in [(1u8, 0i32), (2, 1), (3, 2)] {
        b.cells.push(rgbpp_cell(i, 0, 0x11, i as i32, 100));
        b.transitions.push(NewTransition {
            ckb_tx_hash: hash(i),
            block_number: 100,
            block_hash: hash(100),
            tx_index,
            block_timestamp: None,
            kind: TransitionKind::Issuance,
            btc_txid: Some(txid(0x11)),
            input_cell_count: 0,
            output_cell_count: 1,
            expected_commitment: None,
        });
    }
    store.apply_batch(&b).await.unwrap();
    store
        .record_binding_addresses(
            &txid(0x11),
            &[
                (1, "bc1qalice".into()),
                (2, "bc1qalice".into()),
                (3, "bc1qalice".into()),
            ],
        )
        .await
        .unwrap();

    let page1 = store.address_activity("bc1qalice", None, 2).await.unwrap();
    assert_eq!(page1.len(), 2);
    assert_eq!(page1[0].tx_index, 2);
    assert_eq!(page1[1].tx_index, 1);

    let page2 = store
        .address_activity("bc1qalice", Some(&page1[1].cursor()), 2)
        .await
        .unwrap();
    assert_eq!(
        page2.len(),
        1,
        "no repeats, no gaps across a block boundary"
    );
    assert_eq!(page2[0].tx_index, 0);

    // A malformed cursor falls back to the first page rather than erroring out.
    let fallback = store
        .address_activity("bc1qalice", Some("not-a-cursor"), 10)
        .await
        .unwrap();
    assert_eq!(fallback.len(), 3);
}

#[tokio::test]
async fn sweep_runs() {
    let Some(store) = store_for("sweeps").await else {
        return;
    };
    assert!(store.last_completed_sweep().await.unwrap().is_none());

    let id = store.start_sweep_run().await.unwrap();
    assert!(
        store.last_completed_sweep().await.unwrap().is_none(),
        "a sweep still running has not looked at everything yet"
    );
    store.finish_sweep_run(id, 42, 3, 1, None).await.unwrap();

    let (run_id, _started, finished, checked, anomalies, status) =
        store.last_sweep_run().await.unwrap().unwrap();
    assert_eq!(run_id, id);
    assert!(finished.is_some());
    assert_eq!(checked, 42);
    assert_eq!(anomalies, 1);
    assert_eq!(status, "completed");

    // Neither a failed sweep nor one in progress moves "last completed".
    let failed = store.start_sweep_run().await.unwrap();
    store
        .finish_sweep_run(failed, 7, 0, 0, Some("boom"))
        .await
        .unwrap();
    store.start_sweep_run().await.unwrap();
    let (completed_at, flagged) = store.last_completed_sweep().await.unwrap().unwrap();
    assert_eq!(Some(completed_at), finished);
    assert_eq!(flagged, 1);
}

#[tokio::test]
async fn header_activity_and_prune() {
    let Some(store) = store_for("headers").await else {
        return;
    };

    store.upsert_block(&block_record(100)).await.unwrap();
    // A checkpoint write for the same height must not clear the activity flag.
    let mut checkpoint = block_record(100);
    checkpoint.has_rgbpp_activity = false;
    store.upsert_block(&checkpoint).await.unwrap();
    assert!(
        store
            .get_block(100)
            .await
            .unwrap()
            .unwrap()
            .has_rgbpp_activity
    );

    for number in [101, 102, 103] {
        store.upsert_block(&block_record(number)).await.unwrap();
    }
    let descending = store.blocks_descending_from(102, 10).await.unwrap();
    assert_eq!(
        descending.iter().map(|b| b.number).collect::<Vec<_>>(),
        vec![102, 101, 100]
    );

    assert_eq!(store.prune_blocks_below(102).await.unwrap(), 2);
    assert!(store.get_block(100).await.unwrap().is_none());
    assert!(store.get_block(103).await.unwrap().is_some());
}

fn at(s: &str) -> chrono::DateTime<Utc> {
    chrono::DateTime::parse_from_rfc3339(s)
        .unwrap()
        .with_timezone(&Utc)
}

/// Five transitions across two weeks and a month boundary:
///
/// | when (UTC)        | tx | kind        | consumes        | creates                          |
/// |-------------------|----|-------------|-----------------|----------------------------------|
/// | Mon 03-02 10:00   | 1  | issuance    |                 | X for alice                      |
/// | Mon 03-02 15:00   | 2  | transfer    | alice's X       | X for bob                        |
/// | Wed 03-04 09:00   | 3  | transfer    | bob's X         | X for alice, Y for nobody known  |
/// | Tue 03-10 00:30   | 4  | leap_to_ckb | alice's X       | X under a BTC time lock          |
/// | Wed 04-01 00:00   | 5  | transfer    | the unowned Y   | Y for carol                      |
async fn seed_activity(store: &Store) {
    store.init_stream(CKB_STREAM, 100).await.unwrap();

    let spore = |mut cell: NewCell| {
        cell.type_hash = Some(hash(0xbb));
        cell.asset_kind = AssetKind::Spore;
        cell.udt_amount = None;
        cell
    };
    let mut time_locked = rgbpp_cell(4, 0, 0x66, 0, 103);
    time_locked.lock_kind = LockKind::BtcTime;
    time_locked.btc_vout = None;
    time_locked.btc_time_after = Some(6);

    // (block, time, ckb tx, kind, created cells, consumed (ckb tx, output index))
    let rounds = vec![
        (
            100,
            "2026-03-02T10:00:00Z",
            1,
            TransitionKind::Issuance,
            vec![rgbpp_cell(1, 0, 0x11, 0, 100)],
            None::<(u8, i32)>,
        ),
        (
            101,
            "2026-03-02T15:00:00Z",
            2,
            TransitionKind::Transfer,
            vec![rgbpp_cell(2, 0, 0x12, 0, 101)],
            Some((1, 0)),
        ),
        (
            102,
            "2026-03-04T09:00:00Z",
            3,
            TransitionKind::Transfer,
            vec![
                rgbpp_cell(3, 0, 0x13, 0, 102),
                spore(rgbpp_cell(3, 1, 0x13, 1, 102)),
            ],
            Some((2, 0)),
        ),
        (
            103,
            "2026-03-10T00:30:00Z",
            4,
            TransitionKind::LeapToCkb,
            vec![time_locked],
            Some((3, 0)),
        ),
        (
            104,
            "2026-04-01T00:00:00Z",
            5,
            TransitionKind::Transfer,
            vec![spore(rgbpp_cell(5, 0, 0x14, 0, 104))],
            Some((3, 1)),
        ),
    ];

    for (block, time, tx, kind, cells, consumed) in rounds {
        let mut b = batch(block);
        b.blocks[0].timestamp = at(time);
        b.transitions.push(NewTransition {
            ckb_tx_hash: hash(tx),
            block_number: block,
            block_hash: hash(block as u8),
            tx_index: 0,
            block_timestamp: Some(at(time)),
            kind,
            btc_txid: None,
            input_cell_count: consumed.is_some() as i32,
            output_cell_count: cells.len() as i32,
            expected_commitment: None,
        });
        b.cells = cells;
        if let Some((created_by, output_index)) = consumed {
            b.spends.push(CellSpend {
                ckb_tx_hash: hash(created_by),
                output_index,
                consumed_block_number: block,
                consumed_block_hash: hash(block as u8),
                consumed_tx_hash: hash(tx),
                consumed_tx_index: 0,
                consumed_input_index: 0,
            });
        }
        store.apply_batch(&b).await.unwrap();
    }

    // 0x13:1, the Y cell tx 3 created, is deliberately left without an owner.
    for (funding, address) in [
        (0x11, "alice"),
        (0x12, "bob"),
        (0x13, "alice"),
        (0x14, "carol"),
    ] {
        store
            .record_binding_addresses(&txid(funding), &[(0, address.to_string())])
            .await
            .unwrap();
    }
}

fn activity_query(from: &str, to: &str, interval: StatsInterval) -> ActivityStatsQuery {
    ActivityStatsQuery {
        from: at(from),
        to: at(to),
        interval,
        group_by: vec![],
        kind: None,
        asset_kind: None,
        type_hash: None,
    }
}

/// `(bucket start, transactions, active addresses, unlabelled bindings)`.
fn buckets(rows: &[ActivityStatsRow]) -> Vec<(String, i64, i64, i64)> {
    rows.iter()
        .map(|r| {
            (
                r.bucket_start.format("%m-%d %H:%M").to_string(),
                r.transactions,
                r.active_addresses,
                r.unlabelled_bindings,
            )
        })
        .collect()
}

fn bucket(start: &str, transactions: i64, active: i64, unlabelled: i64) -> (String, i64, i64, i64) {
    (start.to_string(), transactions, active, unlabelled)
}

/// The reason the bucket width is a parameter rather than something a client sums
/// up: alice and bob are each active on two days of the same week, and a week has
/// two active addresses, not four.
#[tokio::test]
async fn activity_buckets_are_counted_not_summed() {
    let Some(store) = store_for("activity_buckets").await else {
        return;
    };
    seed_activity(&store).await;
    let (from, to) = ("2026-03-01T00:00:00Z", "2026-04-02T00:00:00Z");

    let days = store
        .activity_stats(&activity_query(from, to, StatsInterval::Day))
        .await
        .unwrap();
    assert_eq!(
        buckets(&days),
        vec![
            bucket("03-02 00:00", 2, 2, 0),
            // Sender and receiver both count; the Y cell has no known owner.
            bucket("03-04 00:00", 1, 2, 1),
            // A BTC time lock cell has no Bitcoin owner: neither active nor unlabelled.
            bucket("03-10 00:00", 1, 1, 0),
            bucket("04-01 00:00", 1, 1, 1),
        ],
        "days with no transitions are absent"
    );
    assert_eq!(days[0].bucket_end, at("2026-03-03T00:00:00Z"));

    let weeks = store
        .activity_stats(&activity_query(from, to, StatsInterval::Week))
        .await
        .unwrap();
    assert_eq!(
        buckets(&weeks),
        vec![
            bucket("03-02 00:00", 3, 2, 1),
            bucket("03-09 00:00", 1, 1, 0),
            // A week starts on Monday, wherever the month boundary falls.
            bucket("03-30 00:00", 1, 1, 1),
        ]
    );
    assert_eq!(weeks[2].bucket_end, at("2026-04-06T00:00:00Z"));

    let months = store
        .activity_stats(&activity_query(from, to, StatsInterval::Month))
        .await
        .unwrap();
    assert_eq!(
        buckets(&months),
        vec![
            bucket("03-01 00:00", 4, 2, 1),
            bucket("04-01 00:00", 1, 1, 1)
        ],
        "a transition at exactly midnight belongs to the month it opens"
    );
    assert_eq!(months[0].bucket_end, at("2026-04-01T00:00:00Z"));
    assert_eq!(months[1].bucket_end, at("2026-05-01T00:00:00Z"));

    let hours = store
        .activity_stats(&activity_query(
            "2026-03-02T00:00:00Z",
            "2026-03-03T00:00:00Z",
            StatsInterval::Hour,
        ))
        .await
        .unwrap();
    assert_eq!(
        buckets(&hours),
        vec![
            bucket("03-02 10:00", 1, 1, 0),
            bucket("03-02 15:00", 1, 2, 0)
        ]
    );

    // One bucket for the whole range: it is the range. The unowned binding is
    // touched twice — created, then consumed — and is still one binding.
    let whole = store
        .activity_stats(&activity_query(from, to, StatsInterval::All))
        .await
        .unwrap();
    assert_eq!(buckets(&whole), vec![bucket("03-01 00:00", 5, 3, 1)]);
    assert_eq!(whole[0].bucket_end, at(to));

    // `to` is exclusive, and an empty range is an empty series.
    let march = store
        .activity_stats(&activity_query(
            from,
            "2026-04-01T00:00:00Z",
            StatsInterval::All,
        ))
        .await
        .unwrap();
    assert_eq!(buckets(&march), vec![bucket("03-01 00:00", 4, 2, 1)]);
    assert!(store
        .activity_stats(&activity_query(
            "2025-01-01T00:00:00Z",
            "2025-02-01T00:00:00Z",
            StatsInterval::Day,
        ))
        .await
        .unwrap()
        .is_empty());

    // The newest block is where the index stands.
    assert_eq!(
        store.indexed_to_timestamp().await.unwrap(),
        Some(at("2026-04-01T00:00:00Z"))
    );
}

#[tokio::test]
async fn activity_dimensions_and_filters() {
    let Some(store) = store_for("activity_dimensions").await else {
        return;
    };
    assert_eq!(store.indexed_to_timestamp().await.unwrap(), None);
    seed_activity(&store).await;

    let whole = |group_by: Vec<ActivityDimension>| {
        let mut query = activity_query(
            "2026-03-01T00:00:00Z",
            "2026-04-02T00:00:00Z",
            StatsInterval::All,
        );
        query.group_by = group_by;
        query
    };

    // Ungrouped, every dimension is null.
    let rows = store.activity_stats(&whole(vec![])).await.unwrap();
    assert_eq!(
        (&rows[0].kind, &rows[0].asset_kind, &rows[0].type_hash),
        (&None, &None, &None)
    );

    let by_kind: Vec<(Option<String>, i64, i64)> = store
        .activity_stats(&whole(vec![ActivityDimension::Kind]))
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.kind, r.transactions, r.active_addresses))
        .collect();
    assert_eq!(
        by_kind,
        vec![
            (Some("issuance".to_string()), 1, 1),
            (Some("leap_to_ckb".to_string()), 1, 1),
            (Some("transfer".to_string()), 3, 3),
        ]
    );

    // Tx 3 moved both assets, so it is counted under each: 4 + 2 is more than the
    // 5 transitions there are.
    let by_asset: Vec<(Option<Vec<u8>>, i64, i64, i64)> = store
        .activity_stats(&whole(vec![ActivityDimension::TypeHash]))
        .await
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r.type_hash,
                r.transactions,
                r.active_addresses,
                r.unlabelled_bindings,
            )
        })
        .collect();
    assert_eq!(
        by_asset,
        vec![(Some(hash(0xaa)), 4, 2, 0), (Some(hash(0xbb)), 2, 1, 1),]
    );

    // Two dimensions at once, ordered by the first and then the second.
    let by_both: Vec<(String, String, i64)> = store
        .activity_stats(&whole(vec![
            ActivityDimension::Kind,
            ActivityDimension::AssetKind,
        ]))
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.kind.unwrap(), r.asset_kind.unwrap(), r.transactions))
        .collect();
    assert_eq!(
        by_both,
        vec![
            ("issuance".to_string(), "xudt".to_string(), 1),
            ("leap_to_ckb".to_string(), "xudt".to_string(), 1),
            ("transfer".to_string(), "spore".to_string(), 2),
            ("transfer".to_string(), "xudt".to_string(), 2),
        ]
    );

    // Filters narrow the transitions, and with them the addresses.
    let mut transfers = whole(vec![]);
    transfers.kind = Some("transfer".to_string());
    let rows = store.activity_stats(&transfers).await.unwrap();
    assert_eq!((rows[0].transactions, rows[0].active_addresses), (3, 3));

    let mut spores = whole(vec![]);
    spores.asset_kind = Some("spore".to_string());
    let rows = store.activity_stats(&spores).await.unwrap();
    assert_eq!(
        (
            rows[0].transactions,
            rows[0].active_addresses,
            rows[0].unlabelled_bindings
        ),
        (2, 1, 1),
        "only carol is known to have held a spore"
    );

    let mut one_asset = whole(vec![ActivityDimension::Kind]);
    one_asset.type_hash = Some(hash(0xbb));
    let rows = store.activity_stats(&one_asset).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].kind.as_deref(), Some("transfer"));
    assert_eq!(rows[0].transactions, 2);
}
