//! Commitment cross-checking.
//!
//! A mismatch records an anomaly; it never drops an indexed fact. See
//! `docs/commitments.md`.

use std::sync::Arc;

use rgbpp_store::anomalies::dedup_key;
use rgbpp_store::models::CommitmentStatus;
use rgbpp_store::Store;
use rgbpp_types::bitcoin::BtcTxid;
use rgbpp_types::config::Config;
use rgbpp_types::state::{AnomalyKind, TransitionKind};
use serde::Serialize;
use tracing::{info, warn};

use crate::error::Result;
use crate::reconcile::Reconciler;
use crate::shutdown::Shutdown;

pub struct CommitmentVerifier {
    store: Store,
    reconciler: Reconciler,
    config: Arc<Config>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct VerifyReport {
    pub checked: u64,
    pub matched: u64,
    pub mismatched: u64,
    pub btc_unknown: u64,
    pub missing_commitment: u64,
    pub not_applicable: u64,
}

impl CommitmentVerifier {
    pub fn new(store: Store, reconciler: Reconciler, config: Arc<Config>) -> Self {
        CommitmentVerifier {
            store,
            reconciler,
            config,
        }
    }

    pub async fn run(self, mut shutdown: Shutdown) {
        loop {
            match self.verify_once().await {
                Ok(report) if report.checked > 0 => info!(
                    checked = report.checked,
                    matched = report.matched,
                    mismatched = report.mismatched,
                    missing = report.missing_commitment,
                    btc_unknown = report.btc_unknown,
                    skipped = report.not_applicable,
                    "commitments"
                ),
                Ok(_) => {}
                Err(e) => warn!(error = %e, "commitment verification failed"),
            }
            if shutdown.sleep(self.config.verify.interval()).await {
                return;
            }
        }
    }

    pub async fn verify_once(&self) -> Result<VerifyReport> {
        let transitions = self
            .store
            .unchecked_transitions(self.config.verify.batch_size)
            .await?;
        let mut report = VerifyReport::default();

        for transition in transitions {
            let Some(btc_txid) = transition.btc_txid.as_deref() else {
                continue;
            };

            // Issuance (and leaping from CKB to Bitcoin) binds cells to a Bitcoin UTXO
            // that already existed. The transaction that created that UTXO knows
            // nothing about RGB++ and commits to nothing, so comparing against it
            // would manufacture a mismatch on every mint.
            if transition.kind == TransitionKind::Issuance.as_str() {
                self.store
                    .set_commitment_result(
                        &transition.ckb_tx_hash,
                        None,
                        CommitmentStatus::NotApplicable,
                    )
                    .await?;
                report.not_applicable += 1;
                report.checked += 1;
                continue;
            }

            let txid = BtcTxid::from_display_slice(btc_txid)?;

            let Some(btc_tx) = self.reconciler.refresh_btc_tx(&txid).await? else {
                self.store
                    .set_commitment_result(
                        &transition.ckb_tx_hash,
                        None,
                        CommitmentStatus::BtcUnknown,
                    )
                    .await?;
                self.record(
                    AnomalyKind::UnknownBtcTx,
                    &transition.ckb_tx_hash,
                    Some(btc_txid),
                    serde_json::json!({ "btc_txid": txid.to_hex() }),
                )
                .await?;
                report.btc_unknown += 1;
                report.checked += 1;
                continue;
            };

            let observed = btc_tx.commitment();
            let status = match (transition.expected_commitment.as_deref(), observed) {
                (expected, None) => {
                    report.missing_commitment += 1;
                    if commitment_is_mandatory(&transition.kind) {
                        warn!(
                            ckb_tx = %hex::encode(&transition.ckb_tx_hash),
                            btc_tx = %txid,
                            kind = %transition.kind,
                            "bitcoin transaction publishes no commitment"
                        );
                        self.record(
                            AnomalyKind::MissingCommitment,
                            &transition.ckb_tx_hash,
                            Some(btc_txid),
                            serde_json::json!({
                                "expected": expected.map(hex::encode),
                                "btc_txid": txid.to_hex(),
                                "transition_kind": transition.kind,
                            }),
                        )
                        .await?;
                    }
                    CommitmentStatus::Missing
                }
                (Some(expected), Some(observed)) if expected == observed => {
                    report.matched += 1;
                    CommitmentStatus::Match
                }
                (Some(expected), Some(observed)) => {
                    report.mismatched += 1;
                    warn!(
                        ckb_tx = %hex::encode(&transition.ckb_tx_hash),
                        btc_tx = %txid,
                        expected = %hex::encode(expected),
                        observed = %hex::encode(observed),
                        "commitment mismatch"
                    );
                    self.record(
                        AnomalyKind::CommitmentMismatch,
                        &transition.ckb_tx_hash,
                        Some(btc_txid),
                        serde_json::json!({
                            "expected": hex::encode(expected),
                            "observed": hex::encode(observed),
                            "btc_txid": txid.to_hex(),
                        }),
                    )
                    .await?;
                    CommitmentStatus::Mismatch
                }
                (None, Some(_)) => CommitmentStatus::Unchecked,
            };

            self.store
                .set_commitment_result(
                    &transition.ckb_tx_hash,
                    observed.as_ref().map(|c| &c[..]),
                    status,
                )
                .await?;
            report.checked += 1;
        }

        Ok(report)
    }

    /// Record a finding against a CKB transition. These are never resolved by the
    /// indexer: a transition is verified once, and nothing later can make two
    /// commitments agree.
    async fn record(
        &self,
        kind: AnomalyKind,
        ckb_tx_hash: &[u8],
        btc_txid: Option<&[u8]>,
        detail: serde_json::Value,
    ) -> Result<()> {
        self.store
            .record_anomaly(
                kind,
                &dedup_key(kind, &hex::encode(ckb_tx_hash)),
                btc_txid,
                None,
                Some(ckb_tx_hash),
                None,
                detail,
            )
            .await?;
        Ok(())
    }
}

/// Whether a transition of this kind cannot exist without a Bitcoin commitment.
///
/// Consuming an RGB++ lock cell requires the spending Bitcoin transaction to commit
/// to the CKB transaction, so a transfer or a leap whose Bitcoin transaction carries
/// no commitment contradicts what the lock script already enforced — worth a human.
///
/// A BTC time unlock is different: the time lock checks confirmations, not a
/// commitment. When such a transaction also creates RGB++ cells, the Bitcoin txid
/// read from them is a pre-existing UTXO's, exactly as in issuance, and its having
/// no commitment is expected. That case keeps the `missing` label and raises
/// nothing.
fn commitment_is_mandatory(kind: &str) -> bool {
    matches!(
        TransitionKind::from_str_opt(kind),
        Some(TransitionKind::Transfer | TransitionKind::LeapToCkb | TransitionKind::Exit)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_rgbpp_spends_require_a_commitment() {
        for kind in [
            TransitionKind::Transfer,
            TransitionKind::LeapToCkb,
            TransitionKind::Exit,
        ] {
            assert!(commitment_is_mandatory(kind.as_str()), "{kind:?}");
        }
        for kind in [TransitionKind::Issuance, TransitionKind::BtcTimeUnlock] {
            assert!(!commitment_is_mandatory(kind.as_str()), "{kind:?}");
        }
        assert!(!commitment_is_mandatory("something-new"));
    }
}
