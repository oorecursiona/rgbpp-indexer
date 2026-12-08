//! Refusing a data source that is on the wrong chain.
//!
//! RGB++ locks are deployed per Bitcoin network, so an indexer is only correct when
//! its data source serves the network its locks were deployed for. Nothing else
//! enforces that pairing. A testnet3 Esplora asked about a testnet4 outpoint does
//! not fail — it answers "not spent" — so a stale `BTC_BASE_URL` yields an index in
//! which every binding is live forever.
//!
//! The check is the one thing the networks cannot share: block 0.

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use rgbpp_types::bitcoin::{BtcBlockHash, BtcNetwork, BtcOutPoint, BtcTxid};
use rgbpp_types::state::OutpointSpendStatus;

use crate::error::{BtcError, Result};
use crate::source::{BtcDataSource, BtcTip, BtcTxInfo, BtcUtxo};

/// A data source that answers nothing until its chain has been identified.
///
/// Verification happens on first use rather than only at startup, so a source that
/// was unreachable when the process started is still checked before any of its
/// answers are used. Once a verdict is in, it is kept: a match costs one atomic load
/// per call from then on, and a mismatch fails every call without another request.
#[derive(Debug)]
pub struct NetworkGuard {
    inner: Arc<dyn BtcDataSource>,
    network: BtcNetwork,
    verdict: OnceLock<Verdict>,
}

#[derive(Clone, Copy, Debug)]
enum Verdict {
    Match,
    Mismatch(BtcBlockHash),
}

impl NetworkGuard {
    pub fn new(inner: Arc<dyn BtcDataSource>, network: BtcNetwork) -> Self {
        NetworkGuard {
            inner,
            network,
            verdict: OnceLock::new(),
        }
    }

    pub fn network(&self) -> BtcNetwork {
        self.network
    }

    /// Check the source's block 0 against the network's genesis block.
    ///
    /// A failure to get an answer is returned without being remembered, so the next
    /// call asks again. Callers racing through here before the first verdict each
    /// make their own request; that is a handful of duplicates once, in exchange
    /// for not queueing every caller behind one slow request during an outage.
    pub async fn verify(&self) -> Result<()> {
        let verdict = match self.verdict.get() {
            Some(verdict) => *verdict,
            None => {
                let Some(actual) = self.inner.block_hash_at(0).await? else {
                    return Err(BtcError::NetworkUnverifiable {
                        source_name: self.inner.name(),
                    });
                };
                let verdict = if actual == self.network.genesis_hash() {
                    Verdict::Match
                } else {
                    Verdict::Mismatch(actual)
                };
                *self.verdict.get_or_init(|| verdict)
            }
        };

        match verdict {
            Verdict::Match => Ok(()),
            Verdict::Mismatch(actual) => Err(BtcError::WrongNetwork {
                expected: self.network,
                actual,
            }),
        }
    }
}

#[async_trait]
impl BtcDataSource for NetworkGuard {
    /// The wrapped source's name: observations record who answered, and the guard
    /// answers nothing itself.
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    async fn tip(&self) -> Result<BtcTip> {
        self.verify().await?;
        self.inner.tip().await
    }

    async fn block_hash_at(&self, height: u32) -> Result<Option<BtcBlockHash>> {
        self.verify().await?;
        self.inner.block_hash_at(height).await
    }

    async fn transaction(&self, txid: &BtcTxid) -> Result<Option<BtcTxInfo>> {
        self.verify().await?;
        self.inner.transaction(txid).await
    }

    async fn outpoint_status(&self, outpoint: &BtcOutPoint) -> Result<OutpointSpendStatus> {
        self.verify().await?;
        self.inner.outpoint_status(outpoint).await
    }

    async fn tx_outspends(&self, txid: &BtcTxid) -> Result<Option<Vec<OutpointSpendStatus>>> {
        self.verify().await?;
        self.inner.tx_outspends(txid).await
    }

    async fn address_utxos(&self, address: &str) -> Result<Vec<BtcUtxo>> {
        self.verify().await?;
        self.inner.address_utxos(address).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Mutex;

    use super::*;

    /// A source on a chosen chain that counts what it is asked.
    #[derive(Debug)]
    struct Chain {
        /// What block 0 returns; taken from the front, the last entry repeating.
        genesis: Mutex<Vec<Result<Option<BtcBlockHash>>>>,
        genesis_requests: AtomicU32,
        other_requests: AtomicU32,
    }

    impl Chain {
        fn on(network: BtcNetwork) -> Arc<Self> {
            Chain::scripted(vec![Ok(Some(network.genesis_hash()))])
        }

        fn scripted(genesis: Vec<Result<Option<BtcBlockHash>>>) -> Arc<Self> {
            Arc::new(Chain {
                genesis: Mutex::new(genesis),
                genesis_requests: AtomicU32::new(0),
                other_requests: AtomicU32::new(0),
            })
        }

        fn genesis_requests(&self) -> u32 {
            self.genesis_requests.load(Ordering::SeqCst)
        }

        fn other_requests(&self) -> u32 {
            self.other_requests.load(Ordering::SeqCst)
        }
    }

    fn replay(result: &Result<Option<BtcBlockHash>>) -> Result<Option<BtcBlockHash>> {
        match result {
            Ok(hash) => Ok(*hash),
            Err(_) => Err(BtcError::RateLimited {
                url: "block-height/0".into(),
            }),
        }
    }

    #[async_trait]
    impl BtcDataSource for Chain {
        fn name(&self) -> &'static str {
            "chain"
        }

        async fn tip(&self) -> Result<BtcTip> {
            self.other_requests.fetch_add(1, Ordering::SeqCst);
            Ok(BtcTip {
                height: 100,
                hash: BtcBlockHash::default(),
            })
        }

        async fn block_hash_at(&self, height: u32) -> Result<Option<BtcBlockHash>> {
            if height != 0 {
                self.other_requests.fetch_add(1, Ordering::SeqCst);
                return Ok(None);
            }
            self.genesis_requests.fetch_add(1, Ordering::SeqCst);
            let mut script = self.genesis.lock().unwrap();
            if script.len() > 1 {
                replay(&script.remove(0))
            } else {
                replay(&script[0])
            }
        }

        async fn transaction(&self, _txid: &BtcTxid) -> Result<Option<BtcTxInfo>> {
            self.other_requests.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }

        async fn outpoint_status(&self, _outpoint: &BtcOutPoint) -> Result<OutpointSpendStatus> {
            self.other_requests.fetch_add(1, Ordering::SeqCst);
            Ok(OutpointSpendStatus::Unspent)
        }

        async fn tx_outspends(&self, _txid: &BtcTxid) -> Result<Option<Vec<OutpointSpendStatus>>> {
            self.other_requests.fetch_add(1, Ordering::SeqCst);
            Ok(Some(vec![OutpointSpendStatus::Unspent]))
        }

        async fn address_utxos(&self, _address: &str) -> Result<Vec<BtcUtxo>> {
            self.other_requests.fetch_add(1, Ordering::SeqCst);
            Ok(vec![])
        }
    }

    fn outpoint() -> BtcOutPoint {
        BtcOutPoint::new(BtcTxid::default(), 0)
    }

    #[tokio::test]
    async fn a_source_on_the_configured_chain_is_checked_once() {
        let chain = Chain::on(BtcNetwork::Testnet4);
        let guard = NetworkGuard::new(chain.clone(), BtcNetwork::Testnet4);

        guard.verify().await.unwrap();
        assert_eq!(guard.tip().await.unwrap().height, 100);
        assert_eq!(
            guard.outpoint_status(&outpoint()).await.unwrap(),
            OutpointSpendStatus::Unspent
        );
        // A default method on the trait: forwarded, not silently "unsupported".
        assert!(guard
            .tx_outspends(&BtcTxid::default())
            .await
            .unwrap()
            .is_some());

        assert_eq!(chain.genesis_requests(), 1);
        assert_eq!(chain.other_requests(), 3);
        assert_eq!(guard.name(), "chain");
    }

    #[tokio::test]
    async fn a_source_on_another_chain_answers_nothing() {
        // The case this exists for: testnet4 locks, testnet3 data source.
        let chain = Chain::on(BtcNetwork::Testnet);
        let guard = NetworkGuard::new(chain.clone(), BtcNetwork::Testnet4);

        let error = guard.outpoint_status(&outpoint()).await.unwrap_err();
        assert!(
            matches!(
                error,
                BtcError::WrongNetwork {
                    expected: BtcNetwork::Testnet4,
                    actual,
                } if actual == BtcNetwork::Testnet.genesis_hash()
            ),
            "{error:?}"
        );
        assert!(!error.is_transient());
        let message = error.to_string();
        assert!(message.contains("configured for testnet4"), "{message}");
        assert!(message.contains("genesis block of testnet,"), "{message}");

        assert!(guard.tip().await.is_err());
        assert!(guard.transaction(&BtcTxid::default()).await.is_err());
        assert!(guard.tx_outspends(&BtcTxid::default()).await.is_err());
        assert!(guard.address_utxos("tb1q").await.is_err());
        assert!(guard.block_hash_at(5).await.is_err());
        assert!(guard.verify().await.is_err());

        // The verdict is remembered, and nothing but block 0 was ever requested.
        assert_eq!(chain.genesis_requests(), 1);
        assert_eq!(chain.other_requests(), 0);
    }

    #[tokio::test]
    async fn an_unknown_chain_is_refused_too() {
        let chain = Chain::scripted(vec![Ok(Some(BtcBlockHash::default()))]);
        let guard = NetworkGuard::new(chain, BtcNetwork::Mainnet);

        let message = guard.verify().await.unwrap_err().to_string();
        assert!(message.contains("configured for mainnet"), "{message}");
        assert!(
            message.contains("not a network this indexer knows"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn no_answer_is_not_a_verdict() {
        let chain = Chain::scripted(vec![
            Err(BtcError::RateLimited { url: String::new() }),
            Ok(None),
            Ok(Some(BtcNetwork::Signet.genesis_hash())),
        ]);
        let guard = NetworkGuard::new(chain.clone(), BtcNetwork::Signet);

        // Unreachable: the call fails, and stays retryable.
        let error = guard.tip().await.unwrap_err();
        assert!(error.is_transient(), "{error:?}");

        // Reachable but without a block 0: not something waiting fixes.
        let error = guard.tip().await.unwrap_err();
        assert!(
            matches!(error, BtcError::NetworkUnverifiable { .. }),
            "{error:?}"
        );
        assert!(!error.is_transient());
        assert_eq!(chain.other_requests(), 0, "nothing is used unverified");

        // Neither was remembered, so the source is verified once it answers.
        assert_eq!(guard.tip().await.unwrap().height, 100);
        assert_eq!(guard.tip().await.unwrap().height, 100);
        assert_eq!(chain.genesis_requests(), 3);
        assert_eq!(chain.other_requests(), 2);
    }
}
