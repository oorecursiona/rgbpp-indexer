use rgbpp_types::bitcoin::{BtcBlockHash, BtcNetwork};
use thiserror::Error;

pub type Result<T, E = BtcError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum BtcError {
    #[error("bitcoin data source transport error: {0}")]
    Transport(#[from] reqwest::Error),

    #[error("bitcoin data source returned {status} for {url}")]
    Status {
        status: reqwest::StatusCode,
        url: String,
    },

    #[error("bitcoin data source rate limited us on {url}")]
    RateLimited { url: String },

    #[error("cannot decode {what} from bitcoin data source: {reason}")]
    Decode { what: &'static str, reason: String },

    #[error("`{feature}` is not supported by the {source_name} data source")]
    Unsupported {
        feature: &'static str,
        source_name: &'static str,
    },

    #[error("type error: {0}")]
    Types(#[from] rgbpp_types::Error),

    /// The data source serves a different Bitcoin network from the one the
    /// deployment is configured for. See [`crate::network`].
    #[error(
        "bitcoin data source is on the wrong network: configured for {expected}, \
         but the source's block 0 is {actual}, {}",
        describe_genesis(.actual)
    )]
    WrongNetwork {
        expected: BtcNetwork,
        actual: BtcBlockHash,
    },

    #[error(
        "the {source_name} data source has no block at height 0, so the network it \
         serves cannot be verified; check btc.base_url, or set btc.verify_network = \
         false if this source cannot serve block 0"
    )]
    NetworkUnverifiable { source_name: &'static str },
}

fn describe_genesis(hash: &BtcBlockHash) -> String {
    match BtcNetwork::from_genesis_hash(hash) {
        Some(network) => format!("the genesis block of {network}, not of the configured network"),
        None => "which is not a network this indexer knows".to_string(),
    }
}

impl BtcError {
    pub fn decode(what: &'static str, reason: impl Into<String>) -> Self {
        BtcError::Decode {
            what,
            reason: reason.into(),
        }
    }

    /// Whether retrying later could plausibly succeed. Used to decide between
    /// re-queueing a refresh and giving up on it.
    pub fn is_transient(&self) -> bool {
        match self {
            BtcError::Transport(e) => e.is_timeout() || e.is_connect() || e.is_request(),
            BtcError::RateLimited { .. } => true,
            BtcError::Status { status, .. } => status.is_server_error() || status.as_u16() == 429,
            _ => false,
        }
    }
}
