//! `/metrics` — the same derived numbers as `/status`, in Prometheus text format.
//!
//! Anomalies are findings for a human, and a human only hears about them if
//! something is watching. This is the hook for that: every value is a gauge computed
//! from the fact tables at scrape time, so there is no counter here to drift or to
//! correct after a reorg, and a restart loses nothing.
//!
//! Not part of the OpenAPI document: it is not JSON, and its consumers are scrapers
//! rather than generated clients.

use std::fmt::Write;

use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use chrono::{DateTime, Utc};
use rgbpp_store::models::AnomalyKindCount;
use rgbpp_store::state::CKB_STREAM;
use rgbpp_store::stats::IndexerCounts;
use rgbpp_types::state::AnomalyKind;

use crate::error::ApiResult;
use crate::AppState;

const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Everything one scrape reports.
#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub network: String,
    pub btc_source: String,
    /// `None` until the scanner has initialised its stream.
    pub indexed_block: Option<i64>,
    pub target_block: Option<i64>,
    pub tip_block: Option<i64>,
    pub stream_error: bool,
    pub counts: IndexerCounts,
    pub anomalies: Vec<AnomalyKindCount>,
    /// When the last sweep that ran to completion finished, and what it flagged.
    pub last_completed_sweep: Option<(DateTime<Utc>, i64)>,
}

pub async fn metrics(State(state): State<AppState>) -> ApiResult<impl IntoResponse> {
    let engine = &state.engine;
    let stream = engine.store.get_stream_state(CKB_STREAM).await?;

    let snapshot = Snapshot {
        network: engine.config.general.network.clone(),
        btc_source: engine.btc.name().to_string(),
        indexed_block: stream.as_ref().map(|s| s.last_block_number),
        target_block: stream.as_ref().and_then(|s| s.target_block_number),
        tip_block: stream.as_ref().and_then(|s| s.chain_tip_number),
        stream_error: stream.as_ref().is_some_and(|s| s.last_error.is_some()),
        counts: engine.store.counts().await?,
        anomalies: engine.store.anomaly_counts_by_kind().await?,
        last_completed_sweep: engine.store.last_completed_sweep().await?,
    };

    Ok(([(header::CONTENT_TYPE, CONTENT_TYPE)], render(&snapshot)))
}

pub fn render(s: &Snapshot) -> String {
    let mut out = Exposition::default();

    out.gauge(
        "rgbpp_indexer_info",
        "Constant 1, labelled with what this index follows.",
    );
    out.sample(
        "rgbpp_indexer_info",
        &[("network", &s.network), ("btc_source", &s.btc_source)],
        1,
    );

    out.gauge(
        "rgbpp_indexer_ckb_indexed_block",
        "Highest CKB block the index answers for.",
    );
    out.optional("rgbpp_indexer_ckb_indexed_block", s.indexed_block);
    out.gauge(
        "rgbpp_indexer_ckb_target_block",
        "Block the scanner is indexing towards: the chain tip minus the reorg lag.",
    );
    out.optional("rgbpp_indexer_ckb_target_block", s.target_block);
    out.gauge(
        "rgbpp_indexer_ckb_tip_block",
        "CKB chain tip as last seen by the scanner.",
    );
    out.optional("rgbpp_indexer_ckb_tip_block", s.tip_block);
    out.gauge(
        "rgbpp_indexer_ckb_stream_error",
        "1 while the scanner is holding an error and not advancing.",
    );
    out.sample(
        "rgbpp_indexer_ckb_stream_error",
        &[],
        i64::from(s.stream_error),
    );

    out.gauge(
        "rgbpp_indexer_cells",
        "Indexed RGB++ cells by whether CKB has consumed them.",
    );
    out.sample(
        "rgbpp_indexer_cells",
        &[("state", "live")],
        s.counts.live_cells,
    );
    out.sample(
        "rgbpp_indexer_cells",
        &[("state", "consumed")],
        s.counts.total_cells - s.counts.live_cells,
    );
    out.gauge(
        "rgbpp_indexer_pending_ckb_cells",
        "Live cells whose bound UTXO is already spent on Bitcoin.",
    );
    out.sample(
        "rgbpp_indexer_pending_ckb_cells",
        &[],
        s.counts.pending_ckb_cells,
    );
    out.gauge("rgbpp_indexer_transitions", "Indexed RGB++ transitions.");
    out.sample("rgbpp_indexer_transitions", &[], s.counts.transitions);
    out.gauge(
        "rgbpp_indexer_refresh_queue_depth",
        "Outpoints waiting to be re-observed on Bitcoin.",
    );
    out.sample(
        "rgbpp_indexer_refresh_queue_depth",
        &[],
        s.counts.refresh_queue_depth,
    );

    // Every known kind is reported, at zero when it has no findings: an alert on a
    // series that does not exist yet never fires, and "nothing wrong" should be a
    // number rather than an absence.
    out.gauge(
        "rgbpp_indexer_anomalies",
        "Findings that need a human, by kind and whether they are still open.",
    );
    let mut kinds: Vec<&str> = AnomalyKind::ALL.iter().map(|k| k.as_str()).collect();
    for row in &s.anomalies {
        if !kinds.contains(&row.kind.as_str()) {
            kinds.push(&row.kind);
        }
    }
    for kind in kinds {
        let row = s.anomalies.iter().find(|row| row.kind == kind);
        out.sample(
            "rgbpp_indexer_anomalies",
            &[("kind", kind), ("state", "open")],
            row.map_or(0, |r| r.open),
        );
        out.sample(
            "rgbpp_indexer_anomalies",
            &[("kind", kind), ("state", "resolved")],
            row.map_or(0, |r| r.resolved),
        );
    }

    out.gauge(
        "rgbpp_indexer_last_sweep_completed_timestamp_seconds",
        "When the last sweep that ran to completion finished. Absent until one has.",
    );
    out.optional(
        "rgbpp_indexer_last_sweep_completed_timestamp_seconds",
        s.last_completed_sweep.map(|(at, _)| at.timestamp()),
    );
    out.gauge(
        "rgbpp_indexer_last_sweep_anomalies",
        "Bindings the last completed sweep flagged, including ones already open.",
    );
    out.optional(
        "rgbpp_indexer_last_sweep_anomalies",
        s.last_completed_sweep.map(|(_, flagged)| flagged),
    );

    out.0
}

#[derive(Default)]
struct Exposition(String);

impl Exposition {
    fn gauge(&mut self, name: &str, help: &str) {
        let _ = writeln!(self.0, "# HELP {name} {help}\n# TYPE {name} gauge");
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: i64) {
        self.0.push_str(name);
        if !labels.is_empty() {
            self.0.push('{');
            for (i, (key, value)) in labels.iter().enumerate() {
                if i > 0 {
                    self.0.push(',');
                }
                let _ = write!(self.0, "{key}=\"{}\"", escape_label(value));
            }
            self.0.push('}');
        }
        let _ = writeln!(self.0, " {value}");
    }

    /// A sample that is left out, rather than reported as zero, when unknown.
    fn optional(&mut self, name: &str, value: Option<i64>) {
        if let Some(value) = value {
            self.sample(name, &[], value);
        }
    }
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot() -> Snapshot {
        Snapshot {
            network: "testnet".into(),
            btc_source: "esplora".into(),
            indexed_block: Some(100),
            target_block: Some(110),
            tip_block: Some(134),
            stream_error: false,
            counts: IndexerCounts {
                total_cells: 46,
                live_cells: 25,
                pending_ckb_cells: 2,
                transitions: 30,
                refresh_queue_depth: 4,
                ..Default::default()
            },
            anomalies: vec![AnomalyKindCount {
                kind: "btc_spent_without_ckb".into(),
                open: 3,
                resolved: 1,
            }],
            last_completed_sweep: DateTime::from_timestamp(1_700_000_000, 0).map(|at| (at, 3)),
        }
    }

    #[test]
    fn renders_samples() {
        let text = render(&snapshot());
        for line in [
            r#"rgbpp_indexer_info{network="testnet",btc_source="esplora"} 1"#,
            "rgbpp_indexer_ckb_indexed_block 100",
            "rgbpp_indexer_ckb_tip_block 134",
            "rgbpp_indexer_ckb_stream_error 0",
            r#"rgbpp_indexer_cells{state="live"} 25"#,
            r#"rgbpp_indexer_cells{state="consumed"} 21"#,
            "rgbpp_indexer_pending_ckb_cells 2",
            r#"rgbpp_indexer_anomalies{kind="btc_spent_without_ckb",state="open"} 3"#,
            r#"rgbpp_indexer_anomalies{kind="btc_spent_without_ckb",state="resolved"} 1"#,
            "rgbpp_indexer_last_sweep_completed_timestamp_seconds 1700000000",
            "rgbpp_indexer_last_sweep_anomalies 3",
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing `{line}` in:\n{text}"
            );
        }
    }

    #[test]
    fn every_anomaly_kind_is_reported_even_at_zero() {
        let text = render(&Snapshot::default());
        for kind in AnomalyKind::ALL {
            let line = format!(
                r#"rgbpp_indexer_anomalies{{kind="{}",state="open"}} 0"#,
                kind.as_str()
            );
            assert!(text.lines().any(|l| l == line), "missing `{line}`");
        }
    }

    #[test]
    fn unknown_values_are_absent_not_zero() {
        let text = render(&Snapshot::default());
        // A height of zero or a sweep at the epoch would both be believable lies.
        assert!(!text.contains("\nrgbpp_indexer_ckb_indexed_block "));
        assert!(!text.contains("\nrgbpp_indexer_last_sweep_completed_timestamp_seconds "));
    }

    /// Each family is declared once, and every sample belongs to a declared family.
    #[test]
    fn exposition_is_well_formed() {
        let text = render(&snapshot());
        let mut declared = Vec::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let name = rest.split(' ').next().unwrap();
                assert!(!declared.contains(&name), "{name} declared twice");
                declared.push(name);
            } else if !line.starts_with('#') {
                let name = line.split(['{', ' ']).next().unwrap();
                assert!(declared.contains(&name), "{name} has no TYPE line");
                let value = line.rsplit(' ').next().unwrap();
                assert!(value.parse::<i64>().is_ok(), "bad value in `{line}`");
            }
        }
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(escape_label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }
}
