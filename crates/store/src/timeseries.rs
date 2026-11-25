//! Aggregates over time.
//!
//! Like everything in [`crate::stats`], these are `SELECT`s over the fact tables:
//! nothing is rolled up and stored. That is not only the reorg argument again. The
//! number most worth asking for — distinct active addresses — cannot be rolled up
//! at all: a week's active addresses are not the sum of its days', because an
//! address active on two days is one address. So the bucket width is part of the
//! question, and each bucket is counted from the facts.
//!
//! Buckets are UTC. A week starts on Monday, as `date_trunc` defines it.

use chrono::{DateTime, Utc};
use sqlx::Postgres;

use crate::error::Result;
use crate::models::{ActivityStatsRow, AnomalyStatsRow};
use crate::Store;

/// How wide a bucket is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatsInterval {
    Hour,
    Day,
    Week,
    Month,
    /// The whole requested range as a single bucket.
    All,
}

impl StatsInterval {
    pub fn as_str(&self) -> &'static str {
        match self {
            StatsInterval::Hour => "hour",
            StatsInterval::Day => "day",
            StatsInterval::Week => "week",
            StatsInterval::Month => "month",
            StatsInterval::All => "all",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "hour" => Some(StatsInterval::Hour),
            "day" => Some(StatsInterval::Day),
            "week" => Some(StatsInterval::Week),
            "month" => Some(StatsInterval::Month),
            "all" => Some(StatsInterval::All),
            _ => None,
        }
    }

    /// The `date_trunc` unit, or `None` for the single-bucket case.
    fn unit(&self) -> Option<&'static str> {
        match self {
            StatsInterval::All => None,
            other => Some(other.as_str()),
        }
    }

    // The three fragments below are the only SQL assembled from a request, and
    // every piece of them comes from the match above — never from caller input.
    // They assume the query binds the range as `$1` (from) and `$2` (to).

    /// The bucket a `timestamptz` column falls in, as a UTC wall-clock timestamp.
    ///
    /// Kept as a wall-clock value so that the arithmetic in [`Self::end_sql`]
    /// happens in UTC whatever the session's time zone is: adding a month to a
    /// `timestamptz` would use the session zone's calendar instead.
    fn bucket_sql(&self, column: &str) -> String {
        match self.unit() {
            Some(unit) => format!("date_trunc('{unit}', {column} AT TIME ZONE 'UTC')"),
            None => "($1::timestamptz AT TIME ZONE 'UTC')".to_string(),
        }
    }

    fn start_sql(&self, bucket: &str) -> String {
        format!("{bucket} AT TIME ZONE 'UTC'")
    }

    fn end_sql(&self, bucket: &str) -> String {
        match self.unit() {
            Some(unit) => format!("({bucket} + interval '1 {unit}') AT TIME ZONE 'UTC'"),
            None => "$2::timestamptz".to_string(),
        }
    }
}

/// What activity can be broken down by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ActivityDimension {
    /// The transition kind: `transfer`, `issuance`, ...
    Kind,
    /// The asset kind of the cells a transition touched: `xudt`, `spore`, ...
    AssetKind,
    /// The asset itself, by type script hash.
    TypeHash,
}

impl ActivityDimension {
    pub fn as_str(&self) -> &'static str {
        match self {
            ActivityDimension::Kind => "kind",
            ActivityDimension::AssetKind => "asset_kind",
            ActivityDimension::TypeHash => "type_hash",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "kind" => Some(ActivityDimension::Kind),
            "asset_kind" => Some(ActivityDimension::AssetKind),
            "type_hash" => Some(ActivityDimension::TypeHash),
            _ => None,
        }
    }

    fn column(&self) -> &'static str {
        match self {
            ActivityDimension::Kind => "tx.kind",
            ActivityDimension::AssetKind => "touch.asset_kind",
            ActivityDimension::TypeHash => "touch.type_hash",
        }
    }

    fn null(&self) -> &'static str {
        match self {
            ActivityDimension::Kind | ActivityDimension::AssetKind => "NULL::text",
            ActivityDimension::TypeHash => "NULL::bytea",
        }
    }
}

/// One activity question: a range, a bucket width, and how to slice it.
#[derive(Clone, Debug)]
pub struct ActivityStatsQuery {
    /// Inclusive.
    pub from: DateTime<Utc>,
    /// Exclusive.
    pub to: DateTime<Utc>,
    pub interval: StatsInterval,
    pub group_by: Vec<ActivityDimension>,
    pub kind: Option<String>,
    pub asset_kind: Option<String>,
    pub type_hash: Option<Vec<u8>>,
}

impl Store {
    /// RGB++ transitions and the addresses behind them, per bucket.
    ///
    /// An address is active in a bucket if a transition in it created or consumed a
    /// cell that address owned — sender and receiver both count. Ownership comes
    /// from the binding's funding transaction (`btc_outpoints.address`), so until
    /// the address backfill has caught up the count is a lower bound;
    /// `unlabelled_bindings` says how many RGB++ bindings in the bucket could not be
    /// attributed. BTC time lock cells have no Bitcoin owner and contribute to
    /// neither number.
    ///
    /// Grouping or filtering by an asset dimension counts a transition once for
    /// every asset it touched, so those groups can add up to more than the
    /// ungrouped total. Buckets with no matching transitions are absent.
    pub async fn activity_stats(
        &self,
        query: &ActivityStatsQuery,
    ) -> Result<Vec<ActivityStatsRow>> {
        let interval = query.interval;
        let grouped = |dim: ActivityDimension| query.group_by.contains(&dim);

        // Every dimension is always selected, as NULL when not grouped by, so one
        // row type serves every combination.
        let mut select_dims = Vec::new();
        let mut group_dims = String::new();
        for dim in [
            ActivityDimension::Kind,
            ActivityDimension::AssetKind,
            ActivityDimension::TypeHash,
        ] {
            let expr = if grouped(dim) {
                group_dims.push_str(", ");
                group_dims.push_str(dim.column());
                dim.column()
            } else {
                dim.null()
            };
            select_dims.push(format!("{expr} AS {}", dim.as_str()));
        }

        let sql = format!(
            "WITH tx AS (
                SELECT t.ckb_tx_hash, t.kind, {bucket} AS b
                  FROM rgbpp_transitions t
                 WHERE t.block_timestamp >= $1 AND t.block_timestamp < $2
                   AND ($3::text IS NULL OR t.kind = $3)
             ), touch AS (
                SELECT tx.ckb_tx_hash, c.asset_kind, c.type_hash, c.lock_kind,
                       c.btc_txid, c.btc_vout
                  FROM tx JOIN rgbpp_cells c ON c.ckb_tx_hash = tx.ckb_tx_hash
                UNION ALL
                SELECT tx.ckb_tx_hash, c.asset_kind, c.type_hash, c.lock_kind,
                       c.btc_txid, c.btc_vout
                  FROM tx JOIN rgbpp_cells c ON c.consumed_tx_hash = tx.ckb_tx_hash
             )
             SELECT {start} AS bucket_start,
                    {end}   AS bucket_end,
                    {dims},
                    COUNT(DISTINCT tx.ckb_tx_hash) AS transactions,
                    COUNT(DISTINCT o.address)      AS active_addresses,
                    COUNT(DISTINCT (touch.btc_txid, touch.btc_vout))
                      FILTER (WHERE touch.lock_kind = 'rgbpp' AND o.address IS NULL)
                                                   AS unlabelled_bindings
               FROM tx
               LEFT JOIN touch ON touch.ckb_tx_hash = tx.ckb_tx_hash
               LEFT JOIN btc_outpoints o
                      ON touch.lock_kind = 'rgbpp'
                     AND o.txid = touch.btc_txid AND o.vout = touch.btc_vout
              WHERE ($4::text  IS NULL OR touch.asset_kind = $4)
                AND ($5::bytea IS NULL OR touch.type_hash = $5)
              GROUP BY tx.b{group_dims}
              ORDER BY tx.b{group_dims}",
            bucket = interval.bucket_sql("t.block_timestamp"),
            start = interval.start_sql("tx.b"),
            end = interval.end_sql("tx.b"),
            dims = select_dims.join(", "),
        );

        Ok(sqlx::query_as::<Postgres, ActivityStatsRow>(&sql)
            .bind(query.from)
            .bind(query.to)
            .bind(query.kind.as_deref())
            .bind(query.asset_kind.as_deref())
            .bind(query.type_hash.as_deref())
            .fetch_all(self.pool())
            .await?)
    }

    /// Timestamp of the newest CKB block the index has reached.
    ///
    /// The scanner stores a header for every checkpoint, so the highest stored
    /// header is where the index stands. A bucket that ends after this is not
    /// complete yet, however far in the past the caller's `to` is.
    pub async fn indexed_to_timestamp(&self) -> Result<Option<DateTime<Utc>>> {
        let row: Option<(DateTime<Utc>,)> =
            sqlx::query_as("SELECT block_timestamp FROM ckb_blocks ORDER BY number DESC LIMIT 1")
                .fetch_optional(self.pool())
                .await?;
        Ok(row.map(|(at,)| at))
    }

    /// Findings first detected, and findings resolved, per bucket and kind.
    ///
    /// Derived from the two timestamps every finding already carries. A finding
    /// that was resolved and later reopened keeps its original `detected_at` and
    /// loses its `resolved_at`, so it counts once, in the bucket it was first seen.
    /// Buckets in which nothing happened for a kind are absent.
    pub async fn anomaly_stats(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        interval: StatsInterval,
    ) -> Result<Vec<AnomalyStatsRow>> {
        let sql = format!(
            "WITH events AS (
                SELECT {detected} AS b, kind, 1 AS detected, 0 AS resolved
                  FROM rgbpp_anomalies
                 WHERE detected_at >= $1 AND detected_at < $2
                UNION ALL
                SELECT {resolved}, kind, 0, 1
                  FROM rgbpp_anomalies
                 WHERE resolved_at >= $1 AND resolved_at < $2
             )
             SELECT {start} AS bucket_start,
                    {end}   AS bucket_end,
                    kind,
                    SUM(detected)::bigint AS detected,
                    SUM(resolved)::bigint AS resolved
               FROM events
              GROUP BY events.b, kind
              ORDER BY events.b, kind",
            detected = interval.bucket_sql("detected_at"),
            resolved = interval.bucket_sql("resolved_at"),
            start = interval.start_sql("events.b"),
            end = interval.end_sql("events.b"),
        );
        Ok(sqlx::query_as::<Postgres, AnomalyStatsRow>(&sql)
            .bind(from)
            .bind(to)
            .fetch_all(self.pool())
            .await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip() {
        for interval in [
            StatsInterval::Hour,
            StatsInterval::Day,
            StatsInterval::Week,
            StatsInterval::Month,
            StatsInterval::All,
        ] {
            assert_eq!(
                StatsInterval::from_str_opt(interval.as_str()),
                Some(interval)
            );
        }
        assert_eq!(StatsInterval::from_str_opt("year"), None);

        for dim in [
            ActivityDimension::Kind,
            ActivityDimension::AssetKind,
            ActivityDimension::TypeHash,
        ] {
            assert_eq!(ActivityDimension::from_str_opt(dim.as_str()), Some(dim));
        }
        assert_eq!(ActivityDimension::from_str_opt("address"), None);
    }

    /// Month ends are computed on the UTC wall clock, not on a `timestamptz`.
    #[test]
    fn bucket_arithmetic_stays_in_utc() {
        assert_eq!(
            StatsInterval::Month.end_sql("b"),
            "(b + interval '1 month') AT TIME ZONE 'UTC'"
        );
        assert_eq!(
            StatsInterval::Month.bucket_sql("ts"),
            "date_trunc('month', ts AT TIME ZONE 'UTC')"
        );
        assert_eq!(StatsInterval::All.end_sql("b"), "$2::timestamptz");
    }
}
