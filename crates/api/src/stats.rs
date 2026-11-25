//! Aggregates over time: protocol activity, and anomalies.
//!
//! Both endpoints take the same three range parameters — `from`, `to`, `interval` —
//! and answer with one entry per bucket. The bucket width is the caller's to choose
//! because the interesting numbers do not add up: a week's active addresses are not
//! the sum of its days', so a client cannot build the week from a daily series.
//!
//! These are computed from the fact tables on every request and are meant for
//! reports and scheduled jobs, not for a hot path. The one guard is a cap on how
//! many buckets a request may span.

use axum::extract::State;
use chrono::{DateTime, Duration, NaiveDate, Utc};
use rgbpp_store::timeseries::{ActivityDimension, ActivityStatsQuery, StatsInterval};
use rgbpp_types::asset::AssetKind;
use rgbpp_types::ckb::H256;
use rgbpp_types::state::TransitionKind;
use serde::Deserialize;
use utoipa::IntoParams;

use crate::dto::*;
use crate::error::{ApiError, ApiResult};
use crate::extract::{Json, Query};
use crate::AppState;

/// The most buckets one request may span. Generous — an hourly series over a year
/// fits — and there only to turn a mistyped range into a 400 instead of a query
/// that runs for minutes.
pub const MAX_BUCKETS: i64 = 10_000;

/// How far back the range starts when `from` is not given.
const DEFAULT_WINDOW_DAYS: i64 = 30;

/// A resolved `[from, to)` range and its bucket width.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StatsRange {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub interval: StatsInterval,
}

impl StatsRange {
    /// Whether a bucket covers less than its full width.
    ///
    /// True when the requested range cuts into it at either end, or when it ends
    /// after `complete_to` — the point up to which the underlying data is all there.
    /// A scheduled job reading "yesterday" should check this before recording the
    /// number: a bucket the index has not finished is not a quiet day.
    pub fn is_partial(
        &self,
        bucket_start: DateTime<Utc>,
        bucket_end: DateTime<Utc>,
        complete_to: Option<DateTime<Utc>>,
    ) -> bool {
        bucket_start < self.from
            || bucket_end > self.to
            || complete_to.is_none_or(|complete_to| bucket_end > complete_to)
    }
}

/// Resolve the range parameters shared by the stats endpoints.
///
/// `to` defaults to `now`; `from` to the start of the UTC day 30 days before `to`,
/// so a default daily series is made of whole days apart from the current one.
pub fn resolve_range(
    from: Option<&str>,
    to: Option<&str>,
    interval: Option<&str>,
    now: DateTime<Utc>,
) -> ApiResult<StatsRange> {
    let interval = match interval {
        None => StatsInterval::Day,
        Some(s) => StatsInterval::from_str_opt(s).ok_or_else(|| {
            ApiError::bad_request(format!(
                "unknown interval `{s}`: expected hour, day, week, month or all"
            ))
        })?,
    };

    let to = to
        .map(|s| parse_instant("to", s))
        .transpose()?
        .unwrap_or(now);
    let from = match from {
        Some(s) => parse_instant("from", s)?,
        None => (to - Duration::days(DEFAULT_WINDOW_DAYS))
            .date_naive()
            .and_time(chrono::NaiveTime::MIN)
            .and_utc(),
    };
    if from >= to {
        return Err(ApiError::bad_request("`from` must be before `to`"));
    }

    // Months are counted at their shortest, so the estimate never comes in low.
    let bucket_secs = match interval {
        StatsInterval::Hour => Some(3_600),
        StatsInterval::Day => Some(86_400),
        StatsInterval::Week => Some(7 * 86_400),
        StatsInterval::Month => Some(28 * 86_400),
        StatsInterval::All => None,
    };
    if let Some(bucket_secs) = bucket_secs {
        // One more than the quotient: a range can straddle a bucket boundary.
        let buckets = (to - from).num_seconds() / bucket_secs + 1;
        if buckets > MAX_BUCKETS {
            return Err(ApiError::bad_request(format!(
                "the range spans about {buckets} `{}` buckets; at most {MAX_BUCKETS} per \
                 request — narrow the range or use a wider interval",
                interval.as_str()
            )));
        }
    }

    Ok(StatsRange { from, to, interval })
}

/// An RFC 3339 instant, or a bare date meaning midnight UTC.
fn parse_instant(name: &str, s: &str) -> ApiResult<DateTime<Utc>> {
    if let Ok(instant) = DateTime::parse_from_rfc3339(s) {
        return Ok(instant.with_timezone(&Utc));
    }
    if let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(date.and_time(chrono::NaiveTime::MIN).and_utc());
    }
    Err(ApiError::bad_request(format!(
        "`{name}` is neither an RFC 3339 time (2026-01-31T00:00:00Z) nor a date \
         (2026-01-31): `{s}`"
    )))
}

/// A comma-separated list of dimensions, deduplicated and in a fixed order so the
/// same breakdown always comes back sorted the same way.
fn parse_group_by(s: Option<&str>) -> ApiResult<Vec<ActivityDimension>> {
    let mut dims = Vec::new();
    for name in s.unwrap_or("").split(',').map(str::trim) {
        if name.is_empty() {
            continue;
        }
        let dim = ActivityDimension::from_str_opt(name).ok_or_else(|| {
            ApiError::bad_request(format!(
                "unknown group_by `{name}`: expected kind, asset_kind or type_hash"
            ))
        })?;
        if !dims.contains(&dim) {
            dims.push(dim);
        }
    }
    dims.sort();
    Ok(dims)
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ActivityStatsParams {
    /// Start of the range, inclusive. An RFC 3339 time (`2026-01-31T00:00:00Z`) or
    /// a date (`2026-01-31`, midnight UTC). Defaults to the start of the UTC day 30
    /// days before `to`.
    pub from: Option<String>,
    /// End of the range, exclusive. Same forms as `from`. Defaults to now.
    pub to: Option<String>,
    /// Bucket width: `hour`, `day` (the default), `week` (from Monday), `month`, or
    /// `all` for the whole range as one bucket. Buckets are UTC.
    pub interval: Option<String>,
    /// Break each bucket down by any of `kind`, `asset_kind`, `type_hash`,
    /// comma-separated.
    pub group_by: Option<String>,
    /// Only transitions of this kind: `issuance`, `transfer`, `leap_to_ckb`,
    /// `btc_time_unlock` or `exit`.
    pub kind: Option<String>,
    /// Only transitions touching cells of this asset kind, such as `xudt` or `spore`.
    pub asset_kind: Option<String>,
    /// Only transitions touching this asset. Type script hash, `0x`-prefixed.
    pub type_hash: Option<String>,
}

/// RGB++ transactions and active addresses over time.
///
/// `transactions` counts RGB++ state transitions. `active_addresses` counts distinct
/// Bitcoin addresses that owned a cell one of those transitions created or consumed,
/// so senders and receivers both count. It is a lower bound until the address
/// backfill has caught up: `unlabelled_bindings` is how many bindings in the bucket
/// have no known owner yet.
///
/// Distinct counts do not add up across buckets — ask for the interval you want
/// rather than summing a finer one. Grouping or filtering by `asset_kind` or
/// `type_hash` counts a transition once per asset it touched, so those groups can
/// add up to more than the ungrouped total.
///
/// Buckets with no transitions are absent. A bucket is `partial` when the range cuts
/// into it or when it ends after `indexed_to`, the newest block the index has
/// reached.
#[utoipa::path(get, path = "/v1/rgbpp/stats/activity", tag = "stats",
    params(ActivityStatsParams),
    responses((status = 200, body = ActivityStatsDto), (status = 400, description = "Malformed parameter, or a range spanning too many buckets", body = ErrorResponse), (status = 500, description = "Internal error", body = ErrorResponse)))]
pub async fn activity_stats(
    State(state): State<AppState>,
    Query(params): Query<ActivityStatsParams>,
) -> ApiResult<Json<ActivityStatsDto>> {
    let range = resolve_range(
        params.from.as_deref(),
        params.to.as_deref(),
        params.interval.as_deref(),
        Utc::now(),
    )?;
    let group_by = parse_group_by(params.group_by.as_deref())?;

    if let Some(kind) = params.kind.as_deref() {
        if TransitionKind::from_str_opt(kind).is_none() {
            return Err(ApiError::bad_request(format!(
                "unknown kind `{kind}`: expected issuance, transfer, leap_to_ckb, \
                 btc_time_unlock or exit"
            )));
        }
    }
    if let Some(asset_kind) = params.asset_kind.as_deref() {
        if AssetKind::from_str_opt(asset_kind).is_none() {
            return Err(ApiError::bad_request(format!(
                "unknown asset_kind `{asset_kind}`"
            )));
        }
    }
    let type_hash = params
        .type_hash
        .as_deref()
        .map(|s| H256::from_hex(s).map(|h| h.to_vec()))
        .transpose()
        .map_err(|e| ApiError::bad_request(format!("type_hash: {e}")))?;

    let store = &state.engine.store;
    let rows = store
        .activity_stats(&ActivityStatsQuery {
            from: range.from,
            to: range.to,
            interval: range.interval,
            group_by: group_by.clone(),
            kind: params.kind,
            asset_kind: params.asset_kind,
            type_hash,
        })
        .await?;
    let indexed_to = store.indexed_to_timestamp().await?;

    Ok(Json(ActivityStatsDto::build(
        &range, &group_by, indexed_to, rows,
    )))
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AnomalyStatsParams {
    /// Start of the range, inclusive. An RFC 3339 time (`2026-01-31T00:00:00Z`) or
    /// a date (`2026-01-31`, midnight UTC). Defaults to the start of the UTC day 30
    /// days before `to`.
    pub from: Option<String>,
    /// End of the range, exclusive. Same forms as `from`. Defaults to now.
    pub to: Option<String>,
    /// Bucket width: `hour`, `day` (the default), `week` (from Monday), `month`, or
    /// `all` for the whole range as one bucket. Buckets are UTC.
    pub interval: Option<String>,
}

/// Findings first detected, and findings resolved, over time and by kind.
///
/// A finding that was resolved and later came back counts once, in the bucket it was
/// first detected. Buckets in which nothing happened for a kind are absent, so an
/// empty series means a quiet range, not a missing one.
#[utoipa::path(get, path = "/v1/anomalies/stats", tag = "ops",
    params(AnomalyStatsParams),
    responses((status = 200, body = AnomalyStatsDto), (status = 400, description = "Malformed parameter, or a range spanning too many buckets", body = ErrorResponse), (status = 500, description = "Internal error", body = ErrorResponse)))]
pub async fn anomaly_stats(
    State(state): State<AppState>,
    Query(params): Query<AnomalyStatsParams>,
) -> ApiResult<Json<AnomalyStatsDto>> {
    let now = Utc::now();
    let range = resolve_range(
        params.from.as_deref(),
        params.to.as_deref(),
        params.interval.as_deref(),
        now,
    )?;
    let rows = state
        .engine
        .store
        .anomaly_stats(range.from, range.to, range.interval)
        .await?;
    Ok(Json(AnomalyStatsDto::build(&range, now, rows)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn message(result: ApiResult<StatsRange>) -> String {
        result.unwrap_err().to_string()
    }

    #[test]
    fn defaults_to_whole_days_ending_now() {
        let now = at("2026-11-25T10:30:00Z");
        let range = resolve_range(None, None, None, now).unwrap();
        assert_eq!(range.interval, StatsInterval::Day);
        assert_eq!(range.to, now);
        assert_eq!(range.from, at("2026-10-26T00:00:00Z"));
    }

    #[test]
    fn accepts_dates_and_instants() {
        let now = at("2026-11-25T10:30:00Z");
        let range =
            resolve_range(Some("2026-11-01"), Some("2026-11-08"), Some("week"), now).unwrap();
        assert_eq!(range.from, at("2026-11-01T00:00:00Z"));
        assert_eq!(range.to, at("2026-11-08T00:00:00Z"));
        assert_eq!(range.interval, StatsInterval::Week);

        // An offset is converted, not dropped.
        let range = resolve_range(Some("2026-11-01T08:00:00+08:00"), None, None, now).unwrap();
        assert_eq!(range.from, at("2026-11-01T00:00:00Z"));
    }

    #[test]
    fn rejects_what_it_cannot_read() {
        let now = at("2026-11-25T10:30:00Z");
        assert!(message(resolve_range(Some("yesterday"), None, None, now)).contains("`from`"));
        assert!(message(resolve_range(None, Some("11/25/2026"), None, now)).contains("`to`"));
        assert!(message(resolve_range(None, None, Some("year"), now)).contains("interval"));
        assert!(message(resolve_range(
            Some("2026-11-25"),
            Some("2026-11-25"),
            None,
            now
        ))
        .contains("before"));
    }

    #[test]
    fn caps_the_number_of_buckets() {
        let now = at("2026-11-25T10:30:00Z");
        // Hourly over a year fits; hourly over a decade is a typo.
        assert!(resolve_range(Some("2025-11-25"), None, Some("hour"), now).is_ok());
        assert!(
            message(resolve_range(Some("2016-11-25"), None, Some("hour"), now))
                .contains("at most 10000")
        );
        // The same decade is fine by the day, and `all` is always one bucket.
        assert!(resolve_range(Some("2016-11-25"), None, Some("day"), now).is_ok());
        assert!(resolve_range(Some("1970-01-01"), None, Some("all"), now).is_ok());
    }

    #[test]
    fn group_by_is_deduplicated_and_ordered() {
        assert_eq!(parse_group_by(None).unwrap(), vec![]);
        assert_eq!(parse_group_by(Some("")).unwrap(), vec![]);
        assert_eq!(
            parse_group_by(Some("type_hash, kind,kind")).unwrap(),
            vec![ActivityDimension::Kind, ActivityDimension::TypeHash]
        );
        assert!(parse_group_by(Some("address")).is_err());
    }

    #[test]
    fn partial_buckets() {
        let range = StatsRange {
            from: at("2026-11-01T06:00:00Z"),
            to: at("2026-11-04T00:00:00Z"),
            interval: StatsInterval::Day,
        };
        let day = |d: u32| {
            (
                at(&format!("2026-11-{d:02}T00:00:00Z")),
                at(&format!("2026-11-{:02}T00:00:00Z", d + 1)),
            )
        };
        let indexed_to = Some(at("2026-11-03T12:00:00Z"));
        let partial = |d: u32| {
            let (start, end) = day(d);
            range.is_partial(start, end, indexed_to)
        };

        assert!(partial(1), "the range starts partway through this day");
        assert!(!partial(2), "wholly inside the range and the index");
        assert!(partial(3), "the index has not reached the end of this day");

        // With nothing indexed at all, nothing is complete.
        let (start, end) = day(2);
        assert!(range.is_partial(start, end, None));
    }
}
