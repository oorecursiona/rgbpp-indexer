-- Raise `missing_commitment` anomalies for transitions verified before that anomaly
-- existed.
--
-- WHY THIS EXISTS
--
-- The verifier (crates/indexer/src/verify.rs) checks each transition once and then
-- leaves it alone: it only ever selects rows whose `commitment_status` is
-- `unchecked`. Transitions it had already labelled `missing` — the Bitcoin
-- transaction exists but publishes no commitment — were labelled before a `missing`
-- result recorded an anomaly, and nothing will revisit them. Without this pass they
-- stay visible only to someone who thinks to query `rgbpp_transitions` directly.
--
-- This is a script rather than a migration on purpose. It does not change the
-- schema; it surfaces findings, possibly many at once, and an operator should
-- choose when that happens rather than have it happen at the next restart.
--
-- HOW TO RUN
--
--     docker compose exec -T postgres psql -U rgbpp -d rgbpp \
--       < scripts/backfill-missing-commitment-anomalies.sql
--
-- To preview without writing, change the final COMMIT to ROLLBACK: the counts are
-- reported either way.
--
-- SCOPE
--
-- Only kinds that consumed RGB++ lock cells: `transfer`, `leap_to_ckb`, `exit`.
-- Those could not have unlocked without a commitment, so a Bitcoin transaction
-- without one is a contradiction worth a human. `btc_time_unlock` is left out, as
-- in the verifier: when such a transaction also creates RGB++ cells, the Bitcoin
-- txid read from them is a pre-existing UTXO's, and its having no commitment is
-- expected.
--
-- Safe to run more than once. Rows are keyed exactly as the verifier keys them
-- (`missing_commitment:<ckb tx hash, hex>`), so a finding the verifier has since
-- recorded itself, or one this script already inserted, is left untouched — that
-- includes one a human has resolved.

\set ON_ERROR_STOP on

BEGIN;

\echo ''
\echo '== transitions labelled missing, by kind =='
SELECT kind, count(*) AS transitions
  FROM rgbpp_transitions
 WHERE commitment_status = 'missing'
 GROUP BY kind
 ORDER BY kind;

INSERT INTO rgbpp_anomalies (kind, dedup_key, btc_txid, ckb_tx_hash, detail)
SELECT 'missing_commitment',
       'missing_commitment:' || encode(t.ckb_tx_hash, 'hex'),
       t.btc_txid,
       t.ckb_tx_hash,
       jsonb_build_object(
           'expected',        encode(t.expected_commitment, 'hex'),
           'btc_txid',        encode(t.btc_txid, 'hex'),
           'transition_kind', t.kind,
           'backfilled',      true
       )
  FROM rgbpp_transitions t
 WHERE t.commitment_status = 'missing'
   AND t.btc_txid IS NOT NULL
   AND t.kind IN ('transfer', 'leap_to_ckb', 'exit')
ON CONFLICT (dedup_key) DO NOTHING;

\echo ''
\echo '== missing_commitment anomalies after the backfill =='
SELECT count(*) FILTER (WHERE resolved_at IS NULL)        AS open,
       count(*) FILTER (WHERE detail ? 'backfilled')      AS from_this_script,
       count(*)                                           AS total
  FROM rgbpp_anomalies
 WHERE kind = 'missing_commitment';

COMMIT;
