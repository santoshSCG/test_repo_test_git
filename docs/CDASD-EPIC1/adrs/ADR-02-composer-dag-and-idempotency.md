# ADR-02: Cloud Composer DAG Structure & Idempotency

- **Status:** Proposed
- **Date:** 2026-12-25
- **Epic / Gate:** `CDASD-14` / `CDASD-16` (`CDASD-EPIC1`)
- **Mapped Requirements:** `R-01`, `R-02`, `R-03`, `R-09`, `R-10`

## Context
Monday dashboard refreshes currently break on late files or manual re-runs. We need an automated weekly Cloud Composer DAG in `dev-gtmserver-lz` (`europe-west2`) that loads all 8 GCS NDJSON feeds into BigQuery Raw, builds Silver and Gold, reconciles totals, and guarantees idempotency on `run_id` re-runs.

## Options Considered
1. **Option A (Recommended): Single parameterised weekly DAG (`calder_drinks_medallion_weekly`) with TaskGroups**
   - *Pros:* End-to-end atomic visibility; easy manual backfill/re-run by passing `{"run_id": "seed42_20261222T195832"}`; clean fail-fast DQ & reconciliation gates before Gold is considered published.
   - *Cons:* All layers share one DAG schedule (acceptable since all 8 feeds arrive together per weekly run manifest).
2. **Option B: Separate DAGs per layer (Raw DAG, Silver DAG, Gold DAG) chained via Dataset/ExternalTaskSensor**
   - *Pros:* Independent retries per layer.
   - *Cons:* Higher operational complexity and sensor timeout tuning for a single weekly batch.

## Decision
Adopt **Option A: Single parameterised DAG (`dags/calder_drinks_medallion_weekly.py`)** scheduled weekly (`0 5 * * 1` UTC) with `catchup=False` and `max_active_runs=1`:
1. `validate_manifest`: Verify `_manifests/run_id=<run_id>/_manifest.json` exists in dev GCS and lists all 8 entities.
2. `load_raw` (TaskGroup, 8 parallel tasks): Load each GCS NDJSON file into a transient staging table, then atomically `DELETE WHERE _run_id = @run_id` and `INSERT INTO ... SELECT *, @run_id AS _run_id, CURRENT_TIMESTAMP() AS _ingested_at_utc` into `pg_raw_calder.*` (7 commercial tables) + `pg_eval_calder.raw_ground_truth`.
3. `build_silver` (TaskGroup, 7 tasks): Rebuild deduplicated, typed `pg_silver_calder.*` tables scoped to `WHERE _run_id = @run_id` from `pg_raw_calder.*`.
4. `silver_dq_checks`: Fail-fast SQL assertions checking 0 duplicates, 0 orphan `store_id`/`sku_id`, and 0 invalid values (`volume_cases < 0`, `invoiced_price_per_case_gbp <= 0`, `list_price_gbp <= 0`, `units_on_hand_count < 0`, `avg_stock_age_days < 0`).
5. `build_gold` (TaskGroup, 2 tasks): Build `pg_gold_calder.gold_weekly_sales_promo` and `pg_gold_calder.gold_store_360_stock_health` reading exclusively from Silver.
6. `reconcile_raw_silver_gold`: Dynamically verify `raw_count == silver_count == gold_count == manifest_count` for the active `run_id` and `£0.00` gross revenue variance across Raw, Silver, and Gold (`R-09`).

## Dev Cost Estimate
- Uses existing dev Cloud Composer environment in `dev-gtmserver-lz` (`$0` incremental cluster cost); BigQuery orchestration queries `< $0.01/run`.
