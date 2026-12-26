# ADR-01: Medallion Storage Layout & Transformation Tooling

- **Status:** Proposed
- **Date:** 2026-12-25
- **Epic / Gate:** `CDASD-14` / `CDASD-16` (`CDASD-EPIC1`)
- **Mapped Requirements:** `R-01`, `R-03`, `R-04`, `R-05`, `R-06`, `R-07`, `R-08`, `R-10`

## Context
Calder Drinks needs an automated, idempotent BigQuery Medallion pipeline (`Raw → Silver → Gold`) in `dev-gtmserver-lz` (`europe-west2`) for 8 NDJSON feeds (~354,706 rows per snapshot; baseline `run_id=seed42_20261222T195832`), keeping `ground_truth` strictly isolated from commercial analytics.

## Options Considered
1. **Option A (Recommended): Native BigQuery SQL templates orchestrated by Cloud Composer (`BigQueryInsertJobOperator`)**
   - *Pros:* Zero extra SaaS/runtime dependencies; transparent SQL; trivial idempotent `DELETE + INSERT` / `CREATE OR REPLACE` patterns; fast delivery in weeks.
   - *Cons:* No built-in dbt lineage UI (mitigated by explicit Composer task dependencies and `repo-map`).
2. **Option B: dbt-bigquery**
   - *Pros:* Rich macro/test ecosystem and lineage docs.
   - *Cons:* Adds dbt profile/package management overhead inside Composer (Cosmos/virtualenv) for a 9-model MVP.
3. **Option C: BigQuery Dataform**
   - *Pros:* Native GCP SQLX compilation and assertions.
   - *Cons:* Requires separate Dataform repository/workspace provisioning and Git integration outside Composer.

## Decision
Adopt **Option A: Native BigQuery SQL templates** under `sql/{raw,silver,gold,dq}/`, parameterised by `project_id` (`dev-gtmserver-lz`), `run_id`, and `pg_*` dataset names from `.cg/overlay/platform.yaml` / Airflow Variables:
- **GCS Raw Landing (`R-01`):** `gs://<raw_bucket>/calder_drinks/<entity>/run_id=<run_id>/part-0000.json` + `_manifests/run_id=<run_id>/_manifest.json`.
- **Raw Dataset (`pg_raw_calder`):** 7 commercial raw tables tagged with `_run_id` and `_ingested_at_utc` (idempotent delete-by-`_run_id` then load). `ground_truth` lands in `pg_eval_calder.raw_ground_truth` (see ADR-03).
- **Silver Dataset (`pg_silver_calder`):** 7 deduplicated, typed commercial tables (`sku_master`, `store_master`, `store_fixture_survey`, `store_location_context`, `store_market_context`, `sales_weekly`, `inventory_snapshot`) with PK/FK checks and early DQ assertions (`R-04`, `R-05`).
- **Gold Dataset (`pg_gold_calder`):** Reads **exclusively from Silver**:
  - `gold_weekly_sales_promo` — grain `(store_id, sku_id, week_start_date)` (347,360 rows), enriched with `sales_region`, `retail_banner`, `brand_name`, `sku_name`, `gross_revenue_gbp`, `list_revenue_gbp`, `promo_volume_cases`, `promo_week_flag`, `supply_constrained_flag` (`R-07`).
  - `gold_store_360_stock_health` — grain `(store_id, sku_id)` via 1:1 `LEFT JOIN`s from `store_master` (800 stores) to fixture/location/market context and 1:N `LEFT JOIN` to `inventory_snapshot`, exposing `is_aging_stock_flag` (`avg_stock_age_days > 28`) and `aging_sku_count` (`R-08`).

## Dev Cost Estimate
- **BigQuery Storage:** ~40 MB per snapshot (`< $0.01/month`).
- **BigQuery Compute:** ~100–200 MB scanned per full `Raw → Silver → Gold` run (`< $0.01/run` at $6.25/TiB; well within the `$5.00` dev run cap and `10 GiB` dry-run limit).
