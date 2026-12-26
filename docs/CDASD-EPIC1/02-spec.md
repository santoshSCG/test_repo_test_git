# Build Specification: CDASD-EPIC1 (`CDASD-14` / Gate `CDASD-15`)

**Epic:** Epic 1 — Connect & Model: Automating Calder Drinks Weekly Commercial Dashboards  
**Baseline Snapshot:** `run_id=seed42_20261222T195832` (354,706 total rows across 8 entities; 104 weeks: `2023-01-02` to `2024-12-23`)  
**Target Environment:** GCP `dev-gtmserver-lz` (`pg_*` datasets, `europe-west2`) — Dev/Sandbox ONLY  
**Created:** 2026-12-25

---

## 1. Data Contract

| Property | Specification |
|---|---|
| **Source Format** | NDJSON (`data/raw/<entity>/run_id=<run_id>/part-0000.json`) + `_manifests/run_id=<run_id>/_manifest.json` |
| **Freshness SLA** | Weekly Monday refresh via Cloud Composer DAG (upstream ingestion/generation out of scope) |
| **Total Volume** | 354,706 rows per snapshot across 8 entities (zero nulls, zero duplicates, zero negative values in baseline) |

### Entity Summary (Profiled from `run_id=seed42_20261222T195832`)

| Entity | Rows | Primary / Composite Key | Medallion Scope |
|---|---:|---|---|
| `sku_master` | 6 | `sku_id` | Raw → Silver → Gold |
| `store_master` | 800 | `store_id` | Raw → Silver → Gold |
| `store_fixture_survey` | 800 | `store_id` | Raw → Silver → Gold |
| `store_location_context` | 800 | `store_id` | Raw → Silver → Gold |
| `store_market_context` | 800 | `store_id` | Raw → Silver → Gold |
| `sales_weekly` | 347,360 | `(store_id, sku_id, week_start_date)` | Raw → Silver → Gold |
| `inventory_snapshot` | 3,340 | `(store_id, sku_id)` | Raw → Silver → Gold |
| `ground_truth` | 800 | `store_id` | **Isolated Raw/Eval ONLY (excluded from commercial Silver & Gold)** |

---

## 2. Medallion Layer Rules

| Layer | Rules & Guardrails |
|---|---|
| **Raw (`pg_raw_*`)** | Upload latest `data/raw/` snapshot (`run_id=seed42_20261222T195832`) and `_manifest.json` to dev GCS bucket. Composer DAG loads all 8 NDJSON feeds into BigQuery Raw tables tagged with `_run_id` and `_ingested_at_utc`. Idempotent by `_run_id` (replace/delete-then-insert per `run_id`). `ground_truth` stored in an isolated raw/eval table. |
| **Silver (`pg_silver_*`)** | Clean, typed, deduplicated tables for the **7 commercial entities only** (strictly excluding `ground_truth`). Enforce key uniqueness, referential integrity (`store_id` in `store_master`, `sku_id` in `sku_master`), ISO `DATE` parsing, and early DQ checks rejecting `volume_cases < 0`, `invoiced_price_per_case_gbp <= 0`, `list_price_gbp <= 0`, or `units_on_hand_count < 0`. |
| **Gold (`pg_gold_*`)** | Reads **exclusively from Silver** (no Raw-to-Gold shortcuts, zero `ground_truth` references):<br>1. `gold_weekly_sales_promo` — grain `(store_id, sku_id, week_start_date)` (347,360 rows): enriched with `sales_region`, `retail_banner`, `brand_name`, `sku_name`, `gross_revenue_gbp`, `list_revenue_gbp`, `promo_volume_cases`, `promo_week_flag`, and `supply_constrained_flag`, enabling safe slicing by week/region/banner/brand/SKU and exact `COUNT(DISTINCT)` of supply-constrained store-weeks (407) without double-counting.<br>2. `gold_store_360_stock_health` — grain `(store_id, sku_id)` via 1:1 `LEFT JOIN`s from `store_master` (800 stores) to fixture/location/market context and 1:N `LEFT JOIN` to `inventory_snapshot` (nullable `sku_id`), exposing `is_aging_stock_flag` (`avg_stock_age_days > 28`) and store-level `aging_sku_count` (store-level aggregations must deduplicate by `store_id`). |

---

## 3. Requirements (`R-01` – `R-11`)

| ID | Requirement | Acceptance Criterion | Verification |
|---|---|---|---|
| **R-01** | Upload latest raw snapshot (`run_id=seed42_20261222T195832`) for all 8 entities + `_manifest.json` to dev GCS bucket. | Unit tests validate upload script/manifest logic; live GCS check confirms all 8 NDJSON files + `_manifest.json` exist with exact byte sizes. | `unit-test` |
| **R-02** | Build Cloud Composer DAG loading all 8 GCS NDJSON feeds into BigQuery Raw tables with `_run_id` and `_ingested_at_utc`. | DAG passes Airflow validation, targets only `dev-gtmserver-lz` `pg_*` datasets, and loads 354,706 total rows. | `dag-validation` |
| **R-03** | Enforce strict idempotency by `run_id` across Raw, Silver, and Gold. | Running the pipeline twice for `run_id=seed42_20261222T195832` yields identical row counts and £83,122,231.22 gross revenue with 0 duplicates. | `sql-assertion` |
| **R-04** | Build deduplicated, typed Silver tables for the 7 commercial entities with `store_id`/`sku_id` referential integrity. | Zero duplicate keys and zero orphan `store_id`/`sku_id` records across all 7 Silver tables. | `sql-assertion` |
| **R-05** | Enforce Silver DQ checks catching negative cases, zero/negative prices, negative stock, and negative stock age early. | Automated DQ assertions fail if `volume_cases < 0`, `invoiced_price_per_case_gbp <= 0`, `list_price_gbp <= 0`, `units_on_hand_count < 0`, or `avg_stock_age_days < 0`. | `sql-assertion` |
| **R-06** | Strictly isolate `ground_truth` from all commercial Silver and Gold models, views, and dashboards. | Static check and schema inspection confirm zero references to `ground_truth` or its cluster/archetype columns in commercial Silver/Gold. | `unit-test` |
| **R-07** | Build `gold_weekly_sales_promo` (gross/list revenue, promo volume share %, supply-constrained store-weeks). | Reads only from Silver; reconciles to £83,122,231.22 gross revenue, £93,566,437.20 list revenue, 13.65% promo volume share, 407 supply-constrained store-weeks. | `sql-assertion` |
| **R-08** | Build `gold_store_360_stock_health` (store 360 + chilled fixtures + catchment/market + aging stock `> 28` days). | Covers all 800 stores, 528 stores with `glow_in_chilled_flag = true`, and 646 aging store-SKU rows across 166 stores. | `sql-assertion` |
| **R-09** | Implement automated `Raw → Silver → Gold` reconciliation checks for row counts and revenue totals. | DAG reconciliation task verifies 0% row loss and £0.00 revenue variance between Raw, Silver, and Gold before publishing. | `sql-assertion` |
| **R-10** | Enforce dev/sandbox-only guardrails (`dev-gtmserver-lz`, `pg_*` datasets). | All SQL, DAG, and upload configs reference only `dev-gtmserver-lz` and `pg_*` datasets (zero prod references). | `unit-test` |
| **R-11** | Verify all business acceptance questions against Gold tables via behavioural SQL assertions. | All golden questions (`GQ-01`–`GQ-05`) pass deterministic SQL assertions against dev Gold tables. | `golden-question` |

---

## 4. Golden Questions (`GQ-01` – `GQ-05`)

| ID | Business Question | Expected Facts (Baseline `run_id=seed42_20261222T195832`) |
|---|---|---|
| **GQ-01** | Weekly Calder Glow vs Solara gross & list revenue by region and banner? | Total gross revenue = £83,122,231.22 (±£0.01); total list revenue = £93,566,437.20 (±£0.01); 2 brands across 14 UK regions, 0 NULL keys. |
| **GQ-02** | % of weekly volume on promotion and count of supply-constrained store-weeks? | Overall promo volume share = 13.65% (±0.01 pp); 407 distinct supply-constrained store-weeks. |
| **GQ-03** | Which stores have aging stock (`> 28` days) and which have Glow in chillers? | 646 store-SKU rows with `avg_stock_age_days > 28` across 166 distinct stores; 528 stores with `glow_in_chilled_flag = true`. |
| **GQ-04** | Do Raw, Silver, and Gold reconcile after an idempotent re-run? | `sales_weekly` = 347,360 rows across Raw, Silver, and Gold; £0.00 gross revenue variance. |
| **GQ-05** | Is `ground_truth` excluded from commercial Gold views? | Zero `ground_truth` columns appear in `gold_weekly_sales_promo` or `gold_store_360_stock_health`. |

---

## 5. Open Decisions Deferred to `/cg-design` (ADRs)
1. Target dev GCS bucket name for raw landing in `dev-gtmserver-lz`.
2. Exact `pg_*` BigQuery dataset names for Raw, Silver, Gold, and isolated `ground_truth` evaluation.
3. Target Cloud Composer environment name in `dev-gtmserver-lz` (`europe-west2`).
