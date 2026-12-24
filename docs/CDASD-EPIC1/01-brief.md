# Ticket Brief: CDASD-EPIC1

**Title:** Epic 1 — Connect & Model: Automating Calder Drinks Weekly Commercial Dashboards  
**Type:** `source-onboarding` (Project-tier Epic)  
**Jira Project:** `CDASD`  
**Created:** 2026-12-24

## 1. Problem Statement
Calder Drinks' commercial and supply-chain data (~800 UK stores across two brands: **Calder Glow** and **Solara**) is currently siloed across 8 separate weekly NDJSON dumps (`sku_master`, `store_master`, `store_fixture_survey`, `store_location_context`, `store_market_context`, `sales_weekly`, `inventory_snapshot`, `ground_truth`) plus a run manifest. Analysts manually stitch these files together in spreadsheets every Monday morning to refresh executive dashboards. This process is slow, error-prone, and breaks whenever a file arrives late or a batch is re-run.

## 2. Agreed Direction
Build an automated, idempotent **BigQuery Medallion data platform (Raw → Silver → Gold)** in `dev-gtmserver-lz` orchestrated by **Cloud Composer**, starting from the latest snapshot gathered in `data/raw/` (`run_id=seed42_20261222T195832`; upstream ingestion is out of scope):

1. **GCS Raw Landing:** Upload the latest `data/raw/` NDJSON snapshot and `_manifest.json` to a dev GCS bucket.
2. **Composer DAG → BigQuery Raw:** Automated weekly DAG loading GCS NDJSON files into BigQuery Raw tables, idempotent by `run_id`.
3. **Silver Layer & DQ:** Deduplicated, standardised tables with aligned `store_id`/`sku_id` keys and early DQ checks catching bad numbers (negative cases, zero/negative prices).
4. **Gold Layer (Business Consumption):**
   - **Weekly Sales & Promo Dashboard:** gross revenue (`volume_cases × invoiced_price_per_case_gbp`), list revenue (`volume_cases × list_price_gbp`), promo volume share %, and supply-constrained store-weeks by week, region, retail banner, brand, and SKU.
   - **Store 360 & Stock Health View:** store attributes + chilled fixture placement + catchment/market context + aging stock flag (`avg_stock_age_days > 28`).
5. **Ground Truth Isolation:** Keep `ground_truth` strictly separated for future ML segmentation evaluation (Epic 3) — never mix into commercial dashboards or analytics features.

## 3. Constraints & Guardrails
- **Dev/sandbox ONLY:** GCP project `dev-gtmserver-lz` and `pg_*` datasets. Never touch production.
- **Ingestion out of scope:** Use the latest pre-gathered snapshot in `data/raw/` (`run_id=seed42_20261222T195832`).
- **Idempotency:** Re-running the same `run_id` must produce identical totals with zero double-counting.
- **Reconciliation:** Automated DQ checks must reconcile row counts and key revenue totals across `Raw → Silver → Gold` before publishing.
- **Data isolation:** `ground_truth` must not be exposed in commercial dashboards or analytics features.

## 4. Acceptance Criteria (Business Questions)
- Weekly Calder Glow vs Solara revenue can be queried accurately by region and retail banner.
- Weekly promo volume share % and count of supply-constrained store-weeks are accurately reported.
- Stores with aging stock (`> 28` days) and stores with Calder Glow in chillers are accurately identified.
- Re-running the pipeline for `run_id=seed42_20261222T195832` produces identical row counts and revenue totals.

## 5. Open Questions (to resolve during `/cg-spec` / `/cg-design`)
- Target dev GCS bucket name for raw landing in `dev-gtmserver-lz`.
- Target `pg_*` BigQuery dataset names for Raw, Silver, Gold, and isolated `ground_truth`.
- Target Cloud Composer environment name in `dev-gtmserver-lz` (`europe-west2`).

---

## 6. Proposed Jira Structure (`CDASD`)

### Top-Level Epic
- **Epic:** `Epic 1 — Connect & Model: Automating Calder Drinks Weekly Commercial Dashboards`

### Epic-Level Gate Stories (linked to Epic, status: `To Do`)
1. `[Spec] Epic 1 — Connect & Model: Automating Calder Drinks Weekly Commercial Dashboards`
2. `[Design / ADRs] Epic 1 — Connect & Model: Automating Calder Drinks Weekly Commercial Dashboards`
3. `[Implementation Plan] Epic 1 — Connect & Model: Automating Calder Drinks Weekly Commercial Dashboards`

### High-Level Draft Delivery Stories (linked to Epic, status: `To Do`)
1. `Upload latest Calder Drinks raw snapshots to dev GCS bucket`
2. `Build idempotent Composer DAG to load GCS NDJSON feeds into BigQuery Raw layer`
3. `Build Silver layer transformations and data quality checks`
4. `Build Gold layer Weekly Sales & Promo and Store 360 & Stock Health views`
5. `Implement end-to-end Raw -> Silver -> Gold reconciliation and business question verification`
