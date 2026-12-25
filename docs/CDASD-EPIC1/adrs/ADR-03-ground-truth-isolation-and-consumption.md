# ADR-03: Ground Truth Isolation & Business/Agent Consumption

- **Status:** Proposed
- **Date:** 2026-12-25
- **Epic / Gate:** `CDASD-14` / `CDASD-16` (`CDASD-EPIC1`)
- **Mapped Requirements:** `R-06`, `R-07`, `R-08`, `R-10`

## Context
`ground_truth` contains planted store archetype and Glow/Solara cluster labels for the future ML segmentation pilot (Epic 3). Mixing it into commercial dashboards, BI views, or AI agent datasets would cause data leakage. Commercial dashboards and future Gemini Enterprise agents must consume only curated Gold tables.

## Options Considered
1. **Option A (Recommended): Physical dataset isolation (`pg_eval_calder`) + automated static SQL/schema guard**
   - *Pros:* Hard IAM/dataset boundary; impossible for a BI/agent service account scoped to `pg_gold_calder` to query `ground_truth`; enforced in CI via unit test scanning `sql/silver/` and `sql/gold/`.
   - *Cons:* One extra `pg_eval_calder` dataset to provision in dev.
2. **Option B: Keep `ground_truth` in `pg_raw_calder` and rely on SQL convention**
   - *Pros:* One fewer dataset.
   - *Cons:* Higher risk of accidental joins or IAM over-exposure.

## Decision
Adopt **Option A**:
- Load `ground_truth` exclusively into `pg_eval_calder.raw_ground_truth` (`R-06`, `R-10`).
- Add a deterministic unit test (`tests/test_ground_truth_isolation.py`) asserting zero references to `ground_truth`, `archetype_id`, `archetype_name`, `glow_cluster_id`, `glow_cluster_label`, `solara_cluster_id`, or `solara_cluster_label` in any Silver or Gold SQL model.
- Expose **only** `pg_gold_calder.gold_weekly_sales_promo` and `pg_gold_calder.gold_store_360_stock_health` to commercial dashboards and future Gemini Enterprise agents, with BigQuery table/column descriptions documenting grain and join keys (`store_id`, `sku_id`, `week_start_date`).

## Dev Cost Estimate
- `$0.00` incremental cost (800 rows < 1 MB storage).
