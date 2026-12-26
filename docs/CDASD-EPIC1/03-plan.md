# Implementation Plan: CDASD-EPIC1 (`CDASD-14` / Gate `CDASD-17`)

**Epic:** Epic 1 — Connect & Model: Automating Calder Drinks Weekly Commercial Dashboards  
**Spec:** `docs/CDASD-EPIC1/02-spec.md` (`R-01`–`R-11`, `GQ-01`–`GQ-05`)  
**ADRs:** `ADR-01` through `ADR-04` (`docs/CDASD-EPIC1/adrs/`)  
**Created:** 2026-12-25

---

## Sections & Work Units (5 Sections, 7 Single-Session Units)

| Section | Jira Story | Unit ID | Type | Requirements | Dependencies | Allowed Files | Done Criterion |
|---|---|---|---|---|---|---|---|
| **S1:** GCS Raw Landing & Dev Guardrails | `CDASD-18` | **U1.1** | `data-ingestion` | `R-01`, `R-10` | — | `scripts/upload_raw_to_gcs.py`, `tests/test_upload_raw_to_gcs.py` | Unit tests pass validating 8 entities + `_manifest.json` and rejecting non-dev/non-allowlisted targets. |
| **S2:** BigQuery Raw Load & Composer DAG | `CDASD-19` | **U2.1** | `sql-transform` | `R-02`, `R-03`, `R-06`, `R-10` | — | `sql/raw/load_raw_entity.sql`, `sql/raw/load_ground_truth_eval.sql`, `tests/test_raw_sql_templates.py` | Unit tests pass verifying `_run_id` DELETE/INSERT idempotency, `_ingested_at_utc`, and `pg_eval_calder` routing. |
| **S2:** BigQuery Raw Load & Composer DAG | `CDASD-19` | **U2.2** | `orchestration-dag` | `R-02`, `R-03`, `R-09`, `R-10` | `U1.1`, `U2.1` | `dags/calder_drinks_medallion_weekly.py`, `tests/test_dag_validation.py` | DAG parse/validation tests pass with TaskGroup order, `catchup=False`, and dev-only guardrails. |
| **S3:** Silver Layer & Data Quality | `CDASD-20` | **U3.1** | `sql-transform` | `R-03`, `R-04`, `R-06`, `R-10` | `U2.1` | `sql/silver/*.sql` (7 commercial entities) | All 7 Silver models filter `WHERE _run_id = @run_id`, deduplicate on PKs, cast DATEs, zero `ground_truth` refs. |
| **S3:** Silver Layer & Data Quality | `CDASD-20` | **U3.2** | `data-quality` | `R-04`, `R-05`, `R-06` | `U3.1` | `sql/dq/silver_dq_checks.sql`, `tests/test_silver_dq_and_isolation.py` | Tests prove DQ catches duplicates, orphans, negative cases/stock/age, `<= 0` prices, and `ground_truth` leakage. |
| **S4:** Gold Layer Business Views | `CDASD-21` | **U4.1** | `sql-transform` | `R-06`, `R-07`, `R-08`, `R-10` | `U3.1`, `U3.2` | `sql/gold/gold_weekly_sales_promo.sql`, `sql/gold/gold_store_360_stock_health.sql`, `tests/test_gold_models.py` | Tests verify Silver-only reads, exact grains, gross/list revenue, and `is_aging_stock_flag` (`> 28` days). |
| **S5:** Reconciliation & Behavioural Evals | `CDASD-22` | **U5.1** | `test-and-eval` | `R-03`, `R-09`, `R-11` | `U2.2`, `U4.1` | `sql/dq/reconcile_raw_silver_gold.sql`, `evals/golden_questions.yaml`, `sql/evals/gq_01_to_05.sql`, `tests/test_reconciliation_and_evals.py` | Tests validate dynamic `Raw → Silver → Gold` reconciliation (`£0.00` variance) and all 5 golden questions (`GQ-01`–`GQ-05`). |

---

## Execution & Gate Policy
- Every unit executes in a fresh `builder` session scoped strictly to `allowed_files`, followed by automated checks (`pytest`, `scope_check.py`, `test_tamper.py`, `secret_scan.py`) and an independent `reviewer` subagent (`review.json`).
- **Gate 1 (`approve-plan`):** Human approval required before committing `03-plan.md`, transitioning `CDASD-17` to **Done**, or starting `/cg-breakdown` / `/cg-build-wave`.
