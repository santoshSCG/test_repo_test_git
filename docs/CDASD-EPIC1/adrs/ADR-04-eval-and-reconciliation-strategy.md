# ADR-04: Testing, Reconciliation & Behavioural Evaluation Strategy

- **Status:** Proposed
- **Date:** 2026-12-25
- **Epic / Gate:** `CDASD-14` / `CDASD-16` (`CDASD-EPIC1`)
- **Mapped Requirements:** `R-03`, `R-05`, `R-09`, `R-11`

## Context
The pipeline must prove idempotency (`R-03`), early DQ enforcement (`R-05`), `Raw → Silver → Gold` reconciliation (`R-09`), and accurate answers to all 5 Golden Questions (`GQ-01`–`GQ-05`, `R-11`) before publishing to dashboards.

## Options Considered
1. **Option A (Recommended): Two-tier automated verification (Local CI unit/DAG/SQL tests + Dev BigQuery behavioural evals)**
   - *Pros:* Fast local feedback without cloud spend; deterministic regression suite for every PR; live dev BigQuery verification of `GQ-01`–`GQ-05` via `eval-bigquery-sql` (`behavioural-eval`).
   - *Cons:* Requires maintaining both synthetic local test fixtures and dev BigQuery SQL assertions.
2. **Option B: Live BigQuery integration tests only**
   - *Pros:* Single test surface.
   - *Cons:* Slow feedback loop; requires active GCP auth for every local check.

## Decision
Adopt **Option A: Two-tier automated verification**:
1. **Local CI Tier (`pytest`):**
   - Upload script & manifest checksum unit tests (`R-01`).
   - Airflow DAG parse, task-dependency, and dev-only guardrail (`dev-gtmserver-lz`, `pg_*`) validation (`R-02`, `R-10`).
   - Static `ground_truth` isolation and no-Raw-to-Gold medallion layering checks (`R-06`).
   - Edge-case DQ SQL logic tests (synthetic negative cases, zero prices, duplicate keys, negative stock age) (`R-03`, `R-04`, `R-05`).
2. **Dev BigQuery Behavioural Eval Tier (`eval-bigquery-sql`):**
   - Execute deterministic SQL assertions for `GQ-01` through `GQ-05` against `dev-gtmserver-lz.pg_gold_calder.*` and `pg_raw_calder.*` (`R-07`, `R-08`, `R-09`, `R-11`).
   - Verify idempotency by running `run_id=seed42_20261222T195832` twice and asserting `347,360` rows and `£83,122,231.22` gross revenue with `£0.00` variance.

## Dev Cost Estimate
- Local CI tier: `$0.00`.
- Dev BigQuery eval tier: `< $0.02/run` (all queries dry-run validated under `10 GiB`).
