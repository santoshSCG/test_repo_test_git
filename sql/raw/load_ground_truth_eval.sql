-- =============================================================================
-- Dedicated BigQuery Ground Truth Eval Load Template (R-06, R-10)
-- =============================================================================
-- Strictly isolated evaluation dataset target:
--   project_id   : dev-gtmserver-lz
--   eval_dataset : pg_eval_calder
--   target_table : raw_ground_truth
--
-- Query parameters:
--   @run_id (STRING) : deterministic pipeline run identifier
-- =============================================================================

CREATE TABLE IF NOT EXISTS `{{ project_id | default('dev-gtmserver-lz') }}.{{ eval_dataset | default('pg_eval_calder') }}.raw_ground_truth` AS
SELECT
  stg.*,
  CAST(NULL AS STRING) AS _run_id,
  CAST(NULL AS TIMESTAMP) AS _ingested_at_utc
FROM `{{ project_id | default('dev-gtmserver-lz') }}.{{ eval_dataset | default('pg_eval_calder') }}._stg_ground_truth` AS stg
WHERE FALSE;

BEGIN TRANSACTION;

DELETE FROM `{{ project_id | default('dev-gtmserver-lz') }}.{{ eval_dataset | default('pg_eval_calder') }}.raw_ground_truth`
WHERE _run_id = @run_id;

INSERT INTO `{{ project_id | default('dev-gtmserver-lz') }}.{{ eval_dataset | default('pg_eval_calder') }}.raw_ground_truth`
SELECT
  stg.*,
  @run_id AS _run_id,
  CURRENT_TIMESTAMP() AS _ingested_at_utc
FROM `{{ project_id | default('dev-gtmserver-lz') }}.{{ eval_dataset | default('pg_eval_calder') }}._stg_ground_truth` AS stg;

COMMIT TRANSACTION;
