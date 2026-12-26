-- =============================================================================
-- Parameterised BigQuery Raw Entity Load Template (R-02, R-03, R-10)
-- =============================================================================
-- Supported commercial entities (7):
--   sku_master, store_master, store_fixture_survey, store_location_context,
--   store_market_context, sales_weekly, inventory_snapshot
--
-- Defaults (dev-only allowlist):
--   project_id  : dev-gtmserver-lz
--   raw_dataset : pg_raw_calder
--
-- Query parameters:
--   @run_id (STRING) : deterministic pipeline run identifier
-- =============================================================================

CREATE TABLE IF NOT EXISTS `{{ project_id | default('dev-gtmserver-lz') }}.{{ raw_dataset | default('pg_raw_calder') }}.raw_{{ entity }}` AS
SELECT
  stg.*,
  CAST(NULL AS STRING) AS _run_id,
  CAST(NULL AS TIMESTAMP) AS _ingested_at_utc
FROM `{{ project_id | default('dev-gtmserver-lz') }}.{{ raw_dataset | default('pg_raw_calder') }}._stg_{{ entity }}` AS stg
WHERE FALSE;

BEGIN TRANSACTION;

DELETE FROM `{{ project_id | default('dev-gtmserver-lz') }}.{{ raw_dataset | default('pg_raw_calder') }}.raw_{{ entity }}`
WHERE _run_id = @run_id;

INSERT INTO `{{ project_id | default('dev-gtmserver-lz') }}.{{ raw_dataset | default('pg_raw_calder') }}.raw_{{ entity }}`
SELECT
  stg.*,
  @run_id AS _run_id,
  CURRENT_TIMESTAMP() AS _ingested_at_utc
FROM `{{ project_id | default('dev-gtmserver-lz') }}.{{ raw_dataset | default('pg_raw_calder') }}._stg_{{ entity }}` AS stg;

COMMIT TRANSACTION;
