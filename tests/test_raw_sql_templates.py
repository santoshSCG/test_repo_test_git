"""Unit tests for BigQuery raw SQL load templates (U2.1 / CDASD-24)."""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
COMMERCIAL_SQL_PATH = REPO_ROOT / "sql" / "raw" / "load_raw_entity.sql"
EVAL_SQL_PATH = REPO_ROOT / "sql" / "raw" / "load_ground_truth_eval.sql"

COMMERCIAL_ENTITIES = (
    "sku_master",
    "store_master",
    "store_fixture_survey",
    "store_location_context",
    "store_market_context",
    "sales_weekly",
    "inventory_snapshot",
)


def _read_sql(path: Path) -> str:
    return path.read_text(encoding="utf-8")


@pytest.mark.parametrize("sql_path", [COMMERCIAL_SQL_PATH, EVAL_SQL_PATH])
def test_sql_templates_exist_and_non_empty(sql_path: Path) -> None:
    assert sql_path.is_file(), f"Missing SQL template: {sql_path}"
    content = _read_sql(sql_path).strip()
    assert len(content) > 0, f"SQL template is empty: {sql_path}"


@pytest.mark.parametrize("sql_path", [COMMERCIAL_SQL_PATH, EVAL_SQL_PATH])
def test_idempotent_delete_precedes_insert(sql_path: Path) -> None:
    sql = _read_sql(sql_path)

    create_match = re.search(r"\bCREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\b", sql, re.IGNORECASE)
    delete_match = re.search(
        r"\bDELETE\s+FROM\b[\s\S]*?\bWHERE\s+_run_id\s*=\s*@run_id\b",
        sql,
        re.IGNORECASE,
    )
    insert_match = re.search(r"\bINSERT\s+INTO\b", sql, re.IGNORECASE)

    assert create_match is not None, f"Missing CREATE TABLE IF NOT EXISTS in {sql_path.name}"
    assert delete_match is not None, f"Missing DELETE ... WHERE _run_id = @run_id in {sql_path.name}"
    assert insert_match is not None, f"Missing INSERT INTO in {sql_path.name}"
    assert delete_match.start() < insert_match.start(), (
        f"DELETE must precede INSERT in {sql_path.name}"
    )


@pytest.mark.parametrize("sql_path", [COMMERCIAL_SQL_PATH, EVAL_SQL_PATH])
def test_metadata_columns_injected(sql_path: Path) -> None:
    sql = _read_sql(sql_path)
    assert re.search(r"@run_id\s+AS\s+_run_id\b", sql, re.IGNORECASE), (
        f"Missing '@run_id AS _run_id' in {sql_path.name}"
    )
    assert re.search(r"CURRENT_TIMESTAMP\(\)\s+AS\s+_ingested_at_utc\b", sql, re.IGNORECASE), (
        f"Missing 'CURRENT_TIMESTAMP() AS _ingested_at_utc' in {sql_path.name}"
    )


def test_commercial_template_targets_raw_and_excludes_eval() -> None:
    sql = _read_sql(COMMERCIAL_SQL_PATH)
    assert "pg_raw_calder" in sql
    assert "raw_{{ entity }}" in sql
    assert "_stg_{{ entity }}" in sql
    for entity in COMMERCIAL_ENTITIES:
        assert entity in sql, f"Expected commercial entity {entity} documented in template"
    assert "ground_truth" not in sql.lower()
    assert "pg_eval_calder" not in sql.lower()


def test_eval_template_strictly_isolated_to_pg_eval_calder() -> None:
    sql = _read_sql(EVAL_SQL_PATH)
    assert "pg_eval_calder" in sql
    assert "raw_ground_truth" in sql
    assert "_stg_ground_truth" in sql
    for forbidden_dataset in ("pg_raw_calder", "pg_silver_calder", "pg_gold_calder"):
        assert forbidden_dataset not in sql.lower(), (
            f"Eval template must never reference {forbidden_dataset}"
        )


@pytest.mark.parametrize("sql_path", [COMMERCIAL_SQL_PATH, EVAL_SQL_PATH])
def test_dev_only_project_guardrail(sql_path: Path) -> None:
    sql = _read_sql(sql_path)
    assert "dev-gtmserver-lz" in sql
    assert not re.search(r"\bprod[-_]", sql, re.IGNORECASE), (
        f"Prod project reference found in {sql_path.name}"
    )


def test_sqlite_simulation_idempotent_rerun_no_duplicates() -> None:
    """Prove DELETE WHERE _run_id + INSERT produces zero duplicates on rerun."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute(
            "CREATE TABLE stg_sku_master (sku_id TEXT NOT NULL, sku_name TEXT NOT NULL)"
        )
        conn.execute(
            """
            CREATE TABLE raw_sku_master (
                sku_id TEXT NOT NULL,
                sku_name TEXT NOT NULL,
                _run_id TEXT NOT NULL,
                _ingested_at_utc TEXT NOT NULL
            )
            """
        )

        def run_idempotent_load(run_id: str, rows: list[tuple[str, str]]) -> None:
            conn.execute("DELETE FROM stg_sku_master")
            conn.executemany("INSERT INTO stg_sku_master (sku_id, sku_name) VALUES (?, ?)", rows)
            with conn:
                conn.execute("DELETE FROM raw_sku_master WHERE _run_id = ?", (run_id,))
                conn.execute(
                    """
                    INSERT INTO raw_sku_master (sku_id, sku_name, _run_id, _ingested_at_utc)
                    SELECT sku_id, sku_name, ? AS _run_id, CURRENT_TIMESTAMP AS _ingested_at_utc
                    FROM stg_sku_master
                    """,
                    (run_id,),
                )

        batch_1 = [("SKU-001", "Widget A"), ("SKU-002", "Widget B")]
        run_idempotent_load("run-2026-12-26-01", batch_1)
        first_count = conn.execute("SELECT COUNT(*) FROM raw_sku_master").fetchone()[0]
        assert first_count == 2

        # Re-run same _run_id: must yield identical row count and zero duplicates
        run_idempotent_load("run-2026-12-26-01", batch_1)
        rerun_count = conn.execute("SELECT COUNT(*) FROM raw_sku_master").fetchone()[0]
        distinct_count = conn.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT sku_id, _run_id FROM raw_sku_master)"
        ).fetchone()[0]
        assert rerun_count == first_count == 2
        assert distinct_count == 2

        # Subsequent distinct _run_id appends cleanly without removing prior run
        batch_2 = [("SKU-001", "Widget A"), ("SKU-003", "Widget C")]
        run_idempotent_load("run-2026-12-26-02", batch_2)
        total_count = conn.execute("SELECT COUNT(*) FROM raw_sku_master").fetchone()[0]
        assert total_count == 4
    finally:
        conn.close()
