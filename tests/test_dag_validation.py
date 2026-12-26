"""Unit tests for dags/calder_drinks_medallion_weekly.py (U2.2 / CDASD-25)."""

from __future__ import annotations

from collections import deque
import json
from pathlib import Path
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import dags.calder_drinks_medallion_weekly as dag_mod


def _topological_sort(dag) -> list[str]:
    """Return topological ordering of task_ids; raises AssertionError on cycles."""
    in_degree = {tid: len(task.upstream_task_ids) for tid, task in dag.task_dict.items()}
    queue = deque(sorted(tid for tid, deg in in_degree.items() if deg == 0))
    order: list[str] = []

    while queue:
        tid = queue.popleft()
        order.append(tid)
        for downstream in sorted(dag.task_dict[tid].downstream_task_ids):
            in_degree[downstream] -= 1
            if in_degree[downstream] == 0:
                queue.append(downstream)

    assert len(order) == len(dag.task_dict), "Cycle detected in DAG!"
    return order


def test_dag_imports_cleanly_and_is_acyclic() -> None:
    dag = dag_mod.dag
    assert dag is not None
    order = _topological_sort(dag)
    # 1 validate_manifest + 16 load_raw (8 stage + 8 load) + 7 silver + 1 dq + 2 gold + 1 reconcile
    assert len(order) == 28


def test_dag_metadata_and_schedule() -> None:
    dag = dag_mod.dag
    assert dag.dag_id == "calder_drinks_medallion_weekly"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    schedule = getattr(dag, "schedule", getattr(dag, "schedule_interval", None))
    assert schedule == "0 5 * * 1"
    assert "run_id" in dag.params
    run_id_param = dag.params["run_id"]
    default_val = getattr(run_id_param, "default", run_id_param)
    assert default_val == "seed42_20261222T195832"


def test_exact_stage_dependency_order() -> None:
    dag = dag_mod.dag
    stage_ids = {tid for tid in dag.task_dict if tid.startswith("load_raw.stage_")}
    load_ids = {tid for tid in dag.task_dict if tid.startswith("load_raw.load_")}
    build_silver_ids = {tid for tid in dag.task_dict if tid.startswith("build_silver.")}
    build_gold_ids = {tid for tid in dag.task_dict if tid.startswith("build_gold.")}

    # validate_manifest >> load_raw (roots = stage_*)
    assert dag.task_dict["validate_manifest"].upstream_task_ids == set()
    assert dag.task_dict["validate_manifest"].downstream_task_ids == stage_ids

    # stage_<entity> >> load_<entity> >> build_silver
    for entity in dag_mod.ALL_ENTITIES:
        stage_tid = f"load_raw.stage_{entity}"
        load_tid = f"load_raw.load_{entity}"
        assert dag.task_dict[stage_tid].upstream_task_ids == {"validate_manifest"}
        assert dag.task_dict[stage_tid].downstream_task_ids == {load_tid}
        assert dag.task_dict[load_tid].upstream_task_ids == {stage_tid}
        assert dag.task_dict[load_tid].downstream_task_ids == build_silver_ids

    # build_silver >> silver_dq_checks
    for tid in build_silver_ids:
        assert dag.task_dict[tid].upstream_task_ids == load_ids
        assert dag.task_dict[tid].downstream_task_ids == {"silver_dq_checks"}

    # silver_dq_checks >> build_gold
    assert dag.task_dict["silver_dq_checks"].upstream_task_ids == build_silver_ids
    assert dag.task_dict["silver_dq_checks"].downstream_task_ids == build_gold_ids

    # build_gold >> reconcile_raw_silver_gold
    for tid in build_gold_ids:
        assert dag.task_dict[tid].upstream_task_ids == {"silver_dq_checks"}
        assert dag.task_dict[tid].downstream_task_ids == {"reconcile_raw_silver_gold"}

    assert dag.task_dict["reconcile_raw_silver_gold"].upstream_task_ids == build_gold_ids
    assert dag.task_dict["reconcile_raw_silver_gold"].downstream_task_ids == set()


def test_load_raw_staging_and_rendered_sql_with_europe_west2() -> None:
    dag = dag_mod.dag
    stage_tasks = {
        tid: task for tid, task in dag.task_dict.items() if tid.startswith("load_raw.stage_")
    }
    load_tasks = {
        tid: task for tid, task in dag.task_dict.items() if tid.startswith("load_raw.load_")
    }
    assert len(stage_tasks) == 8
    assert len(load_tasks) == 8

    for entity in dag_mod.COMMERCIAL_ENTITIES:
        stage_task = stage_tasks[f"load_raw.stage_{entity}"]
        assert stage_task.write_disposition == "WRITE_TRUNCATE"
        assert stage_task.source_format == "NEWLINE_DELIMITED_JSON"
        assert stage_task.autodetect is True
        assert stage_task.location == "europe-west2"
        assert stage_task.source_objects == [
            f"calder_drinks/{entity}/run_id={{{{ params.run_id }}}}/part-0000.json"
        ]
        assert (
            stage_task.destination_project_dataset_table
            == f"dev-gtmserver-lz.pg_raw_calder._stg_{entity}"
        )

        load_task = load_tasks[f"load_raw.load_{entity}"]
        assert load_task.target_dataset == "pg_raw_calder"
        assert load_task.target_table == f"pg_raw_calder.raw_{entity}"
        assert load_task.sql_path == "sql/raw/load_raw_entity.sql"
        assert load_task.location == "europe-west2"

        query_cfg = load_task.configuration["query"]
        assert query_cfg["parameterMode"] == "NAMED"
        sql_text = query_cfg["query"]
        assert "DELETE FROM" in sql_text
        assert "INSERT INTO" in sql_text
        assert f"`dev-gtmserver-lz.pg_raw_calder.raw_{entity}`" in sql_text
        assert "{{ entity }}" not in sql_text
        assert "{{ project_id" not in sql_text
        assert "{{ raw_dataset" not in sql_text

    # Ground truth isolation -> pg_eval_calder
    gt_stage = stage_tasks["load_raw.stage_ground_truth"]
    assert gt_stage.write_disposition == "WRITE_TRUNCATE"
    assert gt_stage.location == "europe-west2"
    assert gt_stage.source_objects == [
        "calder_drinks/ground_truth/run_id={{ params.run_id }}/part-0000.json"
    ]
    assert (
        gt_stage.destination_project_dataset_table
        == "dev-gtmserver-lz.pg_eval_calder._stg_ground_truth"
    )

    gt_load = load_tasks["load_raw.load_ground_truth"]
    assert gt_load.target_dataset == "pg_eval_calder"
    assert gt_load.target_table == "pg_eval_calder.raw_ground_truth"
    assert gt_load.sql_path == "sql/raw/load_ground_truth_eval.sql"
    assert gt_load.location == "europe-west2"
    gt_sql = gt_load.configuration["query"]["query"]
    assert gt_load.configuration["query"]["parameterMode"] == "NAMED"
    assert "DELETE FROM" in gt_sql
    assert "INSERT INTO" in gt_sql
    assert "`dev-gtmserver-lz.pg_eval_calder.raw_ground_truth`" in gt_sql
    assert "{{ project_id" not in gt_sql
    assert "{{ eval_dataset" not in gt_sql


def test_build_silver_excludes_ground_truth_and_build_gold_has_two_models() -> None:
    dag = dag_mod.dag
    silver_tasks = {
        tid: task for tid, task in dag.task_dict.items() if tid.startswith("build_silver.")
    }
    assert len(silver_tasks) == 7
    assert all("ground_truth" not in tid for tid in silver_tasks)
    for entity in dag_mod.COMMERCIAL_ENTITIES:
        tid = f"build_silver.silver_{entity}"
        assert tid in silver_tasks
        assert silver_tasks[tid].target_dataset == "pg_silver_calder"
        assert silver_tasks[tid].sql_path == f"sql/silver/{entity}.sql"
        assert silver_tasks[tid].location == "europe-west2"

    gold_tasks = {
        tid: task for tid, task in dag.task_dict.items() if tid.startswith("build_gold.")
    }
    assert len(gold_tasks) == 2
    for model in ("gold_weekly_sales_promo", "gold_store_360_stock_health"):
        tid = f"build_gold.gold_{model}"
        assert tid in gold_tasks
        assert gold_tasks[tid].target_dataset == "pg_gold_calder"
        assert gold_tasks[tid].sql_path == f"sql/gold/{model}.sql"
        assert gold_tasks[tid].location == "europe-west2"

    assert dag.task_dict["silver_dq_checks"].sql_path == "sql/dq/silver_dq_checks.sql"
    assert dag.task_dict["silver_dq_checks"].location == "europe-west2"
    assert (
        dag.task_dict["reconcile_raw_silver_gold"].sql_path
        == "sql/dq/reconcile_raw_silver_gold.sql"
    )
    assert dag.task_dict["reconcile_raw_silver_gold"].location == "europe-west2"


def test_validate_manifest_task_validates_list_of_dicts_and_rejects_bad_run_id() -> None:
    run_id = "seed42_20261222T195832"
    manifest_payload = {
        "run_id": run_id,
        "entities": [
            {"entity": entity, "rows": 100, "sha256": "abc"}
            for entity in dag_mod.ALL_ENTITIES
        ],
    }

    seen: dict[str, str] = {}

    def fake_reader(bucket: str, obj: str) -> str:
        seen["bucket"] = bucket
        seen["object"] = obj
        return json.dumps(manifest_payload)

    result = dag_mod.validate_manifest_task(
        run_id=run_id,
        gcs_bucket="dev-gtmserver-lz-calder-raw",
        manifest_reader=fake_reader,
    )
    assert seen["object"] == f"calder_drinks/_manifests/run_id={run_id}/_manifest.json"
    assert result["entity_count"] == 8
    assert result["run_id"] == run_id

    # Reject path traversal / invalid run_id
    for bad_run_id in ("../bad", "run/id", "bad run", ""):
        with pytest.raises(ValueError, match="Invalid run_id"):
            dag_mod.validate_manifest_task(run_id=bad_run_id, manifest_reader=fake_reader)

    # Reject missing ground_truth
    incomplete = {"run_id": run_id, "entities": [{"entity": e} for e in dag_mod.COMMERCIAL_ENTITIES]}
    with pytest.raises(ValueError, match="ground_truth"):
        dag_mod.validate_manifest_payload(incomplete, expected_run_id=run_id)


@pytest.mark.parametrize("bad_project", ["prod-gtmserver-lz", "staging-project", ""])
def test_dev_guardrail_rejects_non_dev_project(bad_project: str) -> None:
    with pytest.raises(ValueError, match="Dev-only guardrail violation"):
        dag_mod.build_dag(project_id=bad_project)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"raw_dataset": "raw_calder"},
        {"eval_dataset": "eval_calder"},
        {"silver_dataset": "prod_silver_calder"},
        {"gold_dataset": "gold_calder"},
    ],
)
def test_dev_guardrail_rejects_non_pg_datasets(kwargs: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="Dev-only guardrail violation"):
        dag_mod.build_dag(**kwargs)
