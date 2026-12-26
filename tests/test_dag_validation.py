"""Unit tests for dags/calder_drinks_medallion_weekly.py (U2.2 / CDASD-25)."""

from __future__ import annotations

from collections import deque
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
    assert len(order) == 20  # 1 + 8 + 7 + 1 + 2 + 1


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
    load_raw_ids = {tid for tid in dag.task_dict if tid.startswith("load_raw.")}
    build_silver_ids = {tid for tid in dag.task_dict if tid.startswith("build_silver.")}
    build_gold_ids = {tid for tid in dag.task_dict if tid.startswith("build_gold.")}

    # validate_manifest >> load_raw
    assert dag.task_dict["validate_manifest"].upstream_task_ids == set()
    assert dag.task_dict["validate_manifest"].downstream_task_ids == load_raw_ids

    # load_raw >> build_silver
    for tid in load_raw_ids:
        assert dag.task_dict[tid].upstream_task_ids == {"validate_manifest"}
        assert dag.task_dict[tid].downstream_task_ids == build_silver_ids

    # build_silver >> silver_dq_checks
    for tid in build_silver_ids:
        assert dag.task_dict[tid].upstream_task_ids == load_raw_ids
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


def test_load_raw_entities_and_ground_truth_isolation() -> None:
    dag = dag_mod.dag
    load_raw_tasks = {
        tid: task for tid, task in dag.task_dict.items() if tid.startswith("load_raw.")
    }
    assert len(load_raw_tasks) == 8

    for entity in dag_mod.COMMERCIAL_ENTITIES:
        tid = f"load_raw.load_raw_{entity}"
        assert tid in load_raw_tasks
        task = load_raw_tasks[tid]
        assert task.target_dataset == "pg_raw_calder"
        assert task.target_table == f"pg_raw_calder.raw_{entity}"
        assert task.sql_path == "sql/raw/load_raw_entity.sql"

    gt_task = load_raw_tasks["load_raw.load_raw_ground_truth"]
    assert gt_task.target_dataset == "pg_eval_calder"
    assert gt_task.target_table == "pg_eval_calder.raw_ground_truth"
    assert gt_task.sql_path == "sql/raw/load_ground_truth_eval.sql"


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

    gold_tasks = {
        tid: task for tid, task in dag.task_dict.items() if tid.startswith("build_gold.")
    }
    assert len(gold_tasks) == 2
    for model in ("gold_weekly_sales_promo", "gold_store_360_stock_health"):
        tid = f"build_gold.gold_{model}"
        assert tid in gold_tasks
        assert gold_tasks[tid].target_dataset == "pg_gold_calder"
        assert gold_tasks[tid].sql_path == f"sql/gold/{model}.sql"

    assert dag.task_dict["silver_dq_checks"].sql_path == "sql/dq/silver_dq_checks.sql"
    assert (
        dag.task_dict["reconcile_raw_silver_gold"].sql_path
        == "sql/dq/reconcile_raw_silver_gold.sql"
    )


def test_validate_manifest_payload() -> None:
    valid_manifest = {"entities": list(dag_mod.ALL_ENTITIES)}
    result = dag_mod.validate_manifest_payload(valid_manifest)
    assert result["entity_count"] == 8

    incomplete_manifest = {"entities": list(dag_mod.COMMERCIAL_ENTITIES)}
    with pytest.raises(ValueError, match="ground_truth"):
        dag_mod.validate_manifest_payload(incomplete_manifest)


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
