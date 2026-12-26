"""Cloud Composer weekly medallion DAG for Calder Drinks (ADR-01, ADR-02, ADR-03).

Pipeline stage order (R-09):
    validate_manifest >> load_raw >> build_silver >> silver_dq_checks
    >> build_gold >> reconcile_raw_silver_gold

Dev-only guardrail (R-10):
    Enforces allowlisted dev GCP project (``dev-gtmserver-lz``) and ``pg_*``
    BigQuery datasets loaded from ``.cg/overlay/allowlists.yaml`` when present.
"""

from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import re
from typing import Any, Callable, Iterable, Sequence

# ---------------------------------------------------------------------------
# Constants & Medallion Topology
# ---------------------------------------------------------------------------

DAG_ID = "calder_drinks_medallion_weekly"
WEEKLY_SCHEDULE = "0 5 * * 1"
DEFAULT_RUN_ID = "seed42_20261222T195832"
DEFAULT_LOCATION = "europe-west2"

DEFAULT_PROJECT_ID = "dev-gtmserver-lz"
DEFAULT_GCS_BUCKET = "dev-gtmserver-lz-calder-raw"
DEFAULT_RAW_DATASET = "pg_raw_calder"
DEFAULT_EVAL_DATASET = "pg_eval_calder"
DEFAULT_SILVER_DATASET = "pg_silver_calder"
DEFAULT_GOLD_DATASET = "pg_gold_calder"

ALLOWED_DATASET_PREFIX = "pg_"
RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")

COMMERCIAL_ENTITIES: tuple[str, ...] = (
    "sku_master",
    "store_master",
    "store_fixture_survey",
    "store_location_context",
    "store_market_context",
    "sales_weekly",
    "inventory_snapshot",
)

GROUND_TRUTH_ENTITY = "ground_truth"
ALL_ENTITIES: tuple[str, ...] = COMMERCIAL_ENTITIES + (GROUND_TRUTH_ENTITY,)

GOLD_MODELS: tuple[str, ...] = (
    "gold_weekly_sales_promo",
    "gold_store_360_stock_health",
)

REPO_ROOT = Path(__file__).resolve().parents[1]
ALLOWLISTS_PATH = REPO_ROOT / ".cg" / "overlay" / "allowlists.yaml"


# ---------------------------------------------------------------------------
# Airflow imports (fail-closed if Airflow is installed without GCP providers;
# lightweight local fallback shim only when Airflow itself is absent).
# ---------------------------------------------------------------------------

try:  # pragma: no cover - exercised in Cloud Composer runtime
    from airflow import DAG
    from airflow.models.param import Param
    from airflow.operators.python import PythonOperator
    from airflow.utils.task_group import TaskGroup

    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False

if AIRFLOW_AVAILABLE:  # pragma: no cover - fail-closed in Composer
    from airflow.providers.google.cloud.hooks.gcs import GCSHook
    from airflow.providers.google.cloud.operators.bigquery import (
        BigQueryInsertJobOperator,
    )
    from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
        GCSToBigQueryOperator,
    )
else:
    GCSHook = None  # type: ignore[assignment]

    class Param:  # type: ignore[no-redef]
        """Minimal Airflow Param shim for local validation."""

        def __init__(self, default: Any, type: str = "string", description: str = "") -> None:
            self.default = default
            self.type = type
            self.description = description

        def __repr__(self) -> str:
            return f"Param(default={self.default!r})"

    class _ContextStack:
        current_dag: "DAG | None" = None
        current_group: "TaskGroup | None" = None

    class BaseOperator:
        """Minimal Airflow operator shim supporting >> dependency chaining."""

        def __init__(
            self,
            task_id: str,
            dag: "DAG | None" = None,
            task_group: "TaskGroup | None" = None,
            **kwargs: Any,
        ) -> None:
            self.task_group = task_group or _ContextStack.current_group
            self.dag = dag or _ContextStack.current_dag
            self.task_id = (
                f"{self.task_group.group_id}.{task_id}"
                if self.task_group is not None
                else task_id
            )
            self.upstream_task_ids: set[str] = set()
            self.downstream_task_ids: set[str] = set()
            for key, value in kwargs.items():
                setattr(self, key, value)
            if self.task_group is not None:
                self.task_group.add(self)
            if self.dag is not None:
                self.dag.add_task(self)

        def set_downstream(self, other: "BaseOperator | TaskGroup | Sequence[Any]") -> Any:
            targets = _expand_roots(other)
            for target in targets:
                self.downstream_task_ids.add(target.task_id)
                target.upstream_task_ids.add(self.task_id)
            return other

        def __rshift__(self, other: Any) -> Any:
            return self.set_downstream(other)

    class PythonOperator(BaseOperator):  # type: ignore[no-redef]
        """Minimal PythonOperator shim."""

        def __init__(
            self,
            task_id: str,
            python_callable: Any,
            op_kwargs: dict[str, Any] | None = None,
            **kwargs: Any,
        ) -> None:
            super().__init__(
                task_id=task_id,
                python_callable=python_callable,
                op_kwargs=op_kwargs or {},
                **kwargs,
            )

    class BigQueryInsertJobOperator(BaseOperator):  # type: ignore[no-redef]
        """Minimal BigQueryInsertJobOperator shim."""

        def __init__(
            self,
            task_id: str,
            configuration: dict[str, Any],
            project_id: str,
            location: str = DEFAULT_LOCATION,
            **kwargs: Any,
        ) -> None:
            super().__init__(
                task_id=task_id,
                configuration=configuration,
                project_id=project_id,
                location=location,
                **kwargs,
            )

    class GCSToBigQueryOperator(BaseOperator):  # type: ignore[no-redef]
        """Minimal GCSToBigQueryOperator shim."""

        def __init__(
            self,
            task_id: str,
            bucket: str,
            source_objects: list[str],
            destination_project_dataset_table: str,
            source_format: str = "NEWLINE_DELIMITED_JSON",
            write_disposition: str = "WRITE_TRUNCATE",
            autodetect: bool = True,
            location: str = DEFAULT_LOCATION,
            **kwargs: Any,
        ) -> None:
            super().__init__(
                task_id=task_id,
                bucket=bucket,
                source_objects=source_objects,
                destination_project_dataset_table=destination_project_dataset_table,
                source_format=source_format,
                write_disposition=write_disposition,
                autodetect=autodetect,
                location=location,
                **kwargs,
            )

    class TaskGroup:  # type: ignore[no-redef]
        """Minimal TaskGroup shim matching Airflow root/leaf >> chaining."""

        def __init__(self, group_id: str, tooltip: str = "") -> None:
            self.group_id = group_id
            self.tooltip = tooltip
            self.children: dict[str, BaseOperator] = {}
            self._prev_group: TaskGroup | None = None

        def add(self, task: BaseOperator) -> None:
            self.children[task.task_id] = task

        @property
        def roots(self) -> list[BaseOperator]:
            member_ids = set(self.children.keys())
            return [
                t for t in self.children.values() if not (t.upstream_task_ids & member_ids)
            ]

        @property
        def leaves(self) -> list[BaseOperator]:
            member_ids = set(self.children.keys())
            return [
                t for t in self.children.values() if not (t.downstream_task_ids & member_ids)
            ]

        def __enter__(self) -> "TaskGroup":
            self._prev_group = _ContextStack.current_group
            _ContextStack.current_group = self
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            _ContextStack.current_group = self._prev_group

        def __rshift__(self, other: Any) -> Any:
            targets = _expand_roots(other)
            for leaf in self.leaves:
                for target in targets:
                    leaf.set_downstream(target)
            return other

    class DAG:  # type: ignore[no-redef]
        """Minimal DAG shim for local import and topology validation."""

        def __init__(
            self,
            dag_id: str,
            schedule: str | None = None,
            start_date: datetime | None = None,
            catchup: bool = False,
            max_active_runs: int = 1,
            params: dict[str, Any] | None = None,
            default_args: dict[str, Any] | None = None,
            tags: list[str] | None = None,
            description: str = "",
        ) -> None:
            self.dag_id = dag_id
            self.schedule = schedule
            self.schedule_interval = schedule
            self.start_date = start_date
            self.catchup = catchup
            self.max_active_runs = max_active_runs
            self.params = params or {}
            self.default_args = default_args or {}
            self.tags = tags or []
            self.description = description
            self.task_dict: dict[str, BaseOperator] = {}
            self._prev_dag: DAG | None = None

        @property
        def tasks(self) -> list[BaseOperator]:
            return list(self.task_dict.values())

        def add_task(self, task: BaseOperator) -> None:
            if task.task_id in self.task_dict:
                raise ValueError(f"Duplicate task_id in DAG: {task.task_id}")
            self.task_dict[task.task_id] = task

        def __enter__(self) -> "DAG":
            self._prev_dag = _ContextStack.current_dag
            _ContextStack.current_dag = self
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            _ContextStack.current_dag = self._prev_dag


def _expand_roots(node: Any) -> list[Any]:
    if isinstance(node, TaskGroup):
        return node.roots
    if isinstance(node, (list, tuple)):
        out: list[Any] = []
        for item in node:
            out.extend(_expand_roots(item))
        return out
    return [node]


# ---------------------------------------------------------------------------
# Dev-only Allowlist Guardrails (R-10)
# ---------------------------------------------------------------------------

def load_allowed_gcp_projects(allowlists_path: Path = ALLOWLISTS_PATH) -> set[str]:
    """Load allowlisted dev GCP projects strictly from .cg/overlay/allowlists.yaml.

    Falls back to ``{DEFAULT_PROJECT_ID}`` when the overlay file is absent
    (e.g. inside a Cloud Composer bucket where ``.cg/`` is excluded).
    """
    if not allowlists_path.is_file():
        return {DEFAULT_PROJECT_ID}

    raw_text = allowlists_path.read_text(encoding="utf-8")
    try:
        import yaml  # type: ignore[import-untyped]

        parsed = yaml.safe_load(raw_text) or {}
        projects = parsed.get("gcp_projects") or []
        return {str(p).strip() for p in projects if str(p).strip()} or {DEFAULT_PROJECT_ID}
    except ImportError:
        projects_found: set[str] = set()
        in_section = False
        for line in raw_text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if stripped.startswith("gcp_projects:"):
                in_section = True
                continue
            if in_section:
                if line.startswith((" ", "\t")) and stripped.startswith("- "):
                    projects_found.add(stripped[2:].strip().strip("\"'"))
                else:
                    in_section = False
        return projects_found or {DEFAULT_PROJECT_ID}


def validate_dev_guardrails(
    project_id: str,
    datasets: Iterable[str],
    allowlists_path: Path = ALLOWLISTS_PATH,
) -> None:
    """Enforce dev-only GCP project and pg_* BigQuery dataset guardrails (R-10)."""
    allowed_projects = load_allowed_gcp_projects(allowlists_path)
    if project_id != DEFAULT_PROJECT_ID or project_id not in allowed_projects:
        raise ValueError(
            f"Dev-only guardrail violation: project_id={project_id!r} is not allowed. "
            f"Allowed dev projects: {sorted(allowed_projects)}"
        )

    for dataset in datasets:
        if not dataset or not dataset.startswith(ALLOWED_DATASET_PREFIX):
            raise ValueError(
                f"Dev-only guardrail violation: dataset={dataset!r} must start with "
                f"{ALLOWED_DATASET_PREFIX!r}."
            )


# ---------------------------------------------------------------------------
# Manifest Validation (R-02)
# ---------------------------------------------------------------------------

def validate_run_id(run_id: str) -> str:
    """Ensure run_id matches ^[A-Za-z0-9_-]+$ to prevent GCS path traversal."""
    if not isinstance(run_id, str) or not RUN_ID_PATTERN.match(run_id):
        raise ValueError(
            f"Invalid run_id={run_id!r}: must match {RUN_ID_PATTERN.pattern!r}."
        )
    return run_id


def validate_manifest_payload(
    manifest: dict[str, Any],
    expected_entities: Sequence[str] = ALL_ENTITIES,
    expected_run_id: str | None = None,
) -> dict[str, Any]:
    """Validate that a run manifest matches expected_run_id and lists all 8 entities."""
    if expected_run_id is not None:
        manifest_run_id = manifest.get("run_id")
        if manifest_run_id != expected_run_id:
            raise ValueError(
                f"Manifest run_id mismatch: expected {expected_run_id!r}, "
                f"got {manifest_run_id!r}."
            )

    entities = manifest.get("entities")
    if isinstance(entities, dict):
        present = set(entities.keys())
    elif isinstance(entities, list):
        present = {
            item["entity"] if isinstance(item, dict) and "entity" in item else str(item)
            for item in entities
        }
    else:
        raise ValueError("Manifest missing 'entities' list or mapping.")

    missing = sorted(set(expected_entities) - present)
    if missing:
        raise ValueError(f"Manifest missing required entities: {missing}")

    return {
        "run_id": manifest.get("run_id"),
        "validated_entities": sorted(present),
        "entity_count": len(present),
    }


def validate_manifest_task(
    run_id: str = DEFAULT_RUN_ID,
    gcs_bucket: str = DEFAULT_GCS_BUCKET,
    manifest_reader: Callable[[str, str], str | bytes] | None = None,
    **context: Any,
) -> dict[str, Any]:
    """Read and validate calder_drinks/_manifests/run_id=<run_id>/_manifest.json."""
    params = context.get("params") or {}
    effective_run_id = validate_run_id(params.get("run_id", run_id))
    manifest_object = f"calder_drinks/_manifests/run_id={effective_run_id}/_manifest.json"

    if manifest_reader is not None:
        raw_content = manifest_reader(gcs_bucket, manifest_object)
    elif GCSHook is not None:  # pragma: no cover - exercised in Composer
        hook = GCSHook()
        raw_content = hook.download(bucket_name=gcs_bucket, object_name=manifest_object)
    else:
        raise RuntimeError(
            "GCSHook is unavailable outside Cloud Composer and no manifest_reader was provided."
        )

    if isinstance(raw_content, bytes):
        raw_content = raw_content.decode("utf-8")

    payload = json.loads(raw_content)
    result = validate_manifest_payload(payload, expected_run_id=effective_run_id)
    result["manifest_uri"] = f"gs://{gcs_bucket}/{manifest_object}"
    return result


# ---------------------------------------------------------------------------
# SQL Template Rendering & BigQuery / GCS Task Builders (R-02, R-03)
# ---------------------------------------------------------------------------

def render_sql_template(sql_path: str, template_vars: dict[str, str]) -> str:
    """Read a SQL template from disk (relative to REPO_ROOT) and render placeholders.

    Replaces ``{{ key }}`` and ``{{ key | default('...') }}`` for static identifiers
    so no unresolved placeholders remain in rendered SQL. For downstream S3-S5 SQL
    files that do not yet exist on disk, returns a documented placeholder SQL string.
    """
    full_path = REPO_ROOT / sql_path
    if not full_path.is_file():
        return f"-- Pending SQL asset: {sql_path}\nSELECT 1;"

    sql_text = full_path.read_text(encoding="utf-8")
    for key, value in template_vars.items():
        pattern = re.compile(
            r"\{\{\s*" + re.escape(key) + r"(?:\s*\|\s*default\([^)]*\))?\s*\}\}"
        )
        sql_text = pattern.sub(value, sql_text)
    return sql_text


def _make_gcs_stage_task(
    task_id: str,
    entity: str,
    gcs_bucket: str,
    project_id: str,
    target_dataset: str,
) -> GCSToBigQueryOperator:
    """Create a GCSToBigQueryOperator staging task (WRITE_TRUNCATE, europe-west2)."""
    source_object = f"calder_drinks/{entity}/run_id={{{{ params.run_id }}}}/part-0000.json"
    destination_table = f"{project_id}.{target_dataset}._stg_{entity}"
    task = GCSToBigQueryOperator(
        task_id=task_id,
        bucket=gcs_bucket,
        source_objects=[source_object],
        destination_project_dataset_table=destination_table,
        source_format="NEWLINE_DELIMITED_JSON",
        write_disposition="WRITE_TRUNCATE",
        autodetect=True,
        location=DEFAULT_LOCATION,
    )
    task.entity = entity
    task.target_dataset = target_dataset
    task.target_table = f"{target_dataset}._stg_{entity}"
    return task


def _make_bq_sql_task(
    task_id: str,
    sql_path: str,
    project_id: str,
    target_dataset: str,
    template_vars: dict[str, str],
    target_table: str | None = None,
    entity: str | None = None,
) -> BigQueryInsertJobOperator:
    """Create a BigQueryInsertJobOperator with rendered SQL and NAMED parameters."""
    rendered_sql = render_sql_template(sql_path, template_vars)
    query_config: dict[str, Any] = {
        "query": {
            "query": rendered_sql,
            "useLegacySql": False,
            "parameterMode": "NAMED",
            "queryParameters": [
                {
                    "name": "run_id",
                    "parameterType": {"type": "STRING"},
                    "parameterValue": {"value": "{{ params.run_id }}"},
                }
            ],
        },
        "labels": {
            "pipeline": "calder_drinks_medallion",
            "target_dataset": target_dataset,
        },
    }
    task = BigQueryInsertJobOperator(
        task_id=task_id,
        project_id=project_id,
        location=DEFAULT_LOCATION,
        configuration=query_config,
    )
    task.sql_path = sql_path
    task.target_dataset = target_dataset
    task.target_table = target_table
    task.entity = entity
    return task


# ---------------------------------------------------------------------------
# DAG Factory
# ---------------------------------------------------------------------------

def build_dag(
    project_id: str = DEFAULT_PROJECT_ID,
    gcs_bucket: str = DEFAULT_GCS_BUCKET,
    raw_dataset: str = DEFAULT_RAW_DATASET,
    eval_dataset: str = DEFAULT_EVAL_DATASET,
    silver_dataset: str = DEFAULT_SILVER_DATASET,
    gold_dataset: str = DEFAULT_GOLD_DATASET,
    default_run_id: str = DEFAULT_RUN_ID,
    allowlists_path: Path = ALLOWLISTS_PATH,
) -> DAG:
    """Construct the weekly Calder Drinks medallion DAG after enforcing R-10 guardrails."""
    validate_dev_guardrails(
        project_id=project_id,
        datasets=(raw_dataset, eval_dataset, silver_dataset, gold_dataset),
        allowlists_path=allowlists_path,
    )
    validate_run_id(default_run_id)

    base_template_vars = {
        "project_id": project_id,
        "raw_dataset": raw_dataset,
        "eval_dataset": eval_dataset,
        "silver_dataset": silver_dataset,
        "gold_dataset": gold_dataset,
    }

    with DAG(
        dag_id=DAG_ID,
        schedule=WEEKLY_SCHEDULE,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        params={
            "run_id": Param(
                default=default_run_id,
                type="string",
                description="Deterministic pipeline run_id matching calder_drinks/_manifests/run_id=<run_id>/_manifest.json",
            ),
        },
        default_args={
            "owner": "data-engineering",
            "depends_on_past": False,
            "retries": 1,
        },
        tags=["calder-drinks", "medallion", "dev-only"],
        description="Weekly parameterised Calder Drinks medallion pipeline (raw -> silver -> gold).",
    ) as medallion_dag:
        validate_manifest = PythonOperator(
            task_id="validate_manifest",
            python_callable=validate_manifest_task,
            op_kwargs={"run_id": default_run_id, "gcs_bucket": gcs_bucket},
        )
        validate_manifest.manifest_path_template = (
            "calder_drinks/_manifests/run_id={{ params.run_id }}/_manifest.json"
        )
        validate_manifest.expected_entities = ALL_ENTITIES

        with TaskGroup(
            group_id="load_raw",
            tooltip="Stage from GCS and atomically load 7 commercial entities + isolated ground_truth",
        ) as load_raw:
            for entity in COMMERCIAL_ENTITIES:
                stage_task = _make_gcs_stage_task(
                    task_id=f"stage_{entity}",
                    entity=entity,
                    gcs_bucket=gcs_bucket,
                    project_id=project_id,
                    target_dataset=raw_dataset,
                )
                load_task = _make_bq_sql_task(
                    task_id=f"load_{entity}",
                    sql_path="sql/raw/load_raw_entity.sql",
                    project_id=project_id,
                    target_dataset=raw_dataset,
                    template_vars={**base_template_vars, "entity": entity},
                    target_table=f"{raw_dataset}.raw_{entity}",
                    entity=entity,
                )
                stage_task >> load_task

            stage_gt = _make_gcs_stage_task(
                task_id=f"stage_{GROUND_TRUTH_ENTITY}",
                entity=GROUND_TRUTH_ENTITY,
                gcs_bucket=gcs_bucket,
                project_id=project_id,
                target_dataset=eval_dataset,
            )
            load_gt = _make_bq_sql_task(
                task_id=f"load_{GROUND_TRUTH_ENTITY}",
                sql_path="sql/raw/load_ground_truth_eval.sql",
                project_id=project_id,
                target_dataset=eval_dataset,
                template_vars={**base_template_vars, "entity": GROUND_TRUTH_ENTITY},
                target_table=f"{eval_dataset}.raw_{GROUND_TRUTH_ENTITY}",
                entity=GROUND_TRUTH_ENTITY,
            )
            stage_gt >> load_gt

        with TaskGroup(
            group_id="build_silver",
            tooltip="Build 7 commercial Silver models (no ground_truth)",
        ) as build_silver:
            for entity in COMMERCIAL_ENTITIES:
                _make_bq_sql_task(
                    task_id=f"silver_{entity}",
                    sql_path=f"sql/silver/{entity}.sql",
                    project_id=project_id,
                    target_dataset=silver_dataset,
                    template_vars={**base_template_vars, "entity": entity},
                    target_table=f"{silver_dataset}.{entity}",
                    entity=entity,
                )

        silver_dq_checks = _make_bq_sql_task(
            task_id="silver_dq_checks",
            sql_path="sql/dq/silver_dq_checks.sql",
            project_id=project_id,
            target_dataset=silver_dataset,
            template_vars=base_template_vars,
            target_table=None,
            entity=None,
        )

        with TaskGroup(
            group_id="build_gold",
            tooltip="Build 2 Gold analytical models",
        ) as build_gold:
            for model in GOLD_MODELS:
                _make_bq_sql_task(
                    task_id=f"gold_{model}",
                    sql_path=f"sql/gold/{model}.sql",
                    project_id=project_id,
                    target_dataset=gold_dataset,
                    template_vars={**base_template_vars, "entity": model},
                    target_table=f"{gold_dataset}.{model}",
                    entity=model,
                )

        reconcile_raw_silver_gold = _make_bq_sql_task(
            task_id="reconcile_raw_silver_gold",
            sql_path="sql/dq/reconcile_raw_silver_gold.sql",
            project_id=project_id,
            target_dataset=gold_dataset,
            template_vars=base_template_vars,
            target_table=None,
            entity=None,
        )

        (
            validate_manifest
            >> load_raw
            >> build_silver
            >> silver_dq_checks
            >> build_gold
            >> reconcile_raw_silver_gold
        )

    return medallion_dag


dag = build_dag()
