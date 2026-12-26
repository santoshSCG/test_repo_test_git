"""Unit tests for scripts/upload_raw_to_gcs.py (U1.1 / R-01, R-10)."""

from __future__ import annotations

import base64
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.upload_raw_to_gcs import (
    DEFAULT_RUN_ID,
    DEV_GCP_PROJECT,
    EXPECTED_ENTITIES,
    collect_snapshot_files,
    upload_snapshot,
    validate_dev_target,
)


class FakeBlob:
    def __init__(
        self,
        name: str,
        corrupt_size: bool = False,
        corrupt_md5: bool = False,
    ) -> None:
        self.name = name
        self.metadata: dict[str, str] | None = None
        self.size: int | None = None
        self.md5_hash: str | None = None
        self.uploaded_bytes: bytes = b""
        self._corrupt_size = corrupt_size
        self._corrupt_md5 = corrupt_md5

    def upload_from_filename(self, filename: str) -> None:
        data = Path(filename).read_bytes()
        self.uploaded_bytes = data
        self.size = len(data) + (1 if self._corrupt_size else 0)
        digest = hashlib.md5(data).digest()
        if self._corrupt_md5:
            digest = hashlib.md5(b"corrupted").digest()
        self.md5_hash = base64.b64encode(digest).decode("ascii")

    def reload(self) -> None:
        return None


class FakeBucket:
    def __init__(
        self,
        name: str,
        corrupt_size_for: set[str] | None = None,
        corrupt_md5_for: set[str] | None = None,
    ) -> None:
        self.name = name
        self.blobs: dict[str, FakeBlob] = {}
        self._corrupt_size_for = corrupt_size_for or set()
        self._corrupt_md5_for = corrupt_md5_for or set()

    def blob(self, object_name: str) -> FakeBlob:
        b = FakeBlob(
            name=object_name,
            corrupt_size=object_name in self._corrupt_size_for,
            corrupt_md5=object_name in self._corrupt_md5_for,
        )
        self.blobs[object_name] = b
        return b


class FakeGCSClient:
    def __init__(
        self,
        corrupt_size_for: set[str] | None = None,
        corrupt_md5_for: set[str] | None = None,
    ) -> None:
        self.buckets: dict[str, FakeBucket] = {}
        self.bucket_calls: int = 0
        self._corrupt_size_for = corrupt_size_for or set()
        self._corrupt_md5_for = corrupt_md5_for or set()

    def bucket(self, name: str) -> FakeBucket:
        self.bucket_calls += 1
        if name not in self.buckets:
            self.buckets[name] = FakeBucket(
                name=name,
                corrupt_size_for=self._corrupt_size_for,
                corrupt_md5_for=self._corrupt_md5_for,
            )
        return self.buckets[name]


def _create_synthetic_snapshot(base_dir: Path, run_id: str = DEFAULT_RUN_ID) -> Path:
    entities_meta: list[dict[str, Any]] = []
    for idx, entity in enumerate(EXPECTED_ENTITIES):
        entity_dir = base_dir / entity / f"run_id={run_id}"
        entity_dir.mkdir(parents=True, exist_ok=True)
        part_file = entity_dir / "part-0000.json"
        part_file.write_text(json.dumps({"entity": entity, "id": idx}) + "\n", encoding="utf-8")
        entities_meta.append(
            {
                "entity": entity,
                "path": str(part_file),
                "row_count": 1,
                "column_names": ["entity", "id"],
            }
        )

    manifest_dir = base_dir / "_manifests" / f"run_id={run_id}"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = manifest_dir / "_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "entities": entities_meta,
                "validation_all_passed": True,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return base_dir


def test_valid_upload_all_8_entities_and_manifest(tmp_path: Path) -> None:
    data_dir = _create_synthetic_snapshot(tmp_path / "raw", run_id=DEFAULT_RUN_ID)
    fake_client = FakeGCSClient()
    bucket_name = "dev-gtmserver-lz-calder-raw"

    report = upload_snapshot(
        data_dir=data_dir,
        run_id=DEFAULT_RUN_ID,
        project_id=DEV_GCP_PROJECT,
        bucket=bucket_name,
        allowed_projects=[DEV_GCP_PROJECT],
        allowed_buckets=[bucket_name],
        dry_run=False,
        gcs_client=fake_client,
    )

    assert report["dry_run"] is False
    assert report["uploaded_count"] == 9
    assert len(report["files"]) == 9

    uploaded_blobs = fake_client.buckets[bucket_name].blobs
    expected_paths = {
        f"calder_drinks/{entity}/run_id={DEFAULT_RUN_ID}/part-0000.json"
        for entity in EXPECTED_ENTITIES
    } | {f"calder_drinks/_manifests/run_id={DEFAULT_RUN_ID}/_manifest.json"}
    assert set(uploaded_blobs.keys()) == expected_paths

    for file_entry in report["files"]:
        local_bytes = Path(file_entry["local_path"]).read_bytes()
        assert file_entry["size_bytes"] == len(local_bytes)
        assert file_entry["sha256"] == hashlib.sha256(local_bytes).hexdigest()
        assert file_entry["uploaded"] is True


def test_real_repo_snapshot_manifest_collects_all_files() -> None:
    repo_raw_dir = Path("data/raw")
    manifest_path = repo_raw_dir / "_manifests" / f"run_id={DEFAULT_RUN_ID}" / "_manifest.json"
    assert manifest_path.is_file(), f"Expected real repo manifest at {manifest_path}"

    files = collect_snapshot_files(repo_raw_dir, DEFAULT_RUN_ID)
    assert len(files) == 9
    assert {f.name for f in files} == set(EXPECTED_ENTITIES) | {"_manifest"}
    for sf in files:
        assert sf.size_bytes > 0
        assert len(sf.sha256) == 64


def test_rejects_non_dev_project_with_zero_gcs_calls(tmp_path: Path) -> None:
    data_dir = _create_synthetic_snapshot(tmp_path / "raw")
    fake_client = FakeGCSClient()

    with pytest.raises(ValueError, match="Refusing non-dev GCP project"):
        upload_snapshot(
            data_dir=data_dir,
            run_id=DEFAULT_RUN_ID,
            project_id="prod-gtmserver-lz",
            bucket="dev-gtmserver-lz-calder-raw",
            allowed_projects=[DEV_GCP_PROJECT, "prod-gtmserver-lz"],
            allowed_buckets=["dev-gtmserver-lz-calder-raw"],
            gcs_client=fake_client,
        )

    assert fake_client.bucket_calls == 0


def test_rejects_non_allowlisted_or_empty_bucket_with_zero_gcs_calls(tmp_path: Path) -> None:
    data_dir = _create_synthetic_snapshot(tmp_path / "raw")
    fake_client = FakeGCSClient()

    with pytest.raises(ValueError, match="not in allowed_buckets"):
        upload_snapshot(
            data_dir=data_dir,
            run_id=DEFAULT_RUN_ID,
            project_id=DEV_GCP_PROJECT,
            bucket="unlisted-bucket",
            allowed_projects=[DEV_GCP_PROJECT],
            allowed_buckets=["dev-gtmserver-lz-calder-raw"],
            gcs_client=fake_client,
        )

    with pytest.raises(ValueError, match="not in allowed_buckets"):
        validate_dev_target(
            project_id=DEV_GCP_PROJECT,
            bucket="dev-gtmserver-lz-calder-raw",
            allowed_projects=[DEV_GCP_PROJECT],
            allowed_buckets=[],
        )

    assert fake_client.bucket_calls == 0


def test_rejects_missing_entity_missing_manifest_and_checksum_mismatch(tmp_path: Path) -> None:
    # Missing manifest
    with pytest.raises(FileNotFoundError, match="Manifest file not found"):
        collect_snapshot_files(tmp_path / "empty_raw", DEFAULT_RUN_ID)

    # Missing entity file
    data_dir = _create_synthetic_snapshot(tmp_path / "missing_entity")
    (data_dir / "sales_weekly" / f"run_id={DEFAULT_RUN_ID}" / "part-0000.json").unlink()
    with pytest.raises(FileNotFoundError, match="Missing entity file for 'sales_weekly'"):
        collect_snapshot_files(data_dir, DEFAULT_RUN_ID)

    # Size mismatch after upload
    valid_dir = _create_synthetic_snapshot(tmp_path / "valid_raw")
    target_obj = f"calder_drinks/sku_master/run_id={DEFAULT_RUN_ID}/part-0000.json"
    bad_size_client = FakeGCSClient(corrupt_size_for={target_obj})
    with pytest.raises(ValueError, match="Uploaded size mismatch"):
        upload_snapshot(
            data_dir=valid_dir,
            run_id=DEFAULT_RUN_ID,
            project_id=DEV_GCP_PROJECT,
            bucket="dev-bucket",
            allowed_projects=[DEV_GCP_PROJECT],
            allowed_buckets=["dev-bucket"],
            gcs_client=bad_size_client,
        )

    # Checksum mismatch after upload
    bad_md5_client = FakeGCSClient(corrupt_md5_for={target_obj})
    with pytest.raises(ValueError, match="Uploaded MD5 checksum mismatch"):
        upload_snapshot(
            data_dir=valid_dir,
            run_id=DEFAULT_RUN_ID,
            project_id=DEV_GCP_PROJECT,
            bucket="dev-bucket",
            allowed_projects=[DEV_GCP_PROJECT],
            allowed_buckets=["dev-bucket"],
            gcs_client=bad_md5_client,
        )


def test_dry_run_validates_and_performs_zero_uploads(tmp_path: Path) -> None:
    data_dir = _create_synthetic_snapshot(tmp_path / "raw")
    fake_client = FakeGCSClient()

    report = upload_snapshot(
        data_dir=data_dir,
        run_id=DEFAULT_RUN_ID,
        project_id=DEV_GCP_PROJECT,
        bucket="dev-bucket",
        allowed_projects=[DEV_GCP_PROJECT],
        allowed_buckets=["dev-bucket"],
        dry_run=True,
        gcs_client=fake_client,
    )

    assert report["dry_run"] is True
    assert report["uploaded_count"] == 0
    assert len(report["files"]) == 9
    assert all(f["uploaded"] is False for f in report["files"])
    assert fake_client.bucket_calls == 0


def test_cli_rejects_runtime_allowed_bucket_override() -> None:
    from scripts.upload_raw_to_gcs import build_parser

    parser = build_parser()
    with pytest.raises(SystemExit) as exc_bucket:
        parser.parse_args(["--bucket", "dev-bucket", "--allowed-bucket", "dev-bucket"])
    assert exc_bucket.value.code == 2

    with pytest.raises(SystemExit) as exc_allowlist:
        parser.parse_args(["--bucket", "dev-bucket", "--allowlist", "/tmp/evil.yaml"])
    assert exc_allowlist.value.code == 2
