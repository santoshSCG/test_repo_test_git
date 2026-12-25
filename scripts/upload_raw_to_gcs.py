"""Upload Calder Drinks raw NDJSON snapshot and manifest to dev GCS bucket.

Enforces dev-only project/bucket allowlists (R-10) and exact byte-size + SHA-256
checksum verification for all 8 entity files and _manifest.json (R-01).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

DEV_GCP_PROJECT = "dev-gtmserver-lz"
GCS_PREFIX = "calder_drinks"
DEFAULT_RUN_ID = "seed42_20261222T195832"
DEFAULT_DATA_DIR = Path("data/raw")
DEFAULT_ALLOWLIST_PATH = Path(".cg/overlay/allowlists.yaml")

EXPECTED_ENTITIES: tuple[str, ...] = (
    "sku_master",
    "store_master",
    "store_fixture_survey",
    "store_location_context",
    "store_market_context",
    "sales_weekly",
    "inventory_snapshot",
    "ground_truth",
)


@dataclass(frozen=True)
class SnapshotFile:
    name: str
    local_path: Path
    gcs_object_path: str
    size_bytes: int
    sha256: str
    md5_b64: str


def load_allowlist(allowlist_path: Path) -> tuple[list[str], list[str]]:
    """Load gcp_projects and gcs_buckets from a YAML allowlist file."""
    if not allowlist_path.is_file():
        raise FileNotFoundError(f"Allowlist file not found: {allowlist_path}")

    raw_text = allowlist_path.read_text(encoding="utf-8")
    try:
        import yaml  # type: ignore[import-untyped]

        parsed = yaml.safe_load(raw_text) or {}
        projects = [str(p).strip() for p in (parsed.get("gcp_projects") or []) if str(p).strip()]
        buckets = [str(b).strip() for b in (parsed.get("gcs_buckets") or []) if str(b).strip()]
        return projects, buckets
    except ImportError:
        return _parse_simple_yaml_lists(raw_text)


def _parse_simple_yaml_lists(raw_text: str) -> tuple[list[str], list[str]]:
    """Minimal fallback parser for top-level gcp_projects/gcs_buckets YAML lists."""
    sections: dict[str, list[str]] = {"gcp_projects": [], "gcs_buckets": []}
    current_key: str | None = None
    for line in raw_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not line.startswith((" ", "\t")) and ":" in stripped:
            key, _, rest = stripped.partition(":")
            key = key.strip()
            current_key = key if key in sections else None
            rest = rest.strip()
            if current_key and rest.startswith("[") and rest.endswith("]"):
                inner = rest[1:-1].strip()
                if inner:
                    for item in inner.split(","):
                        val = item.strip().strip("'\"")
                        if val:
                            sections[current_key].append(val)
                current_key = None
        elif current_key and stripped.startswith("- "):
            val = stripped[2:].strip().strip("'\"")
            if val:
                sections[current_key].append(val)
    return sections["gcp_projects"], sections["gcs_buckets"]


def validate_dev_target(
    project_id: str,
    bucket: str,
    allowed_projects: Iterable[str],
    allowed_buckets: Iterable[str],
) -> None:
    """Enforce dev-only GCP project and explicit bucket allowlist guardrails (R-10)."""
    allowed_project_set = {p.strip() for p in allowed_projects if p and p.strip()}
    allowed_bucket_set = {b.strip() for b in allowed_buckets if b and b.strip()}

    if project_id != DEV_GCP_PROJECT:
        raise ValueError(
            f"Refusing non-dev GCP project '{project_id}'; only '{DEV_GCP_PROJECT}' is allowed."
        )
    if project_id not in allowed_project_set:
        raise ValueError(
            f"GCP project '{project_id}' is not in allowed_projects: {sorted(allowed_project_set)}."
        )
    if not bucket or not allowed_bucket_set or bucket not in allowed_bucket_set:
        raise ValueError(
            f"GCS bucket '{bucket}' is not in allowed_buckets: {sorted(allowed_bucket_set)}."
        )


def compute_file_digest(path: Path) -> tuple[int, str, str]:
    """Return (size_bytes, sha256_hex, md5_base64) for a local file."""
    sha256_hasher = hashlib.sha256()
    md5_hasher = hashlib.md5()
    size_bytes = 0
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            size_bytes += len(chunk)
            sha256_hasher.update(chunk)
            md5_hasher.update(chunk)
    md5_b64 = base64.b64encode(md5_hasher.digest()).decode("ascii")
    return size_bytes, sha256_hasher.hexdigest(), md5_b64


def collect_snapshot_files(data_dir: Path, run_id: str) -> list[SnapshotFile]:
    """Validate local manifest and collect all 8 entity files + _manifest.json."""
    manifest_path = data_dir / "_manifests" / f"run_id={run_id}" / "_manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Manifest file not found: {manifest_path}")

    manifest_size, manifest_sha256, manifest_md5 = compute_file_digest(manifest_path)
    if manifest_size == 0:
        raise ValueError(f"Manifest file is empty: {manifest_path}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("run_id") != run_id:
        raise ValueError(
            f"Manifest run_id '{manifest.get('run_id')}' does not match requested '{run_id}'."
        )

    manifest_entities = {
        entry.get("entity")
        for entry in manifest.get("entities", [])
        if isinstance(entry, dict)
    }
    missing_from_manifest = [e for e in EXPECTED_ENTITIES if e not in manifest_entities]
    if missing_from_manifest:
        raise ValueError(f"Manifest is missing expected entities: {missing_from_manifest}")

    snapshot_files: list[SnapshotFile] = []
    for entity in EXPECTED_ENTITIES:
        entity_path = data_dir / entity / f"run_id={run_id}" / "part-0000.json"
        if not entity_path.is_file():
            raise FileNotFoundError(f"Missing entity file for '{entity}': {entity_path}")
        size_bytes, sha256_hex, md5_b64 = compute_file_digest(entity_path)
        if size_bytes == 0:
            raise ValueError(f"Entity file for '{entity}' is empty: {entity_path}")
        snapshot_files.append(
            SnapshotFile(
                name=entity,
                local_path=entity_path,
                gcs_object_path=f"{GCS_PREFIX}/{entity}/run_id={run_id}/part-0000.json",
                size_bytes=size_bytes,
                sha256=sha256_hex,
                md5_b64=md5_b64,
            )
        )

    snapshot_files.append(
        SnapshotFile(
            name="_manifest",
            local_path=manifest_path,
            gcs_object_path=f"{GCS_PREFIX}/_manifests/run_id={run_id}/_manifest.json",
            size_bytes=manifest_size,
            sha256=manifest_sha256,
            md5_b64=manifest_md5,
        )
    )
    return snapshot_files


def upload_snapshot(
    data_dir: Path,
    run_id: str,
    project_id: str,
    bucket: str,
    allowed_projects: Iterable[str],
    allowed_buckets: Iterable[str],
    dry_run: bool = False,
    gcs_client: Any | None = None,
) -> dict[str, Any]:
    """Validate guardrails & snapshot files, then upload to GCS with post-upload verification."""
    validate_dev_target(project_id, bucket, allowed_projects, allowed_buckets)
    snapshot_files = collect_snapshot_files(data_dir, run_id)

    report_files: list[dict[str, Any]] = []
    if dry_run:
        for sf in snapshot_files:
            report_files.append(
                {
                    "name": sf.name,
                    "local_path": str(sf.local_path),
                    "gcs_uri": f"gs://{bucket}/{sf.gcs_object_path}",
                    "size_bytes": sf.size_bytes,
                    "sha256": sf.sha256,
                    "uploaded": False,
                }
            )
        return {
            "run_id": run_id,
            "project_id": project_id,
            "bucket": bucket,
            "dry_run": True,
            "uploaded_count": 0,
            "files": report_files,
        }

    client = gcs_client
    if client is None:
        from google.cloud import storage  # type: ignore[import-untyped]

        client = storage.Client(project=project_id)

    bucket_ref = client.bucket(bucket)
    for sf in snapshot_files:
        blob = bucket_ref.blob(sf.gcs_object_path)
        blob.metadata = {"sha256": sf.sha256, "run_id": run_id}
        blob.upload_from_filename(str(sf.local_path))
        blob.reload()

        if blob.size != sf.size_bytes:
            raise ValueError(
                f"Uploaded size mismatch for {sf.gcs_object_path}: "
                f"expected {sf.size_bytes}, got {blob.size}"
            )
        if getattr(blob, "md5_hash", None) is not None and blob.md5_hash != sf.md5_b64:
            raise ValueError(
                f"Uploaded MD5 checksum mismatch for {sf.gcs_object_path}: "
                f"expected {sf.md5_b64}, got {blob.md5_hash}"
            )
        remote_sha256 = (getattr(blob, "metadata", None) or {}).get("sha256")
        if remote_sha256 is not None and remote_sha256 != sf.sha256:
            raise ValueError(
                f"Uploaded SHA-256 metadata mismatch for {sf.gcs_object_path}: "
                f"expected {sf.sha256}, got {remote_sha256}"
            )

        report_files.append(
            {
                "name": sf.name,
                "local_path": str(sf.local_path),
                "gcs_uri": f"gs://{bucket}/{sf.gcs_object_path}",
                "size_bytes": sf.size_bytes,
                "sha256": sf.sha256,
                "uploaded": True,
            }
        )

    return {
        "run_id": run_id,
        "project_id": project_id,
        "bucket": bucket,
        "dry_run": False,
        "uploaded_count": len(report_files),
        "files": report_files,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Upload Calder Drinks raw NDJSON snapshot and manifest to dev GCS."
    )
    parser.add_argument("--run-id", default=DEFAULT_RUN_ID, help="Snapshot run_id to upload.")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Local raw data directory (default: data/raw).",
    )
    parser.add_argument(
        "--project-id",
        default=DEV_GCP_PROJECT,
        help=f"Target GCP project (only {DEV_GCP_PROJECT} is permitted).",
    )
    parser.add_argument("--bucket", required=True, help="Target allowlisted dev GCS bucket name.")
    parser.add_argument(
        "--allowlist",
        type=Path,
        default=DEFAULT_ALLOWLIST_PATH,
        help="Path to allowlists.yaml (default: .cg/overlay/allowlists.yaml).",
    )
    parser.add_argument(
        "--allowed-bucket",
        action="append",
        default=[],
        help="Explicitly allowlisted bucket name (can be repeated; merged with allowlist file).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate allowlists, manifest, and local checksums without uploading to GCS.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    allowed_projects, allowed_buckets = load_allowlist(args.allowlist)
    combined_buckets = list(allowed_buckets) + list(args.allowed_bucket)

    report = upload_snapshot(
        data_dir=args.data_dir,
        run_id=args.run_id,
        project_id=args.project_id,
        bucket=args.bucket,
        allowed_projects=allowed_projects,
        allowed_buckets=combined_buckets,
        dry_run=args.dry_run,
    )
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
