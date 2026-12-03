"""Optional immutable offline archive of the same synthetic Kafka wire events.

This exporter accepts JSONL, emits bounded compressed chunks, writes a SHA256
manifest, and can optionally upload completed files to AWS S3. It is NOT a
continuously replicated Kafka consumer or an Iceberg table.
"""
from __future__ import annotations
import argparse
import gzip
import hashlib
import json
from pathlib import Path
from collections import defaultdict
from typing import Any, Iterable
from .producer import read_jsonl


def _hash_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
    return hasher.hexdigest()


def archive(input_path: str | Path, out_dir: str | Path, *, batch_size: int = 10_000,
            upload_bucket: str | None = None, s3_prefix: str = "marketpulse") -> dict:
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    base = Path(out_dir)
    base.mkdir(parents=True, exist_ok=True)
    parts: list[dict[str, Any]] = []
    buffers: dict[tuple[str, str], list[dict]] = defaultdict(list)
    index = 0
    total = 0

    def flush(key: tuple[str, str]):
        nonlocal index
        records = buffers.pop(key, [])
        if not records:
            return
        kind, symbol = key
        # These fields are validated, not interpolated from arbitrary filenames.
        if not kind.isalnum() or not symbol.replace(".", "").replace("-", "").isalnum():
            raise ValueError("unsafe kind/symbol in archive partition")
        directory = base / f"kind={kind}" / f"symbol={symbol}"
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"part-{index:06d}.jsonl.gz"
        index += 1
        with path.open("wb") as raw:
            with gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as compressed:
                for record in records:
                    compressed.write((json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode())
        part = {"path": path.relative_to(base).as_posix(),
                "sha256": _hash_file(path), "records": len(records),
                "min_event_time_ms": min(x["event_time_ms"] for x in records),
                "max_event_time_ms": max(x["event_time_ms"] for x in records)}
        parts.append(part)

    for record in read_jsonl(input_path):
        kind = record.get("type")
        symbol = record.get("symbol")
        if not isinstance(kind, str) or kind not in {"tick", "fill"} or not isinstance(symbol, str):
            raise ValueError("archive requires recognized tick/fill events and symbol")
        # An archiver should not silently make assumptions about schema/type.
        if type(record.get("event_time_ms")) is not int:
            raise ValueError("archive requires integer event_time_ms")
        key = (kind, symbol)
        buffers[key].append(record)
        total += 1
        if len(buffers[key]) >= batch_size:
            flush(key)
    for key in sorted(buffers):
        flush(key)

    manifest = {"schema_version": 1, "kind": "offline_immutable_synthetic_archive",
                "source_file": Path(input_path).name,
                "source_sha256": _hash_file(Path(input_path)),
                "total_records": total, "parts": parts,
                "note": "Offline gzip JSONL archive. Not a live Kafka-to-S3 sink."}
    manifest_path = base / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    if upload_bucket:
        import boto3
        s3 = boto3.client("s3")
        for part in parts:
            s3.upload_file(str(base / part["path"]), upload_bucket,
                           f"{s3_prefix.rstrip('/')}/{part['path']}")
        s3.upload_file(str(manifest_path), upload_bucket,
                       f"{s3_prefix.rstrip('/')}/manifest.json")
        manifest["uploaded_to_s3"] = {"bucket": upload_bucket, "prefix": s3_prefix}
    return manifest


def verify_archive(out_dir: str | Path) -> dict:
    base = Path(out_dir)
    manifest = json.loads((base / "manifest.json").read_text())
    checked = 0
    for part in manifest["parts"]:
        path = base / part["path"]
        # Verify checksums and record counts, no trust in manifest alone.
        if not path.is_file() or _hash_file(path) != part["sha256"]:
            raise ValueError(f"missing or changed archive part: {part['path']}")
        with gzip.open(path, "rt", encoding="utf8") as stream:
            count = sum(1 for _ in stream)
        if count != part["records"]:
            raise ValueError(f"record count mismatch in {part['path']}")
        checked += count
    if checked != manifest["total_records"]:
        raise ValueError("manifest total record count mismatch")
    return {"verified": True, "records": checked, "files": len(manifest["parts"])}


def main():
    p = argparse.ArgumentParser(description="Archive deterministic market events to compressed JSONL")
    p.add_argument("--input", required=True)
    p.add_argument("--output", default="artifacts/archived_market_events")
    p.add_argument("--batch-size", type=int, default=10000)
    p.add_argument("--s3-bucket", default=None, help="Optional bucket you own; needs AWS credentials")
    p.add_argument("--s3-prefix", default="marketpulse")
    a = p.parse_args()
    print(json.dumps(archive(a.input, a.output, batch_size=a.batch_size,
                             upload_bucket=a.s3_bucket, s3_prefix=a.s3_prefix), indent=2))
    print(json.dumps(verify_archive(a.output), indent=2))

if __name__ == "__main__":
    main()
