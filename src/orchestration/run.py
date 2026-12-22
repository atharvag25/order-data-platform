"""Run the whole local pipeline for a date range and record run history.

Usage:
    python -m src.orchestration.run --start 2017-01-01 --end 2017-01-07

Each run writes one JSON Lines file to pipeline_metadata/run_history/: a record
for the static tables, one per daily batch and one for gold. The first failure
stops the run, so gold is only published when every earlier step succeeded.
"""
import argparse
import json
import shutil
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from src.bronze import ingest
from src.gold import build
from src.silver import transform
from src.simulator import feed


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _recorded(history: Path, records: list, batch_id: str, work) -> bool:
    """Run one step, append its record and save the history file."""
    record = {"run_id": history.stem, "batch_id": batch_id, "started_at": _now()}
    try:
        record.update(work())
        record["status"] = "success"
    except Exception as error:
        record["status"] = "failed"
        record["error"] = f"{type(error).__name__}: {error}"[:1000]
    record["ended_at"] = _now()

    records.append(record)
    history.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    return record["status"] == "success"


def _daily(spark, paths: dict, source: dict, day: date) -> dict:
    feed.write_batch(feed.build_batch(source, day), day, Path(paths["landing"]))
    read = ingest.ingest_batch(spark, paths["landing"], paths["bronze"], day)
    try:
        silver = transform.transform_batch(
            spark, paths["bronze"], paths["silver"], paths["quarantine"], day
        )
    except Exception:
        # Do not leave a half-written batch for a later gold build to pick up.
        for table in ingest.DAILY_TABLES:
            shutil.rmtree(f"{paths['silver']}/{table}/batch_date={day.isoformat()}", ignore_errors=True)
        raise

    valid = {table: kept for table, (kept, _) in silver.items()}
    rejected = {table: removed for table, (_, removed) in silver.items()}
    return {
        "source_files": list(ingest.DAILY_TABLES.values()),
        "input_rows": sum(read.values()),
        "valid_rows": sum(valid.values()),
        "rejected_rows": sum(rejected.values()),
        "input_by_table": read,
        "rejected_by_table": rejected,
    }


def run(spark, data_dir: Path, start: date, end: date) -> list:
    if end < start:
        raise ValueError("end date is before start date")
    names = ("raw", "landing", "bronze", "silver", "quarantine", "gold")
    paths = {name: (Path(data_dir) / name).as_posix() for name in names}

    folder = Path(data_dir) / "pipeline_metadata" / "run_history"
    folder.mkdir(parents=True, exist_ok=True)
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    history, records = folder / f"{run_id}.jsonl", []

    source = {}

    def static() -> dict:
        source.update(feed.load_source(Path(paths["raw"])))
        feed.copy_static(Path(paths["raw"]), Path(paths["landing"]))
        ingest.ingest_static(spark, paths["landing"], paths["bronze"])
        return {"output_rows": transform.transform_static(
            spark, paths["bronze"], paths["silver"], paths["quarantine"])}

    if not _recorded(history, records, "static", static):
        return records

    day = start
    while day <= end:
        if not _recorded(history, records, day.isoformat(), lambda: _daily(spark, paths, source, day)):
            return records
        day += timedelta(days=1)

    _recorded(history, records, "gold",
              lambda: {"output_rows": build.build(spark, paths["silver"], paths["gold"])})
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the local pipeline for a date range.")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, help="defaults to --start")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    end = args.end or args.start
    if end < args.start:
        parser.error("end date is before start date")

    spark = ingest.get_spark()
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    records = run(spark, args.data_dir, args.start, end)
    spark.stop()

    for r in records:
        print(r["batch_id"], r["status"], r.get("input_rows", ""), r.get("rejected_rows", ""), r.get("error", ""))
    sys.exit(0 if all(r["status"] == "success" for r in records) else 1)


if __name__ == "__main__":
    main()