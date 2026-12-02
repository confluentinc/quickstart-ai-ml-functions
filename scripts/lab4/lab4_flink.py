#!/usr/bin/env python3
"""
Lab 4 demo shortcut: create the forecast and anomaly tables from the walkthrough for you.

Submits the two pipeline statements from `Lab4-Walkthrough.md` (the single
source of truth for Lab 4 SQL) and waits until each one writes its first result.
Safe to re-run: a table that is already running (created here or in the
Console) is left alone. Altering a running table would restart its windows
with no history, and it would write nothing for about an hour.

Usage: uv run lab4-flink   (create the two tables)
       uv run lab4-demo    (create the two tables, then keep streaming readings)
"""

from __future__ import annotations

import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from scripts.common.processes import cli_json, exe
from scripts.common.sql_extractors import extract_sql_blocks, extract_sql_object, is_executable_pipeline_sql
from scripts.common.terraform import get_project_root, run_terraform_output

WALKTHROUGH = "Lab4-Walkthrough.md"
TIMEOUT_SECONDS = 180


def pipeline_statements(root: Path) -> list[tuple[str, str]]:
    """(table name, SQL) for every pipeline block in the walkthrough, in order."""
    blocks = [b for b in extract_sql_blocks(root / WALKTHROUGH) if is_executable_pipeline_sql(b["sql"])]
    statements = []
    for block in blocks:
        obj = extract_sql_object(block["sql"])
        if obj is None:
            raise RuntimeError(f"Could not find a table name in the SQL under '{block['header']}'")
        statements.append((obj[1], block["sql"]))
    return statements


def _run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    """Run a confluent command (Windows-safe, UTF-8); a missing CLI becomes a plain RuntimeError."""
    try:
        return subprocess.run(
            [exe("confluent"), *cmd], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120
        )
    except (OSError, subprocess.SubprocessError) as e:
        raise RuntimeError(f"Could not run the Confluent CLI: {e}") from e


def _scope(flink: dict[str, str]) -> list[str]:
    return ["--environment", flink["env"], "--cloud", flink["cloud"], "--region", flink["region"]]


def _phase(name: str, flink: dict[str, str]) -> tuple[str, str]:
    data = cli_json("flink", "statement", "describe", name, *_scope(flink))
    if not isinstance(data, dict):
        return "NOT_FOUND", ""
    return str(data.get("status", "")).upper(), str(data.get("status_detail") or "")


def _wait_until_gone(name: str, flink: dict[str, str]) -> None:
    """Statement deletion is asynchronous; wait so the create below can reuse the name."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and _phase(name, flink)[0] != "NOT_FOUND":
        time.sleep(2)


def _creates_table(statement: dict[str, Any], table: str) -> bool:
    """Does this statement create (or alter) the materialized table `table`?"""
    pattern = re.compile(rf"MATERIALIZED\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?[`\w.]*?`?{re.escape(table)}`?\s", re.I)
    return any(isinstance(v, str) and pattern.search(v + " ") for v in statement.values())


def already_running(table: str, flink: dict[str, str]) -> bool:
    """True if a running statement (from an earlier lab4-demo or the Console) already keeps `table` up to date."""
    data = cli_json("flink", "statement", "list", "--status", "running", *_scope(flink))
    statements = data if isinstance(data, list) else []
    return any(isinstance(s, dict) and _creates_table(s, table) for s in statements)


def wait_for_first_result(table: str, creds: dict[str, str]) -> None:
    """Wait until the table's topic has a record, so ✓ means results are flowing (not just that Flink said OK)."""
    from confluent_kafka import Consumer, TopicPartition

    from scripts.lab4.stream import kafka_conf

    consumer = Consumer({**kafka_conf(creds), "group.id": "lab4-first-result", "enable.auto.commit": False})
    try:
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            try:
                low, high = consumer.get_watermark_offsets(TopicPartition(table, 0), timeout=10)
                if high > low:
                    return
            except Exception:  # the topic appears a few seconds after the statement starts
                pass
            time.sleep(3)
    finally:
        consumer.close()
    raise RuntimeError(f"No results in {table} after {TIMEOUT_SECONDS}s. Check Confluent Cloud → Flink → Statements.")


def submit(name: str, sql: str, flink: dict[str, str]) -> None:
    """Create the statement (replacing an earlier run's that stopped or failed) and wait until Flink accepts it."""
    if _phase(name, flink)[0] != "NOT_FOUND":
        _run(["flink", "statement", "delete", name, "--force", *_scope(flink)])
        _wait_until_gone(name, flink)

    created = _run(
        [
            "flink", "statement", "create", name,
            "--sql", sql,
            "--compute-pool", flink["pool"],
            "--environment", flink["env"],
            "--database", flink["database"],
        ]
    )  # fmt: skip
    if created.returncode != 0:
        raise RuntimeError(created.stderr.strip() or created.stdout.strip())

    deadline = time.monotonic() + TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        phase, detail = _phase(name, flink)
        if phase in ("COMPLETED", "RUNNING"):
            return
        if phase in ("FAILED", "STOPPED", "DEGRADED"):
            hint = ""
            if "AI_FORECAST" in detail or "AI_DETECT_ANOMALIES" in detail or "not enabled" in detail.lower():
                hint = "\n  Is the AI_FORECAST / AI_DETECT_ANOMALIES Early Access enabled for your organization?"
            raise RuntimeError(f"{phase}: {detail}{hint}")
        time.sleep(3)
    raise RuntimeError(f"Still not running after {TIMEOUT_SECONDS}s. Check Confluent Cloud → Flink → Statements.")


def create_pipeline() -> None:
    """Submit the forecast and anomaly statements and wait until both run; exits on failure."""
    root = get_project_root()
    core_state = root / "terraform" / "core" / "terraform.tfstate"
    if not core_state.exists():
        print("✗ Nothing deployed yet. Run: uv run deploy lab4")
        sys.exit(1)

    from scripts.common.terraform import extract_kafka_credentials
    from scripts.lab4.stream import quiet_logs

    quiet_logs()
    outputs = run_terraform_output(core_state)
    creds = extract_kafka_credentials("terraform", root)
    flink = {
        "env": outputs["confluent_environment_id"],
        "pool": outputs["confluent_flink_compute_pool_id"],
        "database": outputs["confluent_kafka_cluster_display_name"],
        "cloud": outputs["cloud_provider"],
        "region": outputs["cloud_region"],
    }

    statements = pipeline_statements(root)
    print(f"Running {len(statements)} statements from {WALKTHROUGH}\n")
    for i, (table, sql) in enumerate(statements, 1):
        name = f"lab4-{table.replace('_', '-')}"
        print(f"[{i}/{len(statements)}] {table} ...", end=" ", flush=True)
        if already_running(table, flink):
            print("✓ already running")
            continue
        try:
            submit(name, sql, flink)
            wait_for_first_result(table, creds)
        except RuntimeError as e:
            print(f"failed\n  {e}")
            sys.exit(1)
        print("✓")

    print("\n✓ Both pipelines are running.")


def _stdout_safe() -> None:
    if hasattr(sys.stdout, "reconfigure"):  # a redirected stdout on Windows can't encode ✓/✗
        sys.stdout.reconfigure(line_buffering=True, errors="replace")
        sys.stderr.reconfigure(errors="replace")  # type: ignore[union-attr]


def main() -> None:
    """Entry point for `uv run lab4-flink`: create the two tables, then exit."""
    _stdout_safe()
    try:
        create_pipeline()
    except KeyboardInterrupt:
        sys.exit("\nStopped.")
    print("Next: uv run lab4-stream, and uv run lab4-dashboard in another terminal")


def demo() -> None:
    """Entry point for `uv run lab4-demo`: create the two tables, then stream readings in this terminal."""
    from scripts.lab4 import stream

    _stdout_safe()
    if stream.control_port_in_use():
        sys.exit(f"✗ Port {stream.CONTROL_PORT} is in use: is `uv run lab4-stream` already running? Stop it first.")
    try:
        create_pipeline()
    except KeyboardInterrupt:
        sys.exit("\nStopped.")
    print("Starting the data generator...")
    sys.argv = ["lab4-demo"]  # the stream parses its own options
    stream.cli()


if __name__ == "__main__":
    main()
