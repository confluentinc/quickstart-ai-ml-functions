#!/usr/bin/env python3
"""
Lab 7 demo shortcut: create the sentiment tables from the walkthrough for you.

Submits the pipeline statement(s) from `Lab7-Walkthrough.md` (the single source
of truth for Lab 7 SQL) and waits until each new table writes its first result.
Safe to re-run: a table that is already running (created here or in the
Console) is left alone.

Usage: uv run lab7-flink   (create the tables)
       uv run lab7-demo    (create the tables, then open the dashboard)
"""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from scripts.common.processes import cli_json, exe
from scripts.common.sql_extractors import extract_sql_blocks, extract_sql_object, is_executable_pipeline_sql
from scripts.common.terraform import get_project_root, run_terraform_output

WALKTHROUGH = "Lab7-Walkthrough.md"
TIMEOUT_SECONDS = 600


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


def reads_posted_reviews_only(sql: str) -> bool:
    """The LLM table only reads reviews posted from the dashboard, so it has nothing to show right away."""
    return "WHERE r.simulated" in sql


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


def materialized_table(table: str, flink: dict[str, str]) -> dict[str, Any] | None:
    """Find the table in this database, including its stopped state."""
    data = cli_json("flink", "materialized-table", "list", *_scope(flink))
    rows = [t for t in data if isinstance(t, dict)] if isinstance(data, list) else []
    return next((r for r in rows if r.get("name") == table and r.get("database") == flink["database_id"]), None)


def resume(table: str, flink: dict[str, str]) -> None:
    """Restart a stopped materialized table."""
    result = _run(
        ["flink", "materialized-table", "update", table, "--database", flink["database_id"], "--stopped=false",
         *_scope(flink)]
    )  # fmt: skip
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())


def wait_for_new_result(table: str, creds: dict[str, str], after: int) -> None:
    """Wait until the table writes a record past offset `after`, so ✓ means results are flowing now."""
    from scripts.lab7.kafka import REVIEWS, end_offset

    end_offset(REVIEWS, creds)  # fails fast, in plain words, if Kafka can't be reached
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if end_offset(table, creds) > after:
            return
        time.sleep(3)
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
            if "AI_SENTIMENT" in detail or "does not exist" in detail or "not enabled" in detail.lower():
                hint = "\n  Is the AI_SENTIMENT Early Access enabled for your organization?"
            raise RuntimeError(f"{phase}: {detail}{hint}")
        time.sleep(3)
    raise RuntimeError(f"Still not running after {TIMEOUT_SECONDS}s. Check Confluent Cloud → Flink → Statements.")


def create_pipeline() -> None:
    """Create or resume the walkthrough's tables; exits on failure."""
    root = get_project_root()
    core_state = root / "terraform" / "core" / "terraform.tfstate"
    lab_state = root / "terraform" / "lab7" / "terraform.tfstate"
    if not core_state.exists() or not lab_state.exists():
        print("✗ Lab 7 isn't deployed yet. Run: uv run deploy lab7")
        sys.exit(1)

    from scripts.lab7.kafka import credentials, end_offset

    outputs = run_terraform_output(core_state)
    creds = credentials()
    flink = {
        "env": outputs["confluent_environment_id"],
        "pool": outputs["confluent_flink_compute_pool_id"],
        "database": outputs["confluent_kafka_cluster_display_name"],
        "database_id": outputs["confluent_kafka_cluster_id"],
        "cloud": outputs["cloud_provider"],
        "region": outputs["cloud_region"],
    }

    statements = pipeline_statements(root)
    print(f"Running {len(statements)} statement(s) from {WALKTHROUGH}\n")
    for i, (table, sql) in enumerate(statements, 1):
        name = f"lab7-{table.replace('_', '-')}"
        print(f"[{i}/{len(statements)}] {table} ...", end=" ", flush=True)
        existing = materialized_table(table, flink)
        if existing is not None and existing.get("stopped") is not True:
            print("✓ already running")
            continue
        try:
            if existing is not None:
                sql = sql.replace("CREATE MATERIALIZED TABLE ", "CREATE OR ALTER MATERIALIZED TABLE ", 1)
                submit(name, sql, flink)
                resume(table, flink)
                print("✓ resume requested")
            else:
                before = end_offset(table, creds)
                submit(name, sql, flink)
                if reads_posted_reviews_only(sql):  # stays empty until someone posts a review
                    print("✓ (fills when you post a review)")
                    continue
                wait_for_new_result(table, creds, before)
                print("✓")
        except RuntimeError as e:
            print(f"failed\n  {e}")
            sys.exit(1)

    print("\n✓ The sentiment pipeline is running.")


def _stdout_safe() -> None:
    from scripts.common.system_certs import use_system_certs

    use_system_certs()
    if hasattr(sys.stdout, "reconfigure"):  # a redirected stdout on Windows can't encode ✓/✗
        sys.stdout.reconfigure(line_buffering=True, errors="replace")
        sys.stderr.reconfigure(errors="replace")  # type: ignore[union-attr]


def main() -> None:
    """Entry point for `uv run lab7-flink`: create the tables, then exit."""
    _stdout_safe()
    try:
        create_pipeline()
    except KeyboardInterrupt:
        sys.exit("\nStopped.")
    except RuntimeError as e:
        sys.exit(f"✗ {e}")
    print("Next: uv run lab7-dashboard")


def demo() -> None:
    """Entry point for `uv run lab7-demo`: create the tables, then run the dashboard in this terminal."""
    from scripts.lab7.dashboard import server

    _stdout_safe()
    try:
        create_pipeline()
    except KeyboardInterrupt:
        sys.exit("\nStopped.")
    except RuntimeError as e:
        sys.exit(f"✗ {e}")
    print("Starting the dashboard...")
    sys.argv = ["lab7-demo"]  # the dashboard parses its own options
    server.main()


if __name__ == "__main__":
    main()
