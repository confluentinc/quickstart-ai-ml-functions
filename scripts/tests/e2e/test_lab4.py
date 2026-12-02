"""Lab 4 E2E test: validate the walkthrough end-to-end.

  1. `uv run deploy` (via the session fixture) has loaded ~3 days of history,
     timestamped up to the time of the deploy.
  2. Every pipeline statement in Lab4-Walkthrough.md runs, and AI_FORECAST
     produces complete 216-step (36-minute) forecasts.
  3. With `uv run lab4-stream` and `uv run lab4-dashboard` running, the
     dashboard serves the forecast, and a fault simulated from it is flagged by
     AI_DETECT_ANOMALIES with a deviation above the alert threshold.

Requires the AI_FORECAST / AI_DETECT_ANOMALIES Early Access for the org.
"""

import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from scripts.common.sql_extractors import extract_sql_blocks, extract_sql_object, is_executable_pipeline_sql
from scripts.lab4 import stream
from scripts.tests.helpers.kafka_helper import poll_topic
from scripts.tests.helpers.poll import poll_until

PROJECT_ROOT = Path(__file__).parent.parent.parent.parent
WALKTHROUGH = PROJECT_ROOT / "Lab4-Walkthrough.md"
HORIZON = 216
ALERT_THRESHOLD = 2.0
DASHBOARD_PORT = 8765
STREAM_PORT = 8766


def _start(*args: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        ["uv", "run", *args],
        cwd=PROJECT_ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
        text=True,
        preexec_fn=os.setsid if hasattr(os, "setsid") else None,
    )


def _stop(proc: subprocess.Popen[str]) -> None:
    if hasattr(os, "killpg"):
        os.killpg(os.getpgid(proc.pid), signal.SIGINT)
    else:  # Windows: no process groups to signal
        proc.terminate()
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()


def stream_ms(value: Any) -> int:
    """reading_time as epoch ms (Avro gives an aware datetime)."""
    return int(value.timestamp() * 1000) if hasattr(value, "timestamp") else int(value)


def _dashboard(path: str, method: str = "GET") -> tuple[int, dict[str, Any]]:
    request = urllib.request.Request(f"http://127.0.0.1:{DASHBOARD_PORT}{path}", method=method)
    try:
        with urllib.request.urlopen(request, timeout=5) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, {}
    except OSError:
        return 0, {}


class TestLab4:
    """Lab 4 E2E: history, both AI pipelines, a simulated fault, and the dashboard."""

    @pytest.mark.order(1)
    def test_history_loaded_by_deploy(self, deployed_environment: dict[str, Any]) -> None:
        """Deploy loads 75 minutes of history (3+ real days at 60x, the AI context), ending at the time of the deploy."""
        creds = deployed_environment["kafka_creds"]
        count = stream.readings_in_topic(creds)
        assert count >= stream.HISTORY_READINGS, f"Expected >= {stream.HISTORY_READINGS} readings, found {count}"
        last = stream.last_reading_ms(creds)
        assert last is not None
        age_min = (time.time() * 1000 - last) / 60_000
        assert age_min < 60, f"Newest reading is {age_min:.0f} min old; history should end at the deploy time"

    @pytest.mark.order(2)
    def test_walkthrough_pipeline(self, deployed_environment: dict[str, Any]) -> None:
        """Run every pipeline block from the walkthrough; forecasts arrive complete."""
        flink = deployed_environment["flink"]
        kafka_creds = deployed_environment["kafka_creds"]

        blocks = [b for b in extract_sql_blocks(WALKTHROUGH) if is_executable_pipeline_sql(b["sql"])]
        assert blocks, "No pipeline SQL found in Lab4-Walkthrough.md"
        submitted = []
        for i, block in enumerate(blocks):
            obj = extract_sql_object(block["sql"])
            name = f"test-lab4-{i}-{(obj[1] if obj else 'block').replace('_', '-')}"[:60]
            print(f"[{i + 1}/{len(blocks)}] {name}: {block['header']}")
            flink.ensure_statement(name, block["sql"], timeout=300)
            submitted.append(name)

        rows = poll_until(
            getter=lambda: poll_topic(kafka_creds, "transformer_forecasts", HORIZON, 60),
            condition=lambda msgs: len(msgs) >= HORIZON,
            timeout=900,
            interval=30,
            description=f"transformer_forecasts has >= {HORIZON} rows",
        )
        per_issue = Counter(str(r["issued_at"]) for r in rows)
        issued, steps = per_issue.most_common(1)[0]
        assert steps == HORIZON, f"Forecast issued {issued} has {steps} steps, expected {HORIZON}"
        first = [r for r in rows if str(r["issued_at"]) == issued]
        assert sorted(r["horizon_step"] for r in first) == list(range(1, HORIZON + 1))
        assert all(r["forecast_q10"] <= r["forecast_q90"] for r in first), "q10 must not exceed q90"
        flink.verify_no_failed(submitted)

    @pytest.mark.order(3)
    def test_stream_dashboard_and_fault(self, deployed_environment: dict[str, Any]) -> None:
        """Stream + dashboard run side by side; a fault simulated from the dashboard is flagged."""
        kafka_creds = deployed_environment["kafka_creds"]
        streamer = _start("lab4-stream", "--port", str(STREAM_PORT))
        dashboard = _start(
            "lab4-dashboard", "--no-browser", "--port", str(DASHBOARD_PORT), "--stream-port", str(STREAM_PORT)
        )
        try:
            snap = poll_until(
                getter=lambda: _dashboard("/api/state")[1],
                condition=lambda s: (
                    bool(s.get("actual"))
                    and len(s.get("forecast", [])) == HORIZON
                    and s.get("stream", {}).get("running") is True
                ),
                timeout=300,
                interval=5,
                description="dashboard shows readings, a complete forecast and a running stream",
            )
            assert snap["counts"]["transformer_anomalies"] > 0
            with urllib.request.urlopen(f"http://127.0.0.1:{DASHBOARD_PORT}/", timeout=5) as r:
                assert b"Transformer ETT-1" in r.read()

            code, body = _dashboard("/api/fault/overload", "POST")
            assert code == 200, f"Fault request failed ({code}): {body}"

            # The fault starts with the next reading, and Flink scores a reading once
            # the one after it arrives, so this should take seconds once the
            # anomaly check has caught up with the live stream.
            rows = poll_until(
                # poll_topic stops at min_count, so ask for "everything" and let the
                # 45 s timeout end the read: the fault rows are at the end of the topic.
                getter=lambda: poll_topic(kafka_creds, "transformer_anomalies", 10**9, 45),
                condition=lambda msgs: any(
                    m.get("simulated_fault") and m.get("is_anomaly") and abs(m.get("deviation") or 0) > ALERT_THRESHOLD
                    for m in msgs
                ),
                timeout=600,
                interval=15,
                description="a simulated fault is flagged in transformer_anomalies",
            )
            # Keep streaming through the rest of the fault and its recovery (plus the
            # reading Flink needs after it), so the check below covers the return to normal.
            fault_start = min(stream_ms(m["reading_time"]) for m in rows if m.get("simulated_fault"))
            done_at = fault_start + (stream.FAULTS["overload"].total_seconds + 10) * stream.STEP_MS
            while time.time() * 1000 < done_at:
                time.sleep(2)
            rows = poll_topic(kafka_creds, "transformer_anomalies", 10**9, 45)
        finally:
            _stop(dashboard)
            _stop(streamer)
        real_alerts = [
            m
            for m in rows
            if m.get("is_anomaly") and not m.get("simulated_fault") and abs(m.get("deviation") or 0) > ALERT_THRESHOLD
        ]
        assert not real_alerts, f"Unexpected alerts on real (unmodified) readings: {real_alerts[:3]}"
