"""Lab 5 E2E test: validate the walkthrough end-to-end.

  1. `uv run deploy` (via the session fixture) has loaded the history for all
     three zones, timestamped up to the time of the deploy.
  2. Every pipeline statement in Lab5-Walkthrough.md runs, and AI_FORECAST
     produces complete 48-step (one real day) forecasts for each of the three models.
  3. With `uv run lab5-stream` and `uv run lab5-dashboard` running, the
     dashboard serves forecasts and anomaly scores, and an outage simulated
     from it is flagged by AI_DETECT_ANOMALIES_ADVANCED_PTF on the right zone.

Requires the AI_FORECAST / AI_DETECT_ANOMALIES_ADVANCED_PTF Early Access for the org.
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
from scripts.lab5 import stream
from scripts.tests.helpers.kafka_helper import poll_topic
from scripts.tests.helpers.poll import poll_until

PROJECT_ROOT = Path(__file__).parent.parent.parent.parent
WALKTHROUGH = PROJECT_ROOT / "Lab5-Walkthrough.md"
MODELS = ("ttm", "patchtst", "flowstate")
HORIZON = 48
FAULT = "zone3_outage"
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


def _near_real_outage(rows: list[dict[str, Any]], ts: int) -> bool:
    """The data holds real outages (a zone's load at zero, with its load moved onto a neighbour).
    Flags on any zone during or just after one are correct, not false alarms.

    The detector smooths its score over 8 readings, so the flags run on for a while after the event.
    """
    window = (ts - 30 * stream.STEP_MS, ts + 2 * stream.STEP_MS)
    return any(
        not r.get("simulated_fault")
        and window[0] <= stream_ms(r["reading_time"]) <= window[1]
        and r["load_amps"] <= 1.0
        for r in rows
    )


class TestLab5:
    """Lab 5 E2E: history, both AI pipelines, a simulated outage, and the dashboard."""

    @pytest.mark.order(1)
    def test_history_loaded_by_deploy(self, deployed_environment: dict[str, Any]) -> None:
        """Deploy loads the history (the AI context) for every zone, ending at the time of the deploy."""
        creds = deployed_environment["kafka_creds"]
        count = stream.readings_in_topic(creds)
        expected = stream.HISTORY_READINGS * len(stream.ZONES)
        assert count >= expected, f"Expected >= {expected} readings, found {count}"
        last = stream.last_reading_ms(creds)
        assert last is not None
        age_min = (time.time() * 1000 - last) / 60_000
        assert age_min < 60, f"Newest reading is {age_min:.0f} min old; history should end at the deploy time"

    @pytest.mark.order(2)
    def test_walkthrough_pipeline(self, deployed_environment: dict[str, Any]) -> None:
        """Run every pipeline block from the walkthrough; every model's forecasts arrive complete."""
        flink = deployed_environment["flink"]
        kafka_creds = deployed_environment["kafka_creds"]

        blocks = [b for b in extract_sql_blocks(WALKTHROUGH) if is_executable_pipeline_sql(b["sql"])]
        assert blocks, "No pipeline SQL found in Lab5-Walkthrough.md"
        submitted = []
        for i, block in enumerate(blocks):
            obj = extract_sql_object(block["sql"])
            name = f"test-lab5-{i}-{(obj[1] if obj else 'block').replace('_', '-')}"[:60]
            print(f"[{i + 1}/{len(blocks)}] {name}: {block['header']}")
            flink.ensure_statement(name, block["sql"], timeout=300)
            submitted.append(name)

        def complete_models(rows: list[dict[str, Any]]) -> set[str]:
            steps = Counter((r["model"], str(r["issued_at"])) for r in rows)
            return {model for (model, _), n in steps.items() if n == HORIZON}

        rows = poll_until(
            # poll_topic stops at min_count, so ask for "everything" and let the timeout end the read.
            getter=lambda: poll_topic(kafka_creds, "zone_forecasts", 10**9, 45),
            condition=lambda msgs: complete_models(msgs) >= set(MODELS),
            timeout=1200,
            interval=30,
            description=f"zone_forecasts has a complete {HORIZON}-step forecast from each of {MODELS}",
        )
        for model in MODELS:
            mine = [r for r in rows if r["model"] == model]
            issued = Counter(str(r["issued_at"]) for r in mine).most_common(1)[0][0]
            first = [r for r in mine if str(r["issued_at"]) == issued]
            assert sorted(r["horizon_step"] for r in first) == list(range(1, HORIZON + 1)), model
            assert all(r["forecast_q10"] <= r["forecast_q90"] for r in first), f"{model}: q10 must not exceed q90"
        flink.verify_no_failed(submitted)

    @pytest.mark.order(3)
    def test_stream_dashboard_and_fault(self, deployed_environment: dict[str, Any]) -> None:
        """Stream + dashboard run side by side; an outage simulated from the dashboard is flagged on its zone."""
        kafka_creds = deployed_environment["kafka_creds"]
        fault = stream.FAULTS[FAULT]
        streamer = _start("lab5-stream", "--port", str(STREAM_PORT))
        dashboard = _start(
            "lab5-dashboard", "--no-browser", "--port", str(DASHBOARD_PORT), "--stream-port", str(STREAM_PORT)
        )
        try:
            snap = poll_until(
                getter=lambda: _dashboard("/api/state")[1],
                condition=lambda s: (
                    all(s.get("zones", {}).get(z, {}).get("actual") for z in stream.ZONES)
                    and all(len(s.get("forecasts", {}).get(m, [])) == HORIZON for m in MODELS)
                    and all(s.get("zones", {}).get(z, {}).get("scores") for z in stream.ZONES)
                    and s.get("stream", {}).get("running") is True
                ),
                timeout=600,
                interval=5,
                description="dashboard shows readings, three complete forecasts, scores and a running stream",
            )
            assert snap["counts"]["zone_anomalies"] > 0
            with urllib.request.urlopen(f"http://127.0.0.1:{DASHBOARD_PORT}/", timeout=5) as r:
                assert b"Feeder" in r.read()

            code, body = _dashboard(f"/api/fault/{FAULT}", "POST")
            assert code == 200, f"Fault request failed ({code}): {body}"

            # The fault starts with the next reading. The detector scores each
            # reading once the next one moves the watermark past it (about 10 s),
            # once the anomaly check has caught up with the live stream.
            rows = poll_until(
                getter=lambda: poll_topic(kafka_creds, "zone_anomalies", 10**9, 45),
                condition=lambda msgs: any(
                    m.get("simulated_fault") and m.get("is_anomaly") and m.get("zone") == fault.zone for m in msgs
                ),
                timeout=600,
                interval=15,
                description=f"the simulated {fault.label} is flagged in zone_anomalies",
            )
            # Keep streaming through the rest of the fault, its recovery and the
            # smoothing window, so the check below covers the return to normal.
            fault_start = min(stream_ms(m["reading_time"]) for m in rows if m.get("simulated_fault"))
            done_at = fault_start + (fault.total_readings + 10) * stream.STEP_MS
            while time.time() * 1000 < done_at:
                time.sleep(2)
            rows = poll_topic(kafka_creds, "zone_anomalies", 10**9, 45)
        finally:
            _stop(dashboard)
            _stop(streamer)

        # Only the fault window counts: the history before it holds real outages, flagged on purpose.
        false_alarms = [
            m
            for m in rows
            if m.get("is_anomaly")
            and m.get("zone") != fault.zone
            and fault_start <= stream_ms(m["reading_time"]) <= done_at
            and not _near_real_outage(rows, stream_ms(m["reading_time"]))
        ]
        assert not false_alarms, f"Unexpected alerts on zones without a fault: {false_alarms[:3]}"
