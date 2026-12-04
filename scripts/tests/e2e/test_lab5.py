"""Lab 5 E2E test: validate the walkthrough end-to-end.

  1. `uv run deploy` (via the session fixture) has loaded the history for all
     three zones, timestamped up to the time of the deploy.
  2. Every pipeline statement in Lab5-Walkthrough.md runs: AI_DETECT_ANOMALIES_ADVANCED_PTF
     finds the history's real outage, and zone_incidents turns it into a major zone 1
     outage with zone 2's surge beside it, each incident covering its whole run of flags.
  3. With `uv run lab5-stream` and `uv run lab5-dashboard` running, the
     dashboard serves readings, scores and incidents, and an outage simulated
     from it is flagged on the right zone and becomes a simulated outage incident.

Requires the AI_DETECT_ANOMALIES_ADVANCED_PTF Early Access for the org.
"""

import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path
from typing import Any

import pytest

from scripts.common.sql_extractors import extract_sql_blocks, extract_sql_object, is_executable_pipeline_sql
from scripts.lab5 import stream
from scripts.lab5.dashboard.server import MAJOR_SEVERITY
from scripts.tests.helpers.kafka_helper import poll_topic
from scripts.tests.helpers.poll import poll_until

PROJECT_ROOT = Path(__file__).parent.parent.parent.parent
WALKTHROUGH = PROJECT_ROOT / "Lab5-Walkthrough.md"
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


def flag_runs(rows: list[dict[str, Any]]) -> dict[tuple[str, int], int]:
    """(zone, first flagged reading) -> length of each run of consecutive flagged readings."""
    by_zone: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_zone[r["zone"]].append(r)
    found = {}
    for zone, zone_rows in by_zone.items():
        start, count = None, 0
        for r in sorted(zone_rows, key=lambda r: stream_ms(r["reading_time"])):
            if r.get("is_anomaly"):
                start, count = (stream_ms(r["reading_time"]) if start is None else start), count + 1
            elif start is not None:
                found[(zone, start)] = count
                start, count = None, 0
    return found


def overlaps(a: dict[str, Any], b: dict[str, Any]) -> bool:
    return stream_ms(a["started"]) <= stream_ms(b["ended"]) and stream_ms(b["started"]) <= stream_ms(a["ended"])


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
        """Run every pipeline block from the walkthrough; the history's real outage becomes an incident."""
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

        def history_outage(incidents: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return [
                i
                for i in incidents
                if i["zone"] == "zone1"
                and i["kind"] == "outage"
                and not i["simulated"]
                and i["severity"] >= MAJOR_SEVERITY
            ]

        incidents = poll_until(
            # poll_topic stops at min_count, so ask for "everything" and let the timeout end the read.
            getter=lambda: poll_topic(kafka_creds, "zone_incidents", 10**9, 45),
            condition=lambda msgs: bool(history_outage(msgs)),
            timeout=1200,
            interval=30,
            description="zone_incidents has the history's real zone 1 outage",
        )
        outage = history_outage(incidents)[0]
        # When zone 1 went dark its customers were moved onto zone 2: a major surge at the same time.
        assert any(
            i["zone"] == "zone2" and i["kind"] == "surge" and i["severity"] >= MAJOR_SEVERITY and overlaps(i, outage)
            for i in incidents
        ), f"Expected a zone 2 surge during the zone 1 outage, got {incidents}"

        # Each incident covers its whole run of flagged readings: none is dropped as late.
        runs = flag_runs(poll_topic(kafka_creds, "zone_anomalies", 10**9, 45))
        for i in incidents:
            key = (i["zone"], stream_ms(i["started"]))
            assert runs.get(key) == i["flagged_readings"], f"{key}: {i['flagged_readings']} vs run of {runs.get(key)}"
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
                    and all(s.get("zones", {}).get(z, {}).get("scores") for z in stream.ZONES)
                    and any(i.get("major") for i in s.get("incidents", []))
                    and s.get("stream", {}).get("running") is True
                ),
                timeout=600,
                interval=5,
                description="dashboard shows readings, scores, a major incident and a running stream",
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
            # The incident is written when the zone is back to normal.
            incidents = poll_until(
                getter=lambda: poll_topic(kafka_creds, "zone_incidents", 10**9, 45),
                condition=lambda msgs: any(i["simulated"] and i["zone"] == fault.zone for i in msgs),
                timeout=300,
                interval=15,
                description=f"zone_incidents has the simulated {fault.label}",
            )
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

        simulated = [i for i in incidents if i["simulated"] and i["zone"] == fault.zone]
        assert any(i["kind"] == "outage" and i["severity"] >= MAJOR_SEVERITY for i in simulated), simulated
