"""Lab 7 E2E test: validate the walkthrough end-to-end.

  1. `uv run deploy` (via the session fixture) starts the Flink Faker stream:
     product_reviews grows by one review every 10 seconds.
  2. The walkthrough's pipeline SQL runs: review_sentiment scores every review
     per aspect (Nimbus Watch battery mostly negative), and aspect_alerts fires
     for Watch battery and Pad price, not for the Buds.
  3. With `uv run lab7-dashboard` running, a review posted from it is scored
     within seconds, and a tricky review AI_SENTIMENT alone can't score is
     scored by AI_COMPLETE + AI_SENTIMENT.

Requires the AI_SENTIMENT Early Access for the org.
"""

import json
import os
import signal
import subprocess
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from scripts.common.sql_extractors import extract_sql_blocks, extract_sql_object, is_executable_pipeline_sql
from scripts.lab7.dashboard.server import SAMPLES, TRICKY
from scripts.lab7.kafka import ALERTS, REVIEWS, SCORED, end_offset
from scripts.tests.helpers.kafka_helper import poll_topic
from scripts.tests.helpers.poll import poll_until

PROJECT_ROOT = Path(__file__).parent.parent.parent.parent
WALKTHROUGH = PROJECT_ROOT / "Lab7-Walkthrough.md"
DASHBOARD_PORT = 8776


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


def _dashboard(path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"http://127.0.0.1:{DASHBOARD_PORT}{path}",
        data=data,
        method="POST" if body is not None else "GET",
        headers={"Content-Type": "application/json"},
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=65) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, {}
    except OSError:
        return 0, {}


class TestLab7:
    """Lab 7 E2E: Faker stream, the sentiment and alert tables, and complaints posted from the dashboard."""

    @pytest.mark.order(1)
    def test_faker_stream_running(self, deployed_environment: dict[str, Any]) -> None:
        """Deploy starts the Faker INSERT: product_reviews keeps growing."""
        creds = deployed_environment["kafka_creds"]
        first = poll_until(
            getter=lambda: end_offset(REVIEWS, creds),
            condition=lambda n: n > 0,
            timeout=300,
            interval=10,
            description="product_reviews has reviews",
        )
        poll_until(
            getter=lambda: end_offset(REVIEWS, creds),
            condition=lambda n: n >= first + 6,
            timeout=180,
            interval=10,
            description="product_reviews keeps growing (one review every 10 seconds)",
        )

    @pytest.mark.order(2)
    def test_walkthrough_pipeline(self, deployed_environment: dict[str, Any]) -> None:
        """Run every pipeline block from the walkthrough; scores and alerts tell the launch story."""
        flink = deployed_environment["flink"]
        creds = deployed_environment["kafka_creds"]

        blocks = [b for b in extract_sql_blocks(WALKTHROUGH) if is_executable_pipeline_sql(b["sql"])]
        assert blocks, "No pipeline SQL found in Lab7-Walkthrough.md"
        for i, block in enumerate(blocks):
            obj = extract_sql_object(block["sql"])
            name = f"test-lab7-{i}-{(obj[1] if obj else 'block').replace('_', '-')}"[:60]
            print(f"[{i + 1}/{len(blocks)}] {name}: {block['header']}")
            flink.ensure_statement(name, block["sql"], timeout=300)

        scores = poll_until(
            getter=lambda: poll_topic(creds, SCORED, 60, 60),
            condition=lambda rows: len(rows) >= 60,
            timeout=900,
            interval=20,
            description="review_sentiment has 60 scores",
        )
        assert {"review_id", "product", "platform", "aspect", "sentiment", "score"} <= set(scores[0])
        assert {r["sentiment"] for r in scores} <= {"positive", "negative", "neutral", "unknown"}
        scores = [r for r in scores if r["sentiment"] != "unknown"]  # unknown: aspect not mentioned
        watch = [r for r in scores if r["product"] == "Nimbus Watch" and r["aspect"] == "battery"]
        buds = [r for r in scores if r["product"] == "Nimbus Buds"]
        neg = lambda rows: sum(r["sentiment"] == "negative" for r in rows) / max(1, len(rows))  # noqa: E731
        assert neg(watch) > 0.5, f"Nimbus Watch battery should be mostly negative, got {neg(watch):.0%}"
        assert neg(buds) < 0.3, f"Nimbus Buds should be mostly positive, got {neg(buds):.0%}"

        alerts = poll_until(
            getter=lambda: poll_topic(creds, ALERTS, 10, 60),
            condition=lambda rows: (
                {(a["product"], a["aspect"]) for a in rows} >= {("Nimbus Watch", "battery"), ("Nimbus Pad", "price")}
            ),
            timeout=600,
            interval=20,
            description="aspect_alerts fires for Nimbus Watch battery and Nimbus Pad price",
        )
        assert not [a for a in alerts if a["product"] == "Nimbus Buds"], f"Unexpected Buds alert: {alerts}"

    @pytest.mark.order(3)
    def test_dashboard_compare(self, deployed_environment: dict[str, Any]) -> None:
        """A review posted from the dashboard is scored in seconds, both ways."""
        dashboard = _start("lab7-dashboard", "--no-browser", "--port", str(DASHBOARD_PORT))
        try:
            poll_until(
                getter=lambda: _dashboard("/api/state")[1],
                condition=lambda s: bool(s) and s["pipeline"]["lag_s"] is not None and s["pipeline"]["lag_s"] < 60,
                timeout=300,
                interval=5,
                description="the dashboard is live and has caught up",
            )

            # A simple review: AI_SENTIMENT alone scores it in seconds
            status, sent = _dashboard("/api/send", {"text": SAMPLES["battery"]["bad"], "product": "Nimbus Speaker"})
            assert status == 200, f"Post failed: {status} {sent}"
            rid = sent["review_ids"][0]
            row = poll_until(
                getter=lambda: (_dashboard(f"/api/state?watch={rid}")[1].get("watch") or [{}])[0],
                condition=lambda r: bool(r.get("scores")),
                timeout=120,
                interval=1,
                description="the simple review is scored",
            )
            known = [x for x in row["scores"] if x["sentiment"] != "unknown"]
            assert row["simulated"] and [(x["aspect"], x["sentiment"]) for x in known] == [("battery", "negative")], row
            assert row["latency"] < 10, row["latency"]

            # Read any review with an LLM: AI_SENTIMENT alone finds no aspect, AI_COMPLETE + AI_SENTIMENT finds delivery
            status, sent = _dashboard("/api/send", {"text": TRICKY[0]["text"], "product": "Nimbus Speaker"})
            assert status == 200, f"Post failed: {status} {sent}"
            rid = sent["review_ids"][0]
            row = poll_until(
                getter=lambda: (_dashboard(f"/api/state?watch={rid}")[1].get("watch") or [{}])[0],
                condition=lambda r: bool(r.get("llm")),
                timeout=120,
                interval=2,
                description="AI_COMPLETE + AI_SENTIMENT scores the rain review",
            )
            assert all(s["sentiment"] == "unknown" for s in row["scores"] or []), (
                f"AI_SENTIMENT alone should find no aspect: {row['scores']}"
            )
            assert {(s["aspect"], s["sentiment"]) for s in row["llm"]} == {("delivery", "negative")}, row["llm"]
        finally:
            _stop(dashboard)
