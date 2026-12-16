"""Lab 6 E2E test: validate the walkthrough end-to-end.

  1. `uv run deploy` (via the session fixture) starts the Flink Faker stream:
     chat_messages grows by about one message a second, some of them with PII.
  2. The walkthrough's pipeline SQL runs: chat_messages_redacted gets every
     message, PII replaced by type tags, and never the original card numbers or emails.
  3. With `uv run lab6-dashboard` running, a message sent from it is redacted
     within seconds and shows up, redacted, in the dashboard's state.

Requires the AI_DETECT_PII Early Access for the org.
"""

import json
import os
import re
import signal
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from scripts.common.sql_extractors import extract_sql_blocks, extract_sql_object, is_executable_pipeline_sql
from scripts.lab6.dashboard.server import SAMPLES
from scripts.lab6.kafka import MESSAGES, REDACTED, end_offset
from scripts.tests.helpers.kafka_helper import poll_topic
from scripts.tests.helpers.poll import poll_until

PROJECT_ROOT = Path(__file__).parent.parent.parent.parent
WALKTHROUGH = PROJECT_ROOT / "Lab6-Walkthrough.md"
DASHBOARD_PORT = 8775
CARD = re.compile(r"\b4\d{3} \d{4} \d{4} \d{4}\b")
EMAIL = re.compile(r"[\w.]+@\w+\.com")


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
        with opener.open(request, timeout=35) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, {}
    except OSError:
        return 0, {}


class TestLab6:
    """Lab 6 E2E: Faker stream, the redaction table, and a message sent from the dashboard."""

    @pytest.mark.order(1)
    def test_faker_stream_running(self, deployed_environment: dict[str, Any]) -> None:
        """Deploy starts the Faker INSERT: chat_messages keeps growing."""
        creds = deployed_environment["kafka_creds"]
        first = poll_until(
            getter=lambda: end_offset(MESSAGES, creds),
            condition=lambda n: n > 0,
            timeout=300,
            interval=10,
            description="chat_messages has messages",
        )
        poll_until(
            getter=lambda: end_offset(MESSAGES, creds),
            condition=lambda n: n >= first + 20,
            timeout=180,
            interval=10,
            description="chat_messages keeps growing (about one message a second)",
        )

    @pytest.mark.order(2)
    def test_walkthrough_pipeline(self, deployed_environment: dict[str, Any]) -> None:
        """Run every pipeline block from the walkthrough; PII is redacted and never copied."""
        flink = deployed_environment["flink"]
        creds = deployed_environment["kafka_creds"]

        blocks = [b for b in extract_sql_blocks(WALKTHROUGH) if is_executable_pipeline_sql(b["sql"])]
        assert blocks, "No pipeline SQL found in Lab6-Walkthrough.md"
        for i, block in enumerate(blocks):
            obj = extract_sql_object(block["sql"])
            name = f"test-lab6-{i}-{(obj[1] if obj else 'block').replace('_', '-')}"[:60]
            print(f"[{i + 1}/{len(blocks)}] {name}: {block['header']}")
            flink.ensure_statement(name, block["sql"], timeout=300)

        rows = poll_until(
            getter=lambda: poll_topic(creds, REDACTED, 200, 60),
            condition=lambda msgs: len(msgs) >= 200 and sum(bool(m["has_pii"]) for m in msgs) >= 20,
            timeout=900,
            interval=20,
            description="chat_messages_redacted has 200 messages, at least 20 of them with PII",
        )
        assert set(rows[0]) == {
            "message_id", "chat_id", "sent_at", "simulated", "has_pii", "pii_found", "redacted_message",
        }, f"Unexpected columns: {sorted(rows[0])}"  # fmt: skip
        with_pii = [r for r in rows if r["has_pii"]]
        tags = {t for r in with_pii for t in re.findall(r"<([A-Z_]+)>", r["redacted_message"])}
        assert {"EMAIL", "CREDITCARDNUMBER", "SOCIALNUM"} <= tags, f"Expected the common PII types, got {tags}"
        for r in rows:
            assert not CARD.search(r["redacted_message"]), f"Card number not redacted: {r['redacted_message']}"
            assert not EMAIL.search(r["redacted_message"]), f"Email not redacted: {r['redacted_message']}"
            assert (r["pii_found"] > 0) == bool(r["has_pii"])
        no_pii = [r for r in rows if not r["has_pii"]]
        assert no_pii and all("<" not in r["redacted_message"] for r in no_pii), "Messages without PII must pass as is"

    @pytest.mark.order(3)
    def test_dashboard_send(self, deployed_environment: dict[str, Any]) -> None:
        """A message sent from the dashboard is redacted within seconds and shown on the page."""
        dashboard = _start("lab6-dashboard", "--no-browser", "--port", str(DASHBOARD_PORT))
        try:
            snap = poll_until(
                getter=lambda: _dashboard("/api/state")[1],
                condition=lambda s: bool(s) and s["pipeline"]["lag_s"] is not None and s["pipeline"]["lag_s"] < 30,
                timeout=300,
                interval=5,
                description="the dashboard is live and has caught up",
            )
            assert snap["redacted_total"] > 0 and snap["types"], "Dashboard shows no redacted messages or PII types"

            sample = SAMPLES[0]["text"]  # name + card number
            status, sent = _dashboard("/api/send", {"text": sample})
            assert status == 200 and "message_id" in sent, f"Send failed: {status} {sent}"
            started = time.time()
            watch = poll_until(
                getter=lambda: _dashboard(f"/api/state?watch={sent['message_id']}")[1].get("watch"),
                condition=lambda w: bool(w) and w["redacted"] is not None,
                timeout=120,
                interval=1,
                description="the sent message comes back redacted",
            )
            print(f"Redacted {time.time() - started:.1f} s after sending; dashboard measured {watch['latency']:.2f} s")
            assert watch["simulated"] is True
            assert watch["latency"] is not None and watch["latency"] < 10, f"Redaction took {watch['latency']} s"
            assert "<CREDITCARDNUMBER>" in watch["redacted"], watch["redacted"]
            assert not CARD.search(watch["redacted"]), watch["redacted"]
            assert "CREDITCARDNUMBER" in watch["types"]
        finally:
            _stop(dashboard)
