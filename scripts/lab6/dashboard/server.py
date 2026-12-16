#!/usr/bin/env python3
"""
Lab 6 live dashboard.

    uv run lab6-dashboard            # http://localhost:8070

What it does:
  1. Follows `chat_messages` (what customers typed) and `chat_messages_redacted`
     (what AI_DETECT_PII let through) in Kafka.
  2. Serves one page that updates every second: messages and PII per minute,
     the PII types found, the live feed side by side, and how long redaction took.
  3. Sends a message typed on the page to `chat_messages`, labelled
     simulated = TRUE, and shows what Flink did with it.

Standard library HTTP server + confluent-kafka; no extra dependencies.
"""

from __future__ import annotations

import argparse
import json
import logging
import queue
import re
import signal
import statistics
import sys
import threading
import time
import webbrowser
from collections import Counter, deque
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.common.system_certs import use_system_certs
from scripts.lab6.kafka import MESSAGES, REDACTED, MessageSender, credentials, end_offset, kafka_conf, schema_registry

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).parent / "static"
DEFAULT_PORT = 8070
LOOKBACK_MS = 30 * 60_000  # on start, read the last 30 minutes of both topics
MINUTES_SHOWN = 30
FEED_SIZE = 40
MAX_TEXT = 500  # longest message the page may send
# NimbusCart's cost of one exposed record (breach handling, notification, fines), used for "cost avoided".
COST_PER_RECORD = 150
# A message older than this when its redacted copy arrives was read back from history, not redacted live.
MAX_LIVE_LATENCY_S = 120

# One-click messages for the page, each checked against AI_DETECT_PII's default model (Piiranha).
SAMPLES = [
    {
        "label": "Name + card",
        "text": "Hi, this is Daniel Okafor. My card 4532 7781 0923 4410 was charged twice for NC-118204.",
    },
    {"label": "SSN", "text": "For the credit check you asked for, my SSN is 512-44-7821."},
    {
        "label": "Address + phone",
        "text": "Please deliver to 742 Evergreen Terrace, Springfield, and call me on (555) 301-7744.",
    },
    {"label": "Hidden email", "text": "my email is jon dot reyes at gmail dot com and my DOB is 4 March 1988"},
    {"label": "No PII", "text": "Will the rain jacket be back in stock this week?"},
]

# AI_DETECT_PII's mask strategy puts the type in place of each item: "<CREDITCARDNUMBER>".
MASK_TOKEN = re.compile(r"<([A-Z][A-Z_]*)>")


def _ms(value: Any) -> int:
    """Avro timestamps arrive as datetimes (aware or naive); treat naive as UTC."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.timestamp() * 1000)
    return int(value)


def pii_types(redacted: str) -> list[str]:
    """The PII types masked in a redacted message, in order of first appearance, without duplicates."""
    return list(dict.fromkeys(MASK_TOKEN.findall(redacted or "")))


class LabState:
    """Everything the page shows. Written by the Kafka threads, read by HTTP threads."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.started_ms = int(time.time() * 1000)
        self.raw: dict[str, dict[str, Any]] = {}  # message_id -> what the customer typed
        self.done: dict[str, dict[str, Any]] = {}  # message_id -> what Flink let through
        self.order: deque[str] = deque()  # message ids in arrival order, for pruning
        self.counts = {MESSAGES: 0, REDACTED: 0}
        self.newest_raw = 0  # sent_at of the newest message
        self.newest_done = 0  # sent_at of the newest redacted message
        self.raw_seen = 0.0  # wall clock of the last record read, per topic
        self.done_seen = 0.0
        self.latencies: deque[float] = deque(maxlen=50)
        self.sent: dict[str, int] = {}  # message ids sent from this page -> wall-clock send time (ms)

    def _prune(self) -> None:
        cutoff = max(self.newest_raw, self.newest_done) - LOOKBACK_MS
        while self.order and self.raw.get(self.order[0], self.done.get(self.order[0], {})).get("sent", cutoff) < cutoff:
            old = self.order.popleft()
            self.raw.pop(old, None)
            self.done.pop(old, None)

    def on_message(self, rec: dict[str, Any]) -> None:
        mid = str(rec["message_id"])
        with self.lock:
            self.counts[MESSAGES] += 1
            self.raw_seen = time.time()
            sent = _ms(rec["sent_at"])
            if mid not in self.raw and mid not in self.done:
                self.order.append(mid)
            self.raw[mid] = {
                "sent": sent,
                "text": str(rec.get("message") or ""),
                "simulated": bool(rec.get("simulated")),
            }
            self.newest_raw = max(self.newest_raw, sent)
            if self.counts[MESSAGES] % 200 == 0:
                self._prune()

    def on_redacted(self, rec: dict[str, Any]) -> None:
        mid = str(rec["message_id"])
        now = time.time()
        with self.lock:
            self.counts[REDACTED] += 1
            self.done_seen = now
            sent = _ms(rec["sent_at"])
            if mid not in self.raw and mid not in self.done:
                self.order.append(mid)
            # How long after the message was sent its redacted copy arrived. Only for messages sent while
            # the dashboard was open: older ones are being read back from the topic.
            age = now - sent / 1000
            latency = age if sent >= self.started_ms and age <= MAX_LIVE_LATENCY_S else None
            if mid in self.sent:  # sent from this page: time it from the click, not from the record
                latency = now - self.sent[mid] / 1000
            if latency is not None and mid not in self.done:
                self.latencies.append(latency)
            self.done[mid] = {
                "sent": sent,
                "redacted": str(rec.get("redacted_message") or ""),
                "has_pii": bool(rec.get("has_pii")),
                "types": pii_types(str(rec.get("redacted_message") or "")),
                "simulated": bool(rec.get("simulated")),
                "latency": latency,
            }
            self.newest_done = max(self.newest_done, sent)

    def remember_sent(self, message_id: str, sent_ms: int) -> None:
        with self.lock:
            self.sent[message_id] = sent_ms

    # ── reader ───────────────────────────────────────────────────────────────
    def _row(self, mid: str) -> dict[str, Any]:
        raw, done = self.raw.get(mid), self.done.get(mid)
        base = raw or done or {}
        return {
            "id": mid,
            "sent": base.get("sent"),
            "text": raw["text"] if raw else None,
            "redacted": done["redacted"] if done else None,
            "has_pii": done["has_pii"] if done else None,
            "types": done["types"] if done else [],
            "simulated": base.get("simulated", False),
            "latency": done["latency"] if done else None,
        }

    def snapshot(self, watch: str | None = None) -> dict[str, Any]:
        with self.lock:
            now_ms = max(self.newest_raw, self.newest_done)
            minute = 60_000
            first = (now_ms // minute - MINUTES_SHOWN + 1) * minute if now_ms else 0
            per_min_total = [0] * MINUTES_SHOWN
            per_min_pii = [0] * MINUTES_SHOWN
            types: Counter[str] = Counter()
            pii_messages = 0
            for mid in self.order:
                d = self.done.get(mid)
                if d is None:
                    continue
                if d["has_pii"]:
                    pii_messages += 1
                    types.update(d["types"])
                i = (d["sent"] - first) // minute
                if 0 <= i < MINUTES_SHOWN:
                    per_min_total[i] += 1
                    per_min_pii[i] += int(d["has_pii"])
            feed_ids = [m for m in reversed(self.order) if m in self.done][:FEED_SIZE]
            redacted_total = sum(1 for m in self.order if m in self.done)
            raw_total = sum(1 for m in self.order if m in self.raw)
            return {
                "now": now_ms or None,
                "minutes": {"first": first, "total": per_min_total, "pii": per_min_pii},
                "types": types.most_common(),
                "feed": [self._row(m) for m in feed_ids],
                "redacted_total": redacted_total,
                "raw_total": raw_total,
                "pii_messages": pii_messages,
                "cost_per_record": COST_PER_RECORD,
                "latency": {
                    "median": statistics.median(self.latencies) if self.latencies else None,
                    "last": self.latencies[-1] if self.latencies else None,
                },
                "pipeline": {
                    "raw_age": time.time() - self.raw_seen if self.raw_seen else None,
                    "done_age": time.time() - self.done_seen if self.done_seen else None,
                    # How far the redacted table is behind the raw stream, in message time
                    "lag_s": (self.newest_raw - self.newest_done) / 1000 if self.newest_done else None,
                    "counts": dict(self.counts),
                },
                "watch": self._row(watch) if watch and (watch in self.raw or watch in self.done) else None,
                "samples": SAMPLES,
            }


class TableFollower(threading.Thread):
    """Reads one table's topic from LOOKBACK_MS ago and keeps following it."""

    def __init__(self, topic: str, creds: dict[str, str], handler: Any, stop: threading.Event):
        super().__init__(daemon=True, name=f"follow-{topic}")
        self.topic, self.handler, self.stop = topic, handler, stop
        self.deserializer = AvroDeserializer(schema_registry(creds))
        self.consumer = Consumer(
            {
                **kafka_conf(creds),
                "group.id": f"lab6-dashboard-{topic}-{int(time.time())}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                # Flink commits its output transactionally about once a minute. Reading
                # uncommitted records shows results the moment Flink writes them.
                "isolation.level": "read_uncommitted",
                "topic.metadata.refresh.interval.ms": 5000,
            }
        )

    @staticmethod
    def _start_from_lookback(consumer: Consumer, partitions: list) -> None:
        since = int(time.time() * 1000) - LOOKBACK_MS
        for p in partitions:
            p.offset = since
        try:
            partitions = consumer.offsets_for_times(partitions, timeout=10)
        except Exception as e:  # fall back to reading from the beginning
            logger.debug("offsets_for_times failed: %s", e)
            for p in partitions:
                p.offset = OFFSET_BEGINNING
        consumer.assign(partitions)

    def run(self) -> None:
        self.consumer.subscribe([self.topic], on_assign=self._start_from_lookback)
        ctx = SerializationContext(self.topic, MessageField.VALUE)
        while not self.stop.is_set():
            msg = self.consumer.poll(0.5)
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if err.code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logger.debug("%s: %s", self.topic, err)
                continue
            try:
                record = self.deserializer(msg.value(), ctx)
            except Exception as e:  # schema not registered yet, or a tombstone
                logger.debug("%s: skipped record: %s", self.topic, e)
                continue
            if record:
                try:
                    self.handler(record)
                except (KeyError, TypeError, ValueError) as e:  # a record without the columns we expect
                    logger.debug("%s: unexpected record: %s", self.topic, e)
        self.consumer.close()


class Sender(threading.Thread):
    """Sends messages typed on the page, one at a time, off the HTTP threads."""

    def __init__(self, creds: dict[str, str], state: LabState, stop: threading.Event):
        super().__init__(daemon=True, name="sender")
        self.creds, self.state, self.stop = creds, state, stop
        self.jobs: queue.Queue[tuple[str, queue.Queue[dict[str, Any]]]] = queue.Queue()
        self._sender: MessageSender | None = None

    def send(self, text: str) -> dict[str, Any]:
        reply: queue.Queue[dict[str, Any]] = queue.Queue()
        self.jobs.put((text, reply))
        try:
            return reply.get(timeout=30)
        except queue.Empty:
            return {"error": "Sending took longer than 30 s. Is your network blocking port 9092?"}

    def run(self) -> None:
        try:  # connect before the first click, so its timing shows Flink, not the connection set-up
            self._sender = MessageSender(self.creds)
            self._sender.warm_up()
        except Exception as e:  # sending retries (and reports) on the first click
            logger.debug("sender warm-up failed: %s", e)
            self._sender = None
        while not self.stop.is_set():
            try:
                text, reply = self.jobs.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                if self._sender is None:
                    self._sender = MessageSender(self.creds)
                result = self._sender.send(text)
                self.state.remember_sent(result["message_id"], result["sent_ms"])
                reply.put(result)
            except Exception as e:
                reply.put({"error": str(e)})


def make_handler(state: LabState, sender: Sender) -> type[BaseHTTPRequestHandler]:
    index = (STATIC_DIR / "index.html").read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            logger.debug(fmt, *args)

        def _send(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
            self._send(status, json.dumps(payload, separators=(",", ":")).encode(), "application/json")

        def do_GET(self) -> None:
            parts = urlsplit(self.path)
            if parts.path in ("/", "/index.html"):
                self._send(HTTPStatus.OK, index, "text/html; charset=utf-8")
            elif parts.path == "/api/state":
                watch = dict(p.split("=", 1) for p in parts.query.split("&") if "=" in p).get("watch")
                self._json(state.snapshot(watch))
            elif parts.path == "/healthz":
                self._json({"ok": True})
            else:
                self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain")

        def do_POST(self) -> None:
            if urlsplit(self.path).path != "/api/send":
                self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain")
                return
            try:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(min(length, 10_000)) or b"{}")
                text = str(body.get("text") or "").strip()
            except (ValueError, TypeError):
                self._json({"error": 'Send JSON like {"text": "..."}'}, HTTPStatus.BAD_REQUEST)
                return
            if not text:
                self._json({"error": "Type a message first."}, HTTPStatus.BAD_REQUEST)
                return
            if len(text) > MAX_TEXT:
                self._json({"error": f"Keep it under {MAX_TEXT} characters."}, HTTPStatus.BAD_REQUEST)
                return
            result = sender.send(text)
            self._json(result, HTTPStatus.SERVICE_UNAVAILABLE if "error" in result else HTTPStatus.OK)

    return Handler


class DashboardServer(ThreadingHTTPServer):
    # On Windows, SO_REUSEADDR lets a second process bind a port that is already
    # in use, which would hide a second dashboard instead of refusing it.
    allow_reuse_address = sys.platform != "win32"
    daemon_threads = True


def main() -> None:
    try:
        run()
    except KeyboardInterrupt:  # Ctrl+C during start-up, before the signal handlers are installed
        print("\n✓ Stopped.")


def run() -> None:
    use_system_certs()
    if hasattr(sys.stdout, "reconfigure"):  # a redirected stdout on Windows can't encode ✓/✗
        sys.stdout.reconfigure(line_buffering=True, errors="replace")
        sys.stderr.reconfigure(errors="replace")  # type: ignore[union-attr]
    parser = argparse.ArgumentParser(description="Lab 6 live dashboard")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--no-browser", action="store_true", help="Don't open a browser tab")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING, format="%(levelname)s %(message)s")

    try:
        creds = credentials()
        if not end_offset(MESSAGES, creds):  # fail now, in plain words, rather than show an empty dashboard
            sys.exit("✗ No chat messages yet. Run `uv run deploy lab6`, then try again in a minute.")
    except RuntimeError as e:
        sys.exit(f"✗ {e}")

    stop = threading.Event()
    state = LabState()
    sender = Sender(creds, state, stop)

    try:  # bind first, so a second dashboard is refused before it starts reading Kafka
        server = DashboardServer(("127.0.0.1", args.port), make_handler(state, sender))
    except OSError as e:
        sys.exit(
            f"✗ Can't use port {args.port} ({e.strerror}). Is `uv run lab6-dashboard` already running? "
            f"Stop it, or run `uv run lab6-dashboard --port {args.port + 1}`"
        )

    TableFollower(MESSAGES, creds, state.on_message, stop).start()
    TableFollower(REDACTED, creds, state.on_redacted, stop).start()
    sender.start()

    url = f"http://localhost:{args.port}"
    print(f"\n  Lab 6 dashboard → {url}")
    print("  Press Ctrl+C to stop.\n")

    def shutdown(*_: Any) -> None:
        stop.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    if not args.no_browser:
        threading.Timer(1.0, webbrowser.open, args=(url,)).start()
    server.serve_forever()
    print("\n  Dashboard stopped.")


if __name__ == "__main__":
    main()
