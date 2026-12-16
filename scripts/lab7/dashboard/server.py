#!/usr/bin/env python3
"""
Lab 7 live dashboard.

    uv run lab7-dashboard            # http://localhost:8070

What it does:
  1. Follows `product_reviews` (what customers posted), `review_sentiment`
     (AI_SENTIMENT's score per review and aspect), `aspect_alerts` (the
     one-minute alerts) and `review_sentiment_llm` (Sonnet + AI_SENTIMENT, for
     reviews posted from the page) in Kafka.
  2. Serves one page that updates every second: sentiment per product and
     aspect, the alerts, sentiment by platform, and the live reviews.
  3. Posts a review typed on the page to `product_reviews`, labelled
     simulated = TRUE, and shows how Flink scored it.

Standard library HTTP server + confluent-kafka; no extra dependencies.
"""

from __future__ import annotations

import argparse
import json
import logging
import queue
import signal
import statistics
import sys
import threading
import time
import webbrowser
from collections import deque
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
from scripts.lab7.kafka import (
    ALERTS,
    LLM,
    REVIEWS,
    SCORED,
    ReviewSender,
    credentials,
    end_offset,
    kafka_conf,
    schema_registry,
)

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).parent / "static"
DEFAULT_PORT = 8070
LOOKBACK_MS = 30 * 60_000  # on start, read the last 30 minutes of every topic
FEED_SIZE = 40
MAX_TEXT = 500  # longest review the page may post
BURST_SIZE = 5  # reviews sent by "Post 5 complaints"
# An alert stays "live" on a product card for this long after its window ends.
ALERT_LIVE_MS = 2 * 60_000
# A review older than this when its score arrives was read back from history, not scored live.
MAX_LIVE_LATENCY_S = 120

PRODUCTS = ["Nimbus Buds", "Nimbus Watch", "Nimbus Speaker", "Nimbus Pad"]
ASPECTS = ["battery", "sound", "price", "delivery"]
PLATFORMS = ["web store", "mobile app", "marketplace", "social"]

# One-click reviews for the page. Each talks about one aspect: the model scores those reliably.
SAMPLES = {
    "battery": {
        "good": "The battery is amazing, it easily lasts all day.",
        "bad": "The battery is dead by lunchtime.",
    },
    "sound": {
        "good": "Love the sound, rich bass and clear highs.",
        "bad": "The sound keeps crackling and cutting out.",
    },
    "price": {
        "good": "Excellent price, cheaper than the big brands.",
        "bad": "Overpriced, the price is not worth it.",
    },
    "delivery": {
        "good": "Delivery was next day, very impressed.",
        "bad": "Delivery was late and the box was crushed.",
    },
}
# Reviews AI_SENTIMENT alone gets wrong or can't score, and Sonnet + AI_SENTIMENT gets right (checked).
TRICKY = [
    {"label": "left in the rain", "text": "The order was left outside and it was raining."},
    {"label": "shipping + cost", "text": "Shipping took ages and it costs way too much for what it is."},
    {"label": "great sound, weak battery", "text": "Love the sound, but the battery barely lasts two hours."},
    {"label": "great battery, tinny sound", "text": "The battery is great, but the sound is tinny."},
]
# "Post 5 complaints": different wordings, so it looks like five customers, not one.
BURST = {
    "battery": [
        "The battery is dead by lunchtime.",
        "Battery drains in a few hours, very disappointing.",
        "The battery barely holds a charge overnight.",
        "Terrible battery, it died during my morning run.",
        "The battery lasts two hours at most, so annoying.",
    ],
    "sound": [
        "The sound keeps crackling and cutting out.",
        "The sound is tinny and muffled.",
        "Terrible sound, it distorts at any volume.",
        "The sound crackles every few seconds, really annoying.",
        "Awful sound, worse than my old cheap speaker.",
    ],
    "price": [
        "Overpriced, the price is not worth it.",
        "The price is way too high for what it is.",
        "The price is ridiculous.",
        "Terrible price, I found better for half.",
        "The price is a rip-off for this quality.",
    ],
    "delivery": [
        "Delivery was late and the box was crushed.",
        "Slow delivery and nobody updated me.",
        "Delivery was two weeks late, really frustrating.",
        "Terrible delivery, the parcel was left in the rain.",
        "Delivery was a mess, it went to the wrong address.",
    ],
}


def _ms(value: Any) -> int:
    """Avro timestamps arrive as datetimes (aware or naive); treat naive as UTC."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.timestamp() * 1000)
    return int(value)


class LabState:
    """Everything the page shows. Written by the Kafka threads, read by HTTP threads."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.started_ms = int(time.time() * 1000)
        self.reviews: dict[str, dict[str, Any]] = {}  # review_id -> what the customer posted
        self.scores: dict[str, list[dict[str, Any]]] = {}  # review_id -> [{aspect, sentiment, score}]
        self.latency: dict[str, float] = {}  # review_id -> seconds from posting to its first score
        self.order: deque[str] = deque()  # review ids in arrival order, for pruning
        self.llm: dict[str, list[dict[str, Any]]] = {}  # review_id -> Sonnet + AI_SENTIMENT scores
        self.llm_latency: dict[str, float] = {}
        self.alerts: dict[tuple[int, str, str], dict[str, Any]] = {}  # (window_end, product, aspect) -> alert
        self.counts = {REVIEWS: 0, SCORED: 0, ALERTS: 0, LLM: 0}
        self.newest_review = 0  # posted_at of the newest review
        self.newest_scored = 0  # posted_at of the newest scored review
        self.seen = {REVIEWS: 0.0, SCORED: 0.0, ALERTS: 0.0, LLM: 0.0}  # wall clock of the last record read, per topic
        self.latencies: deque[float] = deque(maxlen=50)
        self.sent: dict[str, int] = {}  # review ids posted from this page -> wall-clock send time (ms)

    def _prune(self) -> None:
        cutoff = max(self.newest_review, self.newest_scored) - LOOKBACK_MS
        while self.order and self.reviews.get(self.order[0], {}).get("posted", cutoff) < cutoff:
            old = self.order.popleft()
            self.reviews.pop(old, None)
            self.scores.pop(old, None)
            self.latency.pop(old, None)
            self.llm.pop(old, None)
            self.llm_latency.pop(old, None)
        for key in [k for k in self.alerts if k[0] < cutoff]:
            del self.alerts[key]

    def _track(self, rid: str) -> None:
        if rid not in self.reviews and rid not in self.scores:
            self.order.append(rid)

    def on_review(self, rec: dict[str, Any]) -> None:
        rid = str(rec["review_id"])
        with self.lock:
            self.counts[REVIEWS] += 1
            self.seen[REVIEWS] = time.time()
            posted = _ms(rec["posted_at"])
            self._track(rid)
            self.reviews[rid] = {
                "posted": posted,
                "product": str(rec.get("product") or ""),
                "platform": str(rec.get("platform") or ""),
                "text": str(rec.get("review") or ""),
                "simulated": bool(rec.get("simulated")),
            }
            self.newest_review = max(self.newest_review, posted)
            if self.counts[REVIEWS] % 200 == 0:
                self._prune()

    def on_scored(self, rec: dict[str, Any]) -> None:
        rid = str(rec["review_id"])
        now = time.time()
        with self.lock:
            self.counts[SCORED] += 1
            self.seen[SCORED] = now
            posted = _ms(rec["posted_at"])
            self._track(rid)
            if rid not in self.reviews:  # the score arrived first: keep what the score row carries
                self.reviews[rid] = {
                    "posted": posted,
                    "product": str(rec.get("product") or ""),
                    "platform": str(rec.get("platform") or ""),
                    "text": str(rec.get("review") or ""),
                    "simulated": bool(rec.get("simulated")),
                }
            rows = self.scores.setdefault(rid, [])
            aspect = str(rec.get("aspect") or "")
            if all(r["aspect"] != aspect for r in rows):
                rows.append({"aspect": aspect, "sentiment": str(rec.get("sentiment") or ""), "score": rec.get("score")})
            if rid not in self.latency:
                # Only for reviews posted while the dashboard was open: older ones are read back from history.
                age = now - posted / 1000
                latency = age if posted >= self.started_ms and age <= MAX_LIVE_LATENCY_S else None
                if rid in self.sent:  # posted from this page: time it from the click
                    latency = now - self.sent[rid] / 1000
                if latency is not None:
                    self.latency[rid] = latency
                    self.latencies.append(latency)
            self.newest_scored = max(self.newest_scored, posted)

    def on_llm(self, rec: dict[str, Any]) -> None:
        rid = str(rec["review_id"])
        now = time.time()
        with self.lock:
            self.counts[LLM] += 1
            self.seen[LLM] = now
            rows = self.llm.setdefault(rid, [])
            aspect = str(rec.get("aspect") or "")
            if all(r["aspect"] != aspect for r in rows):
                rows.append({"aspect": aspect, "sentiment": str(rec.get("sentiment") or ""), "score": rec.get("score"),
                             "line": str(rec.get("sonnet_line") or "")})  # fmt: skip
            if rid not in self.llm_latency and rid in self.sent:
                self.llm_latency[rid] = now - self.sent[rid] / 1000

    def on_alert(self, rec: dict[str, Any]) -> None:
        with self.lock:
            self.counts[ALERTS] += 1
            self.seen[ALERTS] = time.time()
            end = _ms(rec["window_end"])
            key = (end, str(rec.get("product") or ""), str(rec.get("aspect") or ""))
            self.alerts[key] = {
                "end": end,
                "product": key[1],
                "aspect": key[2],
                "negative": int(rec.get("negative") or 0),
                "reviews": int(rec.get("reviews") or 0),
            }

    def remember_sent(self, review_id: str, sent_ms: int) -> None:
        with self.lock:
            self.sent[review_id] = sent_ms

    # ── reader ───────────────────────────────────────────────────────────────
    def _row(self, rid: str) -> dict[str, Any]:
        review = self.reviews.get(rid, {})
        return {
            "id": rid,
            "posted": review.get("posted"),
            "product": review.get("product"),
            "platform": review.get("platform"),
            "text": review.get("text"),
            "simulated": review.get("simulated", False),
            "scores": self.scores.get(rid),
            "latency": self.latency.get(rid),
            "llm": self.llm.get(rid),
            "llm_latency": self.llm_latency.get(rid),
        }

    def snapshot(self, watch: str | None = None) -> dict[str, Any]:
        with self.lock:
            now_ms = max(self.newest_review, self.newest_scored)
            empty = {"positive": 0, "negative": 0, "neutral": 0}
            products = {p: {a: dict(empty) for a in ASPECTS} for p in PRODUCTS}
            platforms = {p: dict(empty) for p in PLATFORMS}
            totals = dict(empty)
            scored_reviews = 0
            for rid in self.order:
                rows = self.scores.get(rid)
                if not rows:
                    continue
                scored_reviews += 1
                review = self.reviews.get(rid, {})
                for r in rows:
                    s = r["sentiment"] if r["sentiment"] in empty else "neutral"
                    totals[s] += 1
                    if review.get("product") in products and r["aspect"] in ASPECTS:
                        products[review["product"]][r["aspect"]][s] += 1
                    if review.get("platform") in platforms:
                        platforms[review["platform"]][s] += 1
            alerts = sorted(self.alerts.values(), key=lambda a: (a["end"], a["product"], a["aspect"]), reverse=True)
            newest_alert = max((a["end"] for a in alerts), default=0)
            live_from = max(now_ms, newest_alert) - ALERT_LIVE_MS
            live = sorted({(a["product"], a["aspect"]) for a in alerts if a["end"] >= live_from})
            feed_ids = [r for r in reversed(self.order) if self.scores.get(r)][:FEED_SIZE]
            return {
                "now": now_ms or None,
                "products": products,
                "platforms": platforms,
                "totals": totals,
                "scored_reviews": scored_reviews,
                "alerts": alerts[:30],
                "live_alerts": [list(x) for x in live],
                "feed": [self._row(r) for r in feed_ids],
                "latency": {
                    "median": statistics.median(self.latencies) if self.latencies else None,
                    "last": self.latencies[-1] if self.latencies else None,
                },
                "pipeline": {
                    "ages": {t: (time.time() - s if s else None) for t, s in self.seen.items()},
                    # How far the scores are behind the review stream, in posting time
                    "lag_s": (self.newest_review - self.newest_scored) / 1000 if self.newest_scored else None,
                    "counts": dict(self.counts),
                },
                "watch": [self._row(w) for w in (watch or "").split(",") if w in self.reviews or w in self.scores],
                "samples": SAMPLES,
                "tricky": TRICKY,
                "products_list": PRODUCTS,
                "platforms_list": PLATFORMS,
                "aspects": ASPECTS,
                "burst_size": BURST_SIZE,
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
                "group.id": f"lab7-dashboard-{topic}-{int(time.time())}",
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
    """Posts reviews typed on the page, off the HTTP threads."""

    def __init__(self, creds: dict[str, str], state: LabState, stop: threading.Event):
        super().__init__(daemon=True, name="sender")
        self.creds, self.state, self.stop = creds, state, stop
        self.jobs: queue.Queue[tuple[list[tuple[str, str, str]], queue.Queue[dict[str, Any]]]] = queue.Queue()
        self._sender: ReviewSender | None = None

    def send(self, reviews: list[tuple[str, str, str]]) -> dict[str, Any]:
        """Post (text, product, platform) reviews; returns their ids, or an error."""
        reply: queue.Queue[dict[str, Any]] = queue.Queue()
        self.jobs.put((reviews, reply))
        try:
            return reply.get(timeout=60)
        except queue.Empty:
            return {"error": "Posting took longer than 60 s. Is your network blocking port 9092?"}

    def run(self) -> None:
        try:  # connect before the first click, so its timing shows Flink, not the connection set-up
            self._sender = ReviewSender(self.creds)
            self._sender.warm_up()
        except Exception as e:  # posting retries (and reports) on the first click
            logger.debug("sender warm-up failed: %s", e)
            self._sender = None
        while not self.stop.is_set():
            try:
                reviews, reply = self.jobs.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                if self._sender is None:
                    self._sender = ReviewSender(self.creds)
                ids = []
                for text, product, platform in reviews:
                    result = self._sender.send(text, product, platform)
                    self.state.remember_sent(result["review_id"], result["sent_ms"])
                    ids.append(result["review_id"])
                reply.put({"review_ids": ids})
            except Exception as e:
                reply.put({"error": str(e)})


def parse_post(body: dict[str, Any]) -> list[tuple[str, str, str]]:
    """The reviews a POST /api/send body asks for. ValueError with a plain message if it's invalid."""
    product = str(body.get("product") or "")
    platform = str(body.get("platform") or "web store")
    if product not in PRODUCTS:
        raise ValueError("Pick a product first.")
    if platform not in PLATFORMS:
        raise ValueError("Pick a platform first.")
    burst = body.get("burst")
    if burst:
        if burst not in BURST:
            raise ValueError(f"Pick one of: {', '.join(ASPECTS)}.")
        return [(text, product, platform) for text in BURST[burst][:BURST_SIZE]]
    text = str(body.get("text") or "").strip()
    if not text:
        raise ValueError("Write a review first.")
    if len(text) > MAX_TEXT:
        raise ValueError(f"Keep it under {MAX_TEXT} characters.")
    return [(text, product, platform)]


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
                if not isinstance(body, dict):
                    raise ValueError
            except (ValueError, TypeError):
                self._json(
                    {"error": 'Send JSON like {"text": "...", "product": "Nimbus Buds"}'}, HTTPStatus.BAD_REQUEST
                )
                return
            try:
                reviews = parse_post(body)
            except ValueError as e:
                self._json({"error": str(e)}, HTTPStatus.BAD_REQUEST)
                return
            result = sender.send(reviews)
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
    parser = argparse.ArgumentParser(description="Lab 7 live dashboard")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--no-browser", action="store_true", help="Don't open a browser tab")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING, format="%(levelname)s %(message)s")

    try:
        creds = credentials()
        if not end_offset(REVIEWS, creds):  # fail now, in plain words, rather than show an empty dashboard
            sys.exit("✗ No reviews yet. Run `uv run deploy lab7`, then try again in a minute.")
    except RuntimeError as e:
        sys.exit(f"✗ {e}")

    stop = threading.Event()
    state = LabState()
    sender = Sender(creds, state, stop)

    try:  # bind first, so a second dashboard is refused before it starts reading Kafka
        server = DashboardServer(("127.0.0.1", args.port), make_handler(state, sender))
    except OSError as e:
        sys.exit(
            f"✗ Can't use port {args.port} ({e.strerror}). Is a lab dashboard already running? "
            f"Stop it, or run `uv run lab7-dashboard --port {args.port + 1}`"
        )

    TableFollower(REVIEWS, creds, state.on_review, stop).start()
    TableFollower(SCORED, creds, state.on_scored, stop).start()
    TableFollower(ALERTS, creds, state.on_alert, stop).start()
    TableFollower(LLM, creds, state.on_llm, stop).start()
    sender.start()

    url = f"http://localhost:{args.port}"
    print(f"\n  Lab 7 dashboard → {url}")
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
