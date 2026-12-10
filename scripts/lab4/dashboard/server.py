#!/usr/bin/env python3
"""
Lab 4 live dashboard.

    uv run lab4-dashboard            # http://localhost:8050

What it does:
  1. Follows the three Lab 4 tables in Kafka (readings, forecasts, anomalies).
  2. Serves one page that charts them and updates every second or so.
  3. Passes the page's "Simulate fault" clicks to `uv run lab4-stream`, which
     produces the readings. The dashboard itself never writes to Kafka.

Standard library HTTP server + confluent-kafka; no extra dependencies.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
import webbrowser
from collections import deque
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.lab4 import stream

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).parent / "static"
READINGS, FORECASTS, ANOMALIES = "transformer_readings", "transformer_forecasts", "transformer_anomalies"
HISTORY_MS = 36 * 60_000  # how much past the chart shows (36 minutes)
FORECAST_HORIZON = 216  # 36 minutes of 10-second steps
KEEP_READINGS = 4 * 3600  # in memory: the last 4 hours of readings
# On start, read only this far back: the forecast topic grows by ~1.9M rows a day, so reading it all gets slow.
LOOKBACK_MS = KEEP_READINGS * 1000
# Deviation (in HUFL units) an anomaly needs before it counts as an alert. Matches
# the walkthrough's `ABS(deviation) > 2`: it keeps simulated faults and drops the
# sub-unit blips left by upsampling hourly data.
ALERT_THRESHOLD = 2.0
# VoltGrid's planning limit for this transformer's load: the peak card turns amber when the
# forecast's high estimate (q90) crosses it, which is when operators move load.
SAFE_LIMIT = 13.0
# Latencies above this come from catch-up bursts (old readings), not live detection.
MAX_LIVE_LATENCY_S = 120


def _ms(value: Any) -> int:
    """Avro timestamps arrive as datetimes (aware or naive); treat naive as UTC."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return int(value.timestamp() * 1000)
    return int(value)


class LabState:
    """Everything the page shows. Written by the Kafka and stream-watcher threads, read by HTTP threads."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.readings: dict[int, tuple[float, bool]] = {}
        self.anomalies: dict[int, tuple[float | None, float | None, float | None, bool, float | None]] = {}
        self.forecasts: dict[int, list[tuple[int, float, float, float]]] = {}
        self.latest_forecast: int | None = None
        self.alerts: deque[dict[str, Any]] = deque(maxlen=50)
        self.latencies: deque[float] = deque(maxlen=20)
        self.counts = {READINGS: 0, FORECASTS: 0, ANOMALIES: 0}
        self.stream: dict[str, Any] | None = None  # /status from lab4-stream, None if it isn't running
        self.started_at = time.time()

    # ── writers ──────────────────────────────────────────────────────────────
    def on_reading(self, rec: dict[str, Any]) -> None:
        with self.lock:
            self.readings[_ms(rec["reading_time"])] = (rec["HUFL"], bool(rec.get("simulated_fault")))
            self.counts[READINGS] += 1
            # One reading per second adds up; keep the last few hours.
            if len(self.readings) > 2 * KEEP_READINGS:
                for old in sorted(self.readings)[:-KEEP_READINGS]:
                    del self.readings[old]
                    self.anomalies.pop(old, None)

    def on_anomaly(self, rec: dict[str, Any]) -> None:
        ts = _ms(rec["reading_time"])
        now = time.time()
        with self.lock:
            self.counts[ANOMALIES] += 1
            flagged = bool(rec.get("is_anomaly"))
            self.anomalies[ts] = (
                rec.get("expected"),
                rec.get("lower_bound"),
                rec.get("upper_bound"),
                flagged,
                rec.get("deviation"),
            )
            # Readings are timestamped when they are taken, so this is how long
            # after the reading Flink's verdict arrived. Only for readings taken
            # while the dashboard was open: older ones are being read back from
            # the topic, so the time they arrive here says nothing about Flink.
            age = now - ts / 1000
            live = ts / 1000 >= self.started_at and age <= MAX_LIVE_LATENCY_S
            latency = age if live else None
            deviation = rec.get("deviation") or 0.0
            if flagged and abs(deviation) > ALERT_THRESHOLD:
                if latency is not None:
                    self.latencies.append(latency)
                self.alerts.appendleft(
                    {
                        "ts": ts,
                        "actual": rec.get("actual"),
                        "expected": rec.get("expected"),
                        "deviation": deviation,
                        "simulated": bool(rec.get("simulated_fault")),
                        "latency": latency,
                    }
                )

    def on_forecast(self, rec: dict[str, Any]) -> None:
        issued = _ms(rec["issued_at"])
        with self.lock:
            self.counts[FORECASTS] += 1
            steps = self.forecasts.setdefault(issued, [])
            steps.append((_ms(rec["forecast_time"]), rec["forecast_mean"], rec["forecast_q10"], rec["forecast_q90"]))
            if len(steps) >= FORECAST_HORIZON and (self.latest_forecast is None or issued > self.latest_forecast):
                self.latest_forecast = issued
                for old in [k for k in self.forecasts if k < issued]:
                    del self.forecasts[old]

    def set_stream(self, status: dict[str, Any] | None) -> None:
        with self.lock:
            self.stream = status

    # ── reader ───────────────────────────────────────────────────────────────
    def _latest_check(self, ts: int | None) -> dict[str, Any] | None:
        """The most recent reading the anomaly check has scored (it trails the stream by ~1 reading)."""
        if ts is None or ts not in self.readings:
            return None
        expected = self.anomalies[ts][0]
        return {"ts": ts, "actual": self.readings[ts][0], "expected": expected}

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            if not self.readings:
                now_ms = None
                actual: list[list[Any]] = []
            else:
                now_ms = max(self.readings)
                start = now_ms - HISTORY_MS
                actual = [[t, round(v, 3), int(sim)] for t, (v, sim) in sorted(self.readings.items()) if t >= start]
            expected = []
            if now_ms is not None:
                start = now_ms - HISTORY_MS
                for t in sorted(k for k in self.anomalies if k >= start):
                    exp, lo, hi, flagged, dev = self.anomalies[t]
                    if exp is not None:
                        expected.append(
                            [
                                t,
                                round(exp, 3),
                                round(lo or exp, 3),
                                round(hi or exp, 3),
                                int(flagged and abs(dev or 0) > ALERT_THRESHOLD),
                            ]
                        )
            forecast = []
            if self.latest_forecast is not None:
                forecast = [
                    [t, round(m, 3), round(lo, 3), round(hi, 3)]
                    for t, m, lo, hi in sorted(self.forecasts[self.latest_forecast])
                ]
            latest_scored = max(self.anomalies) if self.anomalies else None
            current = self.readings.get(now_ms) if now_ms else None
            last_sim = next((a for a in self.alerts if a["simulated"] and a["latency"] is not None), None)
            return {
                "now": now_ms,
                "actual": actual,
                "expected": expected,
                "forecast": forecast,
                "forecast_issued": self.latest_forecast,
                "alerts": list(self.alerts)[:20],
                "alert_count": len(self.alerts),
                "latency": statistics.median(self.latencies) if self.latencies else None,
                "current": current[0] if current else None,
                "checked": self._latest_check(latest_scored),
                "scored_until": latest_scored,
                "counts": dict(self.counts),
                "stream": (
                    {"running": True, "next_at": self.stream.get("next_at")} if self.stream else {"running": False}
                ),
                "fault": self.stream.get("fault") if self.stream else None,
                "last_detection": (
                    {"ts": last_sim["ts"], "latency": last_sim["latency"], "deviation": last_sim["deviation"]}
                    if last_sim
                    else None
                ),
                "faults": [
                    {"key": f.key, "label": f.label, "offset": f.offset, "seconds": f.seconds}
                    for f in stream.FAULTS.values()
                ],
                "threshold": ALERT_THRESHOLD,
                "safe_limit": SAFE_LIMIT,
            }


class TableFollower(threading.Thread):
    """Reads one Lab 4 table's topic from LOOKBACK_MS ago and keeps following it."""

    def __init__(
        self, topic: str, creds: dict[str, str], sr: SchemaRegistryClient, handler: Any, stop: threading.Event
    ):
        super().__init__(daemon=True, name=f"follow-{topic}")
        self.topic, self.handler, self.stop = topic, handler, stop
        self.deserializer = AvroDeserializer(sr)
        self.consumer = Consumer(
            {
                **stream.kafka_conf(creds),
                "group.id": f"lab4-dashboard-{topic}-{int(time.time())}",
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
                self.handler(record)
        self.consumer.close()


class StreamWatcher(threading.Thread):
    """Checks every couple of seconds whether `uv run lab4-stream` is running."""

    def __init__(self, state: LabState, control_url: str, stop: threading.Event):
        super().__init__(daemon=True, name="stream-watcher")
        self.state, self.control_url, self.stop = state, control_url, stop

    def run(self) -> None:
        while not self.stop.is_set():
            try:
                with LOCAL.open(f"{self.control_url}/status", timeout=1) as r:
                    self.state.set_stream(json.load(r))
            except (OSError, ValueError):
                self.state.set_stream(None)
            self.stop.wait(2)


# Loopback calls to lab4-stream skip any system proxy (Windows applies its registry proxy to 127.0.0.1).
LOCAL = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def trigger_fault(control_url: str, key: str) -> tuple[int, dict[str, Any]]:
    """Ask the stream to simulate a fault. Returns (HTTP status, JSON body)."""
    request = urllib.request.Request(f"{control_url}/fault/{key}", method="POST")
    try:
        with LOCAL.open(request, timeout=3) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except ValueError:
            return e.code, {"error": f"Unexpected reply from the stream (HTTP {e.code})"}
    except (OSError, ValueError):
        return HTTPStatus.SERVICE_UNAVAILABLE, {
            "error": "The live stream isn't running. Start it in another terminal: uv run lab4-stream"
        }


def make_handler(state: LabState, control_url: str) -> type[BaseHTTPRequestHandler]:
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
            path = urlsplit(self.path).path
            if path in ("/", "/index.html"):
                self._send(HTTPStatus.OK, index, "text/html; charset=utf-8")
            elif path == "/api/state":
                self._json(state.snapshot())
            elif path == "/healthz":
                self._json({"ok": True})
            else:
                self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain")

        def do_POST(self) -> None:
            path = urlsplit(self.path).path
            if not path.startswith("/api/fault/"):
                self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain")
                return
            key = path.rsplit("/", 1)[-1]
            if key not in stream.FAULTS:
                self._json({"error": f"unknown fault '{key}'"}, HTTPStatus.BAD_REQUEST)
                return
            code, body = trigger_fault(control_url, key)
            self._json(body, code)

    return Handler


def main() -> None:
    try:
        run()
    except KeyboardInterrupt:  # Ctrl+C during start-up, before the signal handlers are installed
        print("\n✓ Stopped.")


def run() -> None:
    stream.use_system_certs()
    sys.stdout.reconfigure(line_buffering=True, errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(errors="replace")  # type: ignore[union-attr]
    parser = argparse.ArgumentParser(description="Lab 4 live dashboard")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument(
        "--stream-port", type=int, default=stream.CONTROL_PORT, help="Port `uv run lab4-stream` listens on"
    )
    parser.add_argument("--no-browser", action="store_true", help="Don't open a browser tab")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING, format="%(levelname)s %(message)s")

    stream.quiet_logs()
    try:
        creds = stream.extract_kafka_credentials("terraform", stream.get_project_root())
    except FileNotFoundError:
        print("✗ Nothing deployed yet. Run: uv run deploy lab4")
        raise SystemExit(1) from None
    try:  # fail now, in plain words, rather than show an empty dashboard
        stream.readings_in_topic(creds)
    except RuntimeError as e:
        sys.exit(f"✗ {e}")

    sr = SchemaRegistryClient(
        {
            "url": creds["schema_registry_url"],
            "basic.auth.user.info": f"{creds['schema_registry_api_key']}:{creds['schema_registry_api_secret']}",
        }
    )
    stop = threading.Event()
    state = LabState()
    control_url = f"http://127.0.0.1:{args.stream_port}"

    try:  # bind first, so a second dashboard is refused before it starts reading Kafka
        server = stream.ControlServer(("127.0.0.1", args.port), make_handler(state, control_url))
    except OSError as e:
        sys.exit(
            f"✗ Can't use port {args.port} ({e.strerror}). Is `uv run lab4-dashboard` already running? Try --port 8070"
        )

    for topic, handler in ((READINGS, state.on_reading), (FORECASTS, state.on_forecast), (ANOMALIES, state.on_anomaly)):
        TableFollower(topic, creds, sr, handler, stop).start()
    StreamWatcher(state, control_url, stop).start()

    url = f"http://localhost:{args.port}"
    print(f"\n  Lab 4 dashboard → {url}")
    print("  It shows what's in Kafka; `uv run lab4-stream` (another terminal) sends the live readings.")
    print("  Press Ctrl+C to stop.\n")

    def shutdown(*_: Any) -> None:
        stop.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    if not args.no_browser:
        threading.Timer(1.0, webbrowser.open, args=(url,)).start()
    server.serve_forever()
    print("\n  Dashboard stopped. The stream (if running) carries on in its own terminal.")


if __name__ == "__main__":
    main()
