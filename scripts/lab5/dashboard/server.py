#!/usr/bin/env python3
"""
Lab 5 live dashboard.

    uv run lab5-dashboard            # http://localhost:8060

What it does:
  1. Follows the three Lab 5 tables in Kafka (readings, forecasts, anomalies).
  2. Serves one page that charts them and updates every second or so: the
     three models' forecasts side by side with a live accuracy leaderboard, and
     every feeder zone with its anomaly score.
  3. Passes the page's "Simulate fault" clicks to `uv run lab5-stream`, which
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
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from scripts.lab5 import stream

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).parent / "static"
READINGS, FORECASTS, ANOMALIES = "zone_readings", "zone_forecasts", "zone_anomalies"
MODELS = ("ttm", "patchtst", "flowstate")
FORECAST_ZONE = "zone2"
FORECAST_HORIZON = 48  # 48 half-hours: a real day ahead, 24 minutes on the wall clock
WINDOW_MS = 30_000  # forecasts are for half-hour averages: 3 readings, 30 s on the wall clock
HISTORY_MS = 24 * 60_000  # how much past the charts show: one real day
# Accuracy is scored on the forecasts for the last real day (24 minutes).
SCORE_WINDOW_MS = 24 * 60_000
KEEP_MS = 3 * 3_600_000  # in memory: the last 3 hours (7.5 real days)
# On start, read only this far back: the forecast topic grows by ~400k rows a day, so reading it all gets slow.
LOOKBACK_MS = KEEP_MS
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
        self.readings: dict[str, dict[int, tuple[float, bool]]] = {z: {} for z in stream.ZONES}
        self.scores: dict[str, dict[int, tuple[float | None, float | None, bool]]] = {z: {} for z in stream.ZONES}
        # Latest complete forecast per model, and every point predicted for the
        # forecast zone (for scoring once the real reading arrives).
        self.forecasts: dict[str, dict[int, list[tuple[int, float, float, float]]]] = {m: {} for m in MODELS}
        self.latest_forecast: dict[str, int | None] = {m: None for m in MODELS}
        self.predicted: dict[str, dict[int, list[float]]] = {m: {} for m in MODELS}
        self.alerts: deque[dict[str, Any]] = deque(maxlen=50)
        self.latencies: deque[float] = deque(maxlen=20)
        self.counts = {READINGS: 0, FORECASTS: 0, ANOMALIES: 0}
        self.stream: dict[str, Any] | None = None  # /status from lab5-stream, None if it isn't running
        self.started_at = time.time()
        self.newest = 0

    # ── writers ──────────────────────────────────────────────────────────────
    def _prune(self) -> None:
        cutoff = self.newest - KEEP_MS
        tables: list[dict[int, Any]] = [*self.readings.values(), *self.scores.values(), *self.predicted.values()]
        for table in tables:
            for old in [t for t in table if t < cutoff]:
                del table[old]

    def on_reading(self, rec: dict[str, Any]) -> None:
        ts, zone = _ms(rec["reading_time"]), str(rec["zone"])
        with self.lock:
            if zone not in self.readings:
                return
            self.readings[zone][ts] = (float(rec["load_amps"]), bool(rec.get("simulated_fault")))
            self.counts[READINGS] += 1
            if ts > self.newest:
                self.newest = ts
                if self.counts[READINGS] % 500 == 0:
                    self._prune()

    def on_anomaly(self, rec: dict[str, Any]) -> None:
        ts, zone = _ms(rec["reading_time"]), str(rec["zone"])
        now = time.time()
        with self.lock:
            if zone not in self.scores:
                return
            self.counts[ANOMALIES] += 1
            flagged = bool(rec.get("is_anomaly"))
            self.scores[zone][ts] = (rec.get("anomaly_score"), rec.get("tracker_threshold"), flagged)
            if not flagged:
                return
            # Readings are timestamped when they are taken, so this is how long
            # after the reading Flink's verdict arrived. Only for readings taken
            # while the dashboard was open: older ones are being read back from
            # the topic, so the time they arrive here says nothing about Flink.
            age = now - ts / 1000
            live = ts / 1000 >= self.started_at and age <= MAX_LIVE_LATENCY_S
            latency = age if live else None
            simulated = bool(rec.get("simulated_fault"))
            # A flag right after one in the same zone is the same event still
            # running (the detector smooths over a few readings): extend it.
            last = next((a for a in self.alerts if a["zone"] == zone), None)
            if last and 0 < ts - last["end"] <= 3 * stream.STEP_MS:
                last["end"], last["readings"] = ts, last["readings"] + 1
                last["simulated"] = last["simulated"] or simulated
                last["peak_score"] = max(last["peak_score"], rec.get("anomaly_score") or 0)
                return
            if latency is not None and simulated:
                self.latencies.append(latency)
            self.alerts.appendleft(
                {
                    "zone": zone,
                    "ts": ts,
                    "end": ts,
                    "readings": 1,
                    "load": rec.get("load_amps"),
                    "peak_score": rec.get("anomaly_score") or 0,
                    "threshold": rec.get("tracker_threshold"),
                    "simulated": simulated,
                    "latency": latency,
                }
            )

    def on_forecast(self, rec: dict[str, Any]) -> None:
        model = str(rec["model"])
        if model not in self.forecasts:
            return
        issued, at = _ms(rec["issued_at"]), _ms(rec["forecast_time"])
        mean = float(rec["forecast_mean"])
        with self.lock:
            self.counts[FORECASTS] += 1
            self.predicted[model].setdefault(at, []).append(mean)
            steps = self.forecasts[model].setdefault(issued, [])
            steps.append((at, mean, float(rec["forecast_q10"]), float(rec["forecast_q90"])))
            latest = self.latest_forecast[model]
            if len(steps) >= FORECAST_HORIZON and (latest is None or issued > latest):
                self.latest_forecast[model] = issued
                for old in [k for k in self.forecasts[model] if k < issued]:
                    del self.forecasts[model][old]

    def set_stream(self, status: dict[str, Any] | None) -> None:
        with self.lock:
            self.stream = status

    # ── reader ───────────────────────────────────────────────────────────────
    def _half_hour_actuals(self, now: int) -> dict[int, float]:
        """Average load of each complete half-hour window, keyed by window end like the forecasts.

        Windows with a simulated fault or a flagged reading (a real outage) in them are left out:
        no model can forecast a fault, so it shouldn't count against one.
        """
        flagged = {t for t, (_, _, flag) in self.scores[FORECAST_ZONE].items() if flag}
        windows: dict[int, list[tuple[float, bool]]] = {}
        for t, (load, simulated) in self.readings[FORECAST_ZONE].items():
            windows.setdefault(t - t % WINDOW_MS + WINDOW_MS, []).append((load, simulated or t in flagged))
        return {
            end: sum(v for v, _ in vals) / len(vals)
            for end, vals in windows.items()
            if end <= now + stream.STEP_MS and len(vals) == WINDOW_MS // stream.STEP_MS and not any(f for _, f in vals)
        }

    def _leaderboard(self, now: int) -> list[dict[str, Any]]:
        """Mean absolute error of every forecast point whose half-hour has passed, over the last real day."""
        actual = self._half_hour_actuals(now)
        rows = []
        for model in MODELS:
            errors = [
                abs(mean - actual[t])
                for t, means in self.predicted[model].items()
                if now - SCORE_WINDOW_MS <= t and t in actual
                for mean in means
            ]
            rows.append({"model": model, "mae": statistics.fmean(errors) if errors else None, "points": len(errors)})
        return rows

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            now = self.newest or None
            zones = {}
            for zone in stream.ZONES:
                readings, scores = self.readings[zone], self.scores[zone]
                start = (now or 0) - HISTORY_MS
                actual = [[t, round(v, 2), int(sim)] for t, (v, sim) in sorted(readings.items()) if t >= start]
                scored = [
                    [t, None if s is None else round(s, 2), None if thr is None else round(thr, 2), int(flag)]
                    for t, (s, thr, flag) in sorted(scores.items())
                    if t >= start
                ]
                latest_score = max(scores) if scores else None
                zones[zone] = {
                    "actual": actual,
                    "scores": scored,
                    "current": readings[now][0] if now in readings else None,
                    "scored_until": latest_score,
                    "flagged_now": bool(latest_score and scores[latest_score][2]),
                }
            forecasts = {
                m: (
                    [
                        [t, round(mu, 2), round(lo, 2), round(hi, 2)]
                        for t, mu, lo, hi in sorted(self.forecasts[m][issued])
                    ]
                    if (issued := self.latest_forecast[m]) is not None
                    else []
                )
                for m in MODELS
            }
            last_sim = next((a for a in self.alerts if a["simulated"] and a["latency"] is not None), None)
            return {
                "now": now,
                "step_ms": stream.STEP_MS,
                "forecast_zone": FORECAST_ZONE,
                "zones": zones,
                "forecasts": forecasts,
                "forecast_issued": dict(self.latest_forecast),
                "leaderboard": self._leaderboard(now) if now else [],
                "alerts": list(self.alerts)[:20],
                "alert_count": len(self.alerts),
                "latency": statistics.median(self.latencies) if self.latencies else None,
                "counts": dict(self.counts),
                "stream": (
                    {"running": True, "next_at": self.stream.get("next_at")} if self.stream else {"running": False}
                ),
                "fault": self.stream.get("fault") if self.stream else None,
                "last_detection": (
                    {"ts": last_sim["ts"], "zone": last_sim["zone"], "latency": last_sim["latency"]}
                    if last_sim
                    else None
                ),
                "faults": [
                    {"key": f.key, "label": f.label, "zone": f.zone, "factor": f.factor, "readings": f.readings}
                    for f in stream.FAULTS.values()
                ],
            }


class TableFollower(threading.Thread):
    """Reads one Lab 5 table's topic from LOOKBACK_MS ago and keeps following it."""

    def __init__(self, topic: str, creds: dict[str, str], handler: Any, stop: threading.Event):
        super().__init__(daemon=True, name=f"follow-{topic}")
        self.topic, self.handler, self.stop = topic, handler, stop
        self.deserializer = AvroDeserializer(stream.schema_registry(creds))
        self.consumer = Consumer(
            {
                **stream.kafka_conf(creds),
                "group.id": f"lab5-dashboard-{topic}-{int(time.time())}",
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
    """Checks every couple of seconds whether `uv run lab5-stream` is running."""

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


# Loopback calls to lab5-stream skip any system proxy (Windows applies its registry proxy to 127.0.0.1).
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
            "error": "The live stream isn't running. Start it in another terminal: uv run lab5-stream"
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
    parser = argparse.ArgumentParser(description="Lab 5 live dashboard")
    parser.add_argument("--port", type=int, default=8060)
    parser.add_argument(
        "--stream-port", type=int, default=stream.CONTROL_PORT, help="Port `uv run lab5-stream` listens on"
    )
    parser.add_argument("--no-browser", action="store_true", help="Don't open a browser tab")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING, format="%(levelname)s %(message)s")

    stream.quiet_logs()
    try:
        creds = stream.extract_kafka_credentials("terraform", stream.get_project_root())
    except FileNotFoundError:
        print("✗ Nothing deployed yet. Run: uv run deploy lab5")
        raise SystemExit(1) from None
    try:  # fail now, in plain words, rather than show an empty dashboard
        stream.readings_in_topic(creds)
    except RuntimeError as e:
        sys.exit(f"✗ {e}")

    stop = threading.Event()
    state = LabState()
    control_url = f"http://127.0.0.1:{args.stream_port}"

    try:  # bind first, so a second dashboard is refused before it starts reading Kafka
        server = stream.ControlServer(("127.0.0.1", args.port), make_handler(state, control_url))
    except OSError as e:
        sys.exit(
            f"✗ Can't use port {args.port} ({e.strerror}). Is `uv run lab5-dashboard` already running? Try --port 8070"
        )

    for topic, handler in ((READINGS, state.on_reading), (FORECASTS, state.on_forecast), (ANOMALIES, state.on_anomaly)):
        TableFollower(topic, creds, handler, stop).start()
    StreamWatcher(state, control_url, stop).start()

    url = f"http://localhost:{args.port}"
    print(f"\n  Lab 5 dashboard → {url}")
    print("  It shows what's in Kafka; `uv run lab5-stream` (another terminal) sends the live readings.")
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
