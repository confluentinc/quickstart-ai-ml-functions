#!/usr/bin/env python3
"""
Lab 4 - live transformer sensor stream.

    uv run lab4-stream

Streams one transformer reading per second into the `transformer_readings` table,
timestamped with the current time, for as long as it runs.

The values come from the ETTh1 benchmark (scripts/lab4/data/etth1_minutely.csv):
six days of a real transformer, upsampled from hourly to one row per minute.
Each row is sent as one second, so the transformer's day plays out in 24
minutes and a whole lab session sees several load cycles. The six days loop
forever, and the loop point was chosen so the last reading flows smoothly into
the first one.

Every deployment replays the same day in the same order: a fresh topic starts at
START_ROW, and each new reading is the row after the newest one already in the
topic (found by its sensor values). So everyone sees the same load curve at the
same point in the lab, and stopping or a long break never makes the load jump.

  history   `uv run deploy lab4` loads the last 75 minutes (4,500 readings; both
            AI pipelines use 4,320 readings of context), so results appear as
            soon as you run the SQL.
  catch-up  If time has passed since the last reading (you deployed all labs
            first, or stopped the stream), this fills the gap up to now in one
            burst, so the history stays continuous.
  live      Then one reading per second.

While it runs, it also listens on http://127.0.0.1:8051 so the dashboard's
"Simulate fault" buttons can change the next readings.

Credentials come from terraform/core/terraform.tfstate.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import queue
import signal
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from scripts.common.system_certs import use_system_certs
from scripts.common.terraform import extract_kafka_credentials, get_project_root

logger = logging.getLogger(__name__)

TOPIC = "transformer_readings"
TRANSFORMER_ID = "ETT-1"
DATA_FILE = Path(__file__).parent / "data" / "etth1_minutely.csv"
SIGNALS = ("HUFL", "HULL", "MUFL", "MULL", "LUFL", "LULL", "OT")
STEP_MS = 1_000  # one reading per second

# 4,500 readings (75 minutes): just over the 4,320-reading context both AI
# pipelines use, so results start right away without much history to work through.
HISTORY_READINGS = 4500

# The dataset row the first history reading uses, the same for every deployment. Chosen so the day-1 dip
# (around row 1110) comes ~10 minutes after deploy and the dataset's highest peak (row 1846) ~22 minutes
# after: from the forecast step (~8 min) to the dashboard (~15-20 min), the forecast shows a peak coming.
PEAK_ROW = 1846
PEAK_MINUTES_AFTER_DEPLOY = 22
START_ROW = (PEAK_ROW - PEAK_MINUTES_AFTER_DEPLOY * 60 - HISTORY_READINGS) % 8640

# The dashboard talks to the stream here to simulate faults.
CONTROL_PORT = 8051


@dataclass(frozen=True)
class Reading:
    """One transformer reading (one row of the dataset)."""

    ts_ms: int
    values: dict[str, float]
    simulated_fault: bool = False

    @property
    def reading_time(self) -> datetime:
        return datetime.fromtimestamp(self.ts_ms / 1000, tz=timezone.utc)

    def to_record(self) -> dict[str, Any]:
        return {
            "transformer_id": TRANSFORMER_ID,
            "reading_time": self.reading_time,
            **self.values,
            "simulated_fault": self.simulated_fault,
        }


class Dataset:
    """The looping ETTh1 readings, played in order from START_ROW."""

    def __init__(self, path: Path = DATA_FILE):
        rows: list[dict[str, float]] = []
        first: datetime | None = None
        with path.open(newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                if first is None:
                    first = datetime.fromisoformat(row["date"]).replace(tzinfo=timezone.utc)
                rows.append({name: float(row[name]) for name in SIGNALS})
        if first is None or len(rows) % 1440:
            raise RuntimeError(f"{path} must hold whole days of minutely rows")
        self.rows = rows
        self.start_ms = int(first.timestamp() * 1000)
        # Faults only change HUFL, so the other six signals identify a row (they are unique in the dataset).
        self._row_by_key = {self._key(values): i for i, values in enumerate(rows)}

    @staticmethod
    def _key(values: dict[str, Any]) -> tuple[float, ...]:
        return tuple(float(values[name]) for name in SIGNALS if name != "HUFL")

    def __len__(self) -> int:
        return len(self.rows)

    def row_of(self, record: dict[str, Any]) -> int | None:
        """The dataset row a published reading came from, or None if it doesn't match one."""
        try:
            return self._row_by_key.get(self._key(record))
        except (KeyError, TypeError, ValueError):
            return None

    def reading(self, ts_ms: int, row: int) -> Reading:
        return Reading(ts_ms, self.rows[row % len(self.rows)])


def current_step_ms(now: float | None = None) -> int:
    now_ms = int((time.time() if now is None else now) * 1000)
    return now_ms - now_ms % STEP_MS


@dataclass(frozen=True)
class Fault:
    """A simulated fault: HUFL jumps by `offset`, holds for `seconds` readings, then eases back.

    The abrupt start is what the anomaly check should catch. The gradual recovery
    (`recovery_seconds`) mirrors load being restored step by step, and keeps the
    return to normal from looking like a second, unlabelled fault.
    """

    key: str
    label: str
    offset: float
    seconds: int
    recovery_seconds: int = 10

    def offset_at(self, step: int) -> float:
        if step < self.seconds:
            return self.offset
        n = step - self.seconds + 1
        return self.offset * (1 - n / (self.recovery_seconds + 1))

    @property
    def total_seconds(self) -> int:
        return self.seconds + self.recovery_seconds


# HUFL normally swings between about -18 and +14 over a day and moves at most
# ~0.25 per reading, so an abrupt 8-unit step is unmistakable.
FAULTS = {
    "overload": Fault("overload", "Overload spike", offset=8.0, seconds=20),
    "load_loss": Fault("load_loss", "Sudden load loss", offset=-8.0, seconds=20),
}


class FaultInjector:
    """Thread-safe: the control server triggers faults while the stream loop applies them."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._active: Fault | None = None
        self._step = 0

    def trigger(self, key: str) -> Fault:
        fault = FAULTS[key]
        with self._lock:
            self._active, self._step = fault, 0
        return fault

    def ease_back_from(self, offset: float) -> None:
        """Finish a fault that a previous run was stopped in the middle of.

        Without this, the first reading after a restart would jump straight back
        to normal: a step as big as the fault, and not marked as simulated.
        """
        recovery = Fault("recovery", "Recovering from simulated fault", offset=offset, seconds=0)
        with self._lock:
            self._active, self._step = recovery, 0

    @property
    def progress(self) -> tuple[Fault, int] | None:
        """The active fault and how many of its readings have been sent."""
        with self._lock:
            return (self._active, self._step) if self._active else None

    def apply(self, reading: Reading) -> Reading:
        with self._lock:
            if self._active is None:
                return reading
            offset = self._active.offset_at(self._step)
            self._step += 1
            if self._step >= self._active.total_seconds:
                self._active = None
        values = {**reading.values, "HUFL": reading.values["HUFL"] + offset}
        return Reading(reading.ts_ms, values, simulated_fault=True)


class ReadingPublisher:
    """Produces readings to `transformer_readings` using the schema Flink registered for the table."""

    def __init__(self, creds: dict[str, str]):
        sr = SchemaRegistryClient(
            {
                "url": creds["schema_registry_url"],
                "basic.auth.user.info": f"{creds['schema_registry_api_key']}:{creds['schema_registry_api_secret']}",
            }
        )
        subject = f"{TOPIC}-value"
        try:
            schema_str = sr.get_latest_version(subject).schema.schema_str
        except Exception as e:
            status = getattr(e, "http_status_code", None)
            if status == 404:
                raise RuntimeError(
                    f"No schema found for '{subject}'. The transformer_readings table is created by "
                    "`uv run deploy lab4`; run that first."
                ) from e
            if status is not None:  # Schema Registry answered (e.g. 401/403/5xx): its own message says why
                raise RuntimeError(f"Schema Registry error ({status}): {e}") from e
            # No answer at all, e.g. a company proxy that inspects HTTPS: show the real reason
            raise RuntimeError(
                f"Couldn't reach Schema Registry: {e}\n  On a company network or VPN? Try another network."
            ) from e

        self._serializer = AvroSerializer(
            sr, schema_str, conf={"auto.register.schemas": False, "use.latest.version": True}
        )
        self._key_serializer = StringSerializer("utf_8")
        self._producer = Producer(
            {
                **kafka_conf(creds),
                "linger.ms": 20,
                "compression.type": "snappy",
                "enable.idempotence": True,
            }
        )
        self._errors = 0

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err:
            self._errors += 1
            logger.error("Delivery failed: %s", err)

    def publish(self, reading: Reading) -> None:
        self._producer.produce(
            topic=TOPIC,
            key=self._key_serializer(TRANSFORMER_ID, SerializationContext(TOPIC, MessageField.KEY)),
            value=self._serializer(reading.to_record(), SerializationContext(TOPIC, MessageField.VALUE)),
            timestamp=reading.ts_ms,
            on_delivery=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(30)
        if self._errors:
            raise RuntimeError(f"{self._errors} readings failed to deliver")


def kafka_conf(creds: dict[str, str]) -> dict[str, Any]:
    return {
        "bootstrap.servers": creds["bootstrap_servers"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": creds["kafka_api_key"],
        "sasl.password": creds["kafka_api_secret"],
        "log_level": 3,  # librdkafka: errors only; keeps the attendee's terminal readable
    }


# Kafka errors that mean "no connection" (blocked port, VPN, firewall), not a bad key or a missing topic
UNREACHABLE = (KafkaError._ALL_BROKERS_DOWN, KafkaError._TIMED_OUT, KafkaError._TRANSPORT)


def watermarks(consumer: Consumer, topic: str, creds: dict[str, str]) -> tuple[int, int]:
    """(low, high) offsets of the topic; a plain RuntimeError on any Kafka error."""
    try:
        return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=15)
    except KafkaException as e:
        err = e.args[0]
        if err.code() in UNREACHABLE:
            raise RuntimeError(
                f"Can't reach Kafka at {creds['bootstrap_servers']} ({err.str()}).\n"
                "  Port 9092 may be blocked. On a company network or VPN? Try another network."
            ) from e
        raise RuntimeError(f"Kafka error on {topic}: {err.str()}") from e


def readings_in_topic(creds: dict[str, str]) -> int:
    """How many readings are in the topic."""
    consumer = Consumer(
        {**kafka_conf(creds), "group.id": "lab4-offset-check", "enable.auto.commit": False, "log_level": 0}
    )
    try:
        low, high = watermarks(consumer, TOPIC, creds)
        return max(0, high - low)
    finally:
        consumer.close()


def last_reading(creds: dict[str, str]) -> tuple[int, dict[str, Any]] | None:
    """The newest reading in the topic as (timestamp, record), or None if it is empty."""
    sr = SchemaRegistryClient(
        {
            "url": creds["schema_registry_url"],
            "basic.auth.user.info": f"{creds['schema_registry_api_key']}:{creds['schema_registry_api_secret']}",
        }
    )
    deserialize = AvroDeserializer(sr)
    consumer = Consumer(
        {**kafka_conf(creds), "group.id": "lab4-last-reading", "enable.auto.commit": False, "log_level": 0}
    )
    try:
        low, high = watermarks(consumer, TOPIC, creds)
        if high <= low:
            return None
        consumer.assign([TopicPartition(TOPIC, 0, high - 1)])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is not None and msg.error() is None:
                record = deserialize(msg.value(), SerializationContext(TOPIC, MessageField.VALUE)) or {}
                return int(msg.timestamp()[1]), record
        raise RuntimeError(f"Could not read the latest reading from {TOPIC}")
    finally:
        consumer.close()


def last_reading_ms(creds: dict[str, str]) -> int | None:
    """Timestamp of the newest reading in the topic, or None if it is empty."""
    last = last_reading(creds)
    return last[0] if last else None


def local_time(ts_ms: int, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    return datetime.fromtimestamp(ts_ms / 1000).strftime(fmt)


def catch_up(
    publisher: ReadingPublisher,
    dataset: Dataset,
    last_ms: int | None,
    until_ms: int,
    next_row: int,
    faults: FaultInjector | None = None,
    on_publish: Callable[[Reading], None] | None = None,
) -> tuple[int, int]:
    """Publish one reading per second after `last_ms` up to and including `until_ms`, rows from `next_row` on.

    With an empty topic, starts HISTORY_READINGS before `until_ms`. Returns (newest timestamp, next row).
    """
    start = last_ms + STEP_MS if last_ms is not None else until_ms - (HISTORY_READINGS - 1) * STEP_MS
    # After a long break, there's no point loading more than the model looks at. The rows still
    # continue where they left off, so the load never jumps (a jump would look like a real fault).
    start = max(start, until_ms - (HISTORY_READINGS - 1) * STEP_MS)
    if start > until_ms:
        return (last_ms if last_ms is not None else until_ms), next_row
    for ts in range(start, until_ms + 1, STEP_MS):
        reading = dataset.reading(ts, next_row)
        next_row = (next_row + 1) % len(dataset)
        if faults is not None:
            reading = faults.apply(reading)
        publisher.publish(reading)
        if on_publish:
            on_publish(reading)
    publisher.flush()
    return until_ms, next_row


def quiet_logs() -> None:
    """The shared Terraform helper logs every step at INFO/WARNING; attendees don't need it."""
    logging.getLogger("scripts.common.terraform").setLevel(logging.ERROR)


def connect() -> tuple[ReadingPublisher, dict[str, str]]:
    quiet_logs()
    try:
        creds = extract_kafka_credentials("terraform", get_project_root())
    except FileNotFoundError:
        raise RuntimeError("Nothing deployed yet. Run: uv run deploy lab4") from None
    return ReadingPublisher(creds), creds


def next_row_after(dataset: Dataset, newest: tuple[int, dict[str, Any]] | None) -> int:
    """The row to send next: START_ROW for an empty topic, else the row after the newest reading."""
    if newest is None:
        return START_ROW
    row = dataset.row_of(newest[1])
    return START_ROW if row is None else (row + 1) % len(dataset)


def fill_to_now(
    publisher: ReadingPublisher, creds: dict[str, str], dataset: Dataset, faults: FaultInjector | None = None
) -> tuple[int, int]:
    """Load the history (first run) or fill the gap since the last reading. Returns (newest timestamp, next row)."""
    newest = last_reading(creds)
    last = newest[0] if newest else None
    next_row = next_row_after(dataset, newest)
    if newest and newest[1].get("simulated_fault") and faults is not None:
        offset = float(newest[1]["HUFL"]) - dataset.rows[(next_row - 1) % len(dataset)]["HUFL"]
        if abs(offset) > 0.01:
            print(f"  The last run stopped during a simulated fault; easing back from {offset:+.1f} first.")
            faults.ease_back_from(offset)
    now = current_step_ms()
    if last is not None and last >= now:
        print(f"✓ Readings are up to date (latest {local_time(last)})")
        return last, next_row
    if last is None:
        print(f"Loading {HISTORY_READINGS:,} readings (the last {HISTORY_READINGS // 60} minutes) into {TOPIC} ...")
    else:
        gap = min((now - last) // STEP_MS, HISTORY_READINGS)
        print(f"Filling in {gap:,} readings since {local_time(last)} ...")
    latest, next_row = catch_up(publisher, dataset, last, now, next_row, faults)
    print(f"✓ Readings up to date: latest {local_time(latest)} (your local time)")
    return latest, next_row


def backfill_for_deploy() -> None:
    """Called by `uv run deploy` after the lab4 Terraform apply."""
    use_system_certs()
    if control_port_in_use():  # a second writer would send duplicate readings
        print("✓ lab4-stream is running and keeps the readings up to date; skipping the history load.")
        return
    publisher, creds = connect()
    # A FaultInjector so a run that stopped mid-fault eases back instead of jumping (a false alert)
    fill_to_now(publisher, creds, Dataset(), FaultInjector())


class StreamStatus:
    """What the dashboard needs to know about the running stream."""

    def __init__(self, faults: FaultInjector):
        self.faults = faults
        self.lock = threading.Lock()
        self.last_sent: int | None = None
        self.next_at: int | None = None
        # How messages reach the terminal; main() points it at the printer thread's queue
        self.say: Callable[[str], None] = print

    def to_json(self) -> dict[str, Any]:
        progress = self.faults.progress
        with self.lock:
            return {
                "streaming": True,
                "last_sent": self.last_sent,
                "next_at": self.next_at,
                "fault": (
                    {
                        "key": progress[0].key,
                        "label": progress[0].label,
                        "done": progress[1],
                        "total": progress[0].total_seconds,
                    }
                    if progress
                    else None
                ),
            }


def make_control_handler(status: StreamStatus) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            logger.debug(fmt, *args)

        def _json(self, payload: Any, code: int = HTTPStatus.OK) -> None:
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if urlsplit(self.path).path == "/status":
                self._json(status.to_json())
            else:
                self._json({"error": "not found"}, HTTPStatus.NOT_FOUND)

        def do_POST(self) -> None:
            path = urlsplit(self.path).path
            key = path.rsplit("/", 1)[-1]
            if not path.startswith("/fault/") or key not in FAULTS:
                self._json({"error": f"unknown fault '{key}'"}, HTTPStatus.NOT_FOUND)
                return
            fault = status.faults.trigger(key)
            self._json({"ok": True, "fault": fault.label})  # reply first: printing can block on a paused console
            status.say(
                f"  ⚡ Simulated fault: {fault.label} ({fault.offset:+g} for {fault.seconds} s, then easing back)"
            )

    return Handler


class ControlServer(ThreadingHTTPServer):
    # On Windows, SO_REUSEADDR lets a second process bind a port that is already
    # in use, which would hide a second `lab4-stream` instead of refusing it.
    allow_reuse_address = sys.platform != "win32"


def start_control_server(status: StreamStatus, port: int = CONTROL_PORT) -> ThreadingHTTPServer:
    try:
        server = ControlServer(("127.0.0.1", port), make_control_handler(status))
    except OSError as e:
        raise RuntimeError(
            f"Can't use port {port} ({e.strerror}). Is `uv run lab4-stream` already running in another terminal? "
            "Only one stream should run at a time."
        ) from None
    threading.Thread(target=server.serve_forever, daemon=True, name="lab4-control").start()
    return server


def stream_live(
    publisher: ReadingPublisher,
    dataset: Dataset,
    newest: int,
    next_row: int,
    stop: threading.Event,
    status: StreamStatus,
    on_publish: Callable[[Reading], None] | None = None,
) -> None:
    """Publish one reading per second, on the second, until `stop` is set.

    If the machine sleeps, the missed seconds are filled in when it wakes up.
    """
    next_ms = newest + STEP_MS
    while not stop.is_set():
        with status.lock:
            status.next_at = next_ms
        # Short waits keep Ctrl+C responsive on Windows, where long waits can't be interrupted.
        while not stop.is_set() and time.time() * 1000 < next_ms:
            stop.wait(min(0.5, max(0.0, next_ms / 1000 - time.time())))
        if stop.is_set():
            return
        until = current_step_ms()
        newest, next_row = catch_up(publisher, dataset, next_ms - STEP_MS, until, next_row, status.faults, on_publish)
        with status.lock:
            status.last_sent = newest
        next_ms = newest + STEP_MS


def control_port_in_use(port: int = CONTROL_PORT) -> bool:
    """True if something (usually another lab4-stream) is already listening on the control port."""
    import socket

    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def main() -> None:
    use_system_certs()
    sys.stdout.reconfigure(line_buffering=True, errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(errors="replace")  # type: ignore[union-attr]
    parser = argparse.ArgumentParser(description="Stream live ETTh1 transformer readings into Kafka, one per second")
    parser.add_argument("--port", type=int, default=CONTROL_PORT, help="Port the dashboard uses to simulate faults")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING, format="%(levelname)s %(message)s")

    dataset = Dataset()
    faults = FaultInjector()
    status = StreamStatus(faults)
    server = start_control_server(status, args.port)
    publisher, creds = connect()
    newest, next_row = fill_to_now(publisher, creds, dataset, faults)
    with status.lock:
        status.last_sent = newest

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    print("\nStreaming one reading per second. Press Ctrl+C to stop.")
    print("Open the dashboard in another terminal: uv run lab4-dashboard\n")

    # Print from a background thread: on Windows, clicking in a console window pauses its output
    # (QuickEdit "Select" mode), and a print on the publishing thread would stop the readings too.
    lines: queue.Queue[str] = queue.Queue(maxsize=100)

    def printer() -> None:
        while True:
            print(lines.get(), end="", flush=True)

    def say(text: str) -> None:
        try:
            lines.put_nowait(text)
        except queue.Full:  # the console is paused; skip the line rather than wait
            pass

    threading.Thread(target=printer, daemon=True).start()
    status.say = lambda msg: say(f"\r{msg}\n")

    def show(r: Reading) -> None:
        # One status line, rewritten every second. Fault readings get their own
        # lines so the terminal keeps a record of what was injected.
        line = f"  {local_time(r.ts_ms, '%H:%M:%S')}  HUFL {r.values['HUFL']:7.2f}"
        say(f"\r{line}  ⚡ simulated fault\n" if r.simulated_fault else f"\r{line}   ")

    try:
        stream_live(publisher, dataset, newest, next_row, stop, status, show)
    finally:
        server.shutdown()
    print("\n✓ Stopped. Run `uv run lab4-stream` again any time; it fills in what you missed.")


def cli() -> None:
    """Entry point for `uv run lab4-stream`: plain-English errors instead of tracebacks."""
    try:
        main()
    except (RuntimeError, FileNotFoundError, KafkaException) as e:
        print(f"✗ {e}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:  # Ctrl+C during the initial catch-up, before the signal handlers are installed
        print("\n✓ Stopped. Run it again any time; it fills in what you missed.")


if __name__ == "__main__":
    cli()
