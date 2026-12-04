#!/usr/bin/env python3
"""
Lab 5 - live feeder zone stream.

    uv run lab5-stream

Streams the electrical load of three Laayoune feeder zones into the
`zone_readings` table, one reading per zone every 10 seconds, timestamped with
the current time, for as long as it runs.

The values come from public smart-meter data (scripts/lab5/data/laayoune_10min.csv):
60 days of real 10-minute readings from the city of Laayoune, Morocco, in amperes.
Each 10-minute reading is sent as 10 seconds (60x real time), so a day plays out
in 24 minutes and a lab session sees several daily cycles. The 60 days loop forever.

Every deployment replays the same days in the same order: a fresh topic starts at
START_ROW, and each new step is the row after the newest one already in the topic
(each record carries its dataset row in a Kafka header, which Flink ignores). So
everyone sees the same load curves, and the same real outage, at the same point
in the lab, and stopping or a long break never makes the load jump.

  history   `uv run deploy lab5` loads the last 4.6 hours (1,650 readings per
            zone: the anomaly check warms up on 1,024, and the rest holds a real
            outage for it to find), so results appear as soon as you run the SQL.
  catch-up  If time has passed since the last reading (you deployed all labs
            first, or stopped the stream), this fills the gap up to now in one
            burst, so the history stays continuous.
  live      Then one reading per zone every 10 seconds.

While it runs, it also listens on http://127.0.0.1:8052 so the dashboard's
"Simulate fault" buttons can change the next readings of one zone.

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

TOPIC = "zone_readings"
DATA_FILE = Path(__file__).parent / "data" / "laayoune_10min.csv"
ZONES = ("zone1", "zone2", "zone3")
STEP_MS = 10_000  # one reading per zone every 10 seconds
ROWS_PER_DAY = 144  # 10-minute readings in a real day
ROW_HEADER = "dataset_row"  # Kafka header with the row a reading came from (Flink ignores headers)

# 1,650 readings per zone (4 h 35 min, 11.5 real days): the anomaly check's
# 1,024-reading warm-up, plus a real outage (and its load moving onto zone 2)
# after it, so the first results show a real event. Keeping it short also keeps
# the work Flink has to catch up on small.
HISTORY_READINGS = 1650

# The dataset row the first history reading uses, the same for every deployment. Chosen so the live
# readings start at row 1024 (Nov 8, 02:40 in the data), and the real zone 1 outage at row 1192 (Nov 9,
# 06:40) arrives ~28 minutes after deploy, while attendees work through the incidents. The history holds
# another real outage (row 620), and zone 2's real outage follows ~23 minutes after zone 1's.
OUTAGE_ROW = 1192
OUTAGE_MINUTES_AFTER_DEPLOY = 28
START_ROW = (OUTAGE_ROW - OUTAGE_MINUTES_AFTER_DEPLOY * 6 - HISTORY_READINGS) % 8640

# The dashboard talks to the stream here to simulate faults.
CONTROL_PORT = 8052


@dataclass(frozen=True)
class Reading:
    """One zone's load at one moment (one cell of the dataset)."""

    ts_ms: int
    zone: str
    load_amps: float
    row: int
    simulated_fault: bool = False

    @property
    def reading_time(self) -> datetime:
        return datetime.fromtimestamp(self.ts_ms / 1000, tz=timezone.utc)

    def to_record(self) -> dict[str, Any]:
        return {
            "zone": self.zone,
            "reading_time": self.reading_time,
            "load_amps": self.load_amps,
            "simulated_fault": self.simulated_fault,
        }


class Dataset:
    """The looping Laayoune readings, played in order from START_ROW."""

    def __init__(self, path: Path = DATA_FILE):
        with path.open(newline="", encoding="utf-8") as f:
            rows = [{zone: float(row[zone]) for zone in ZONES} for row in csv.DictReader(f)]
        if not rows or len(rows) % ROWS_PER_DAY:
            raise RuntimeError(f"{path} must hold whole days of 10-minute rows")
        self.rows = rows

    def __len__(self) -> int:
        return len(self.rows)

    def load(self, row: int, zone: str) -> float:
        return self.rows[row % len(self.rows)][zone]

    def readings(self, ts_ms: int, row: int) -> list[Reading]:
        """One step: a reading per zone, all from the same row."""
        row %= len(self.rows)
        return [Reading(ts_ms, zone, self.rows[row][zone], row) for zone in ZONES]


def current_step_ms(now: float | None = None) -> int:
    now_ms = int((time.time() if now is None else now) * 1000)
    return now_ms - now_ms % STEP_MS


@dataclass(frozen=True)
class Fault:
    """A simulated fault on one zone: its load is multiplied by `factor` for `readings` steps, then eases back.

    The abrupt start is what the anomaly check should catch. The gradual recovery
    (`recovery_readings`) mirrors load being restored step by step, and keeps the
    return to normal from looking like a second, unlabelled fault.
    """

    key: str
    label: str
    zone: str
    factor: float
    readings: int
    recovery_readings: int = 3

    def factor_at(self, step: int) -> float:
        if step < self.readings:
            return self.factor
        n = step - self.readings + 1
        return self.factor + (1 - self.factor) * n / (self.recovery_readings + 1)

    @property
    def total_readings(self) -> int:
        return self.readings + self.recovery_readings


# Zone loads move at most ~10-17 A per 10-minute reading in normal operation, so
# a 60% jump or a drop to zero is unmistakable. Six readings = one real hour,
# one minute on the wall clock.
FAULTS = {
    "zone2_overload": Fault("zone2_overload", "Zone 2 overload", zone="zone2", factor=1.6, readings=6),
    "zone3_outage": Fault("zone3_outage", "Zone 3 outage", zone="zone3", factor=0.0, readings=6),
}


class FaultInjector:
    """Thread-safe: the control server triggers faults while the stream loop applies them."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._active: Fault | None = None
        self._step = 0

    def trigger(self, key: str) -> Fault | None:
        fault = FAULTS[key]
        with self._lock:
            if self._active is not None:
                return None
            self._active, self._step = fault, 0
        return fault

    def ease_back_from(self, zone: str, factor: float) -> None:
        """Finish a fault that a previous run was stopped in the middle of.

        Without this, the first reading after a restart would jump straight back
        to normal: a step as big as the fault, and not marked as simulated.
        """
        recovery = Fault("recovery", "Recovering from simulated fault", zone=zone, factor=factor, readings=0)
        with self._lock:
            self._active, self._step = recovery, 0

    @property
    def progress(self) -> tuple[Fault, int] | None:
        """The active fault and how many of its readings have been sent."""
        with self._lock:
            return (self._active, self._step) if self._active else None

    def apply(self, readings: list[Reading]) -> list[Reading]:
        """Apply the active fault (if any) to one step's readings: one per zone."""
        with self._lock:
            fault = self._active
            if fault is None:
                return readings
            factor = fault.factor_at(self._step)
            self._step += 1
            if self._step >= fault.total_readings:
                self._active = None
        return [
            Reading(r.ts_ms, r.zone, round(r.load_amps * factor, 3), r.row, simulated_fault=True)
            if r.zone == fault.zone
            else r
            for r in readings
        ]


def schema_registry(creds: dict[str, str]) -> SchemaRegistryClient:
    return SchemaRegistryClient(
        {
            "url": creds["schema_registry_url"],
            "basic.auth.user.info": f"{creds['schema_registry_api_key']}:{creds['schema_registry_api_secret']}",
        }
    )


class ReadingPublisher:
    """Produces readings to `zone_readings` using the schema Flink registered for the table."""

    def __init__(self, creds: dict[str, str]):
        sr = schema_registry(creds)
        subject = f"{TOPIC}-value"
        try:
            schema_str = sr.get_latest_version(subject).schema.schema_str
        except Exception as e:
            status = getattr(e, "http_status_code", None)
            if status == 404:
                raise RuntimeError(
                    f"No schema found for '{subject}'. The zone_readings table is created by "
                    "`uv run deploy lab5`; run that first."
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
            key=self._key_serializer(reading.zone, SerializationContext(TOPIC, MessageField.KEY)),
            value=self._serializer(reading.to_record(), SerializationContext(TOPIC, MessageField.VALUE)),
            headers=[(ROW_HEADER, str(reading.row).encode())],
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
    """How many readings (all zones) are in the topic."""
    consumer = Consumer(
        {**kafka_conf(creds), "group.id": "lab5-offset-check", "enable.auto.commit": False, "log_level": 0}
    )
    try:
        low, high = watermarks(consumer, TOPIC, creds)
        return max(0, high - low)
    finally:
        consumer.close()


@dataclass(frozen=True)
class LastStep:
    """The newest step in the topic: its timestamp, dataset row, and each zone's record."""

    ts_ms: int
    row: int | None
    records: dict[str, dict[str, Any]]


def last_step(creds: dict[str, str]) -> LastStep | None:
    """The newest step in the topic (up to one record per zone), or None if the topic is empty."""
    deserialize = AvroDeserializer(schema_registry(creds))
    consumer = Consumer(
        {**kafka_conf(creds), "group.id": "lab5-last-reading", "enable.auto.commit": False, "log_level": 0}
    )
    try:
        low, high = watermarks(consumer, TOPIC, creds)
        if high <= low:
            return None
        consumer.assign([TopicPartition(TOPIC, 0, max(low, high - len(ZONES)))])
        messages: list[Any] = []
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and (not messages or messages[-1].offset() < high - 1):
            msg = consumer.poll(1.0)
            if msg is not None and msg.error() is None:
                messages.append(msg)
        if not messages:
            raise RuntimeError(f"Could not read the latest reading from {TOPIC}")
        ts = max(int(m.timestamp()[1]) for m in messages)
        records: dict[str, dict[str, Any]] = {}
        row = None
        for m in messages:
            if int(m.timestamp()[1]) != ts:
                continue
            record = deserialize(m.value(), SerializationContext(TOPIC, MessageField.VALUE)) or {}
            records[str(record.get("zone"))] = record
            header = dict(m.headers() or []).get(ROW_HEADER)
            if header is not None:
                try:
                    row = int(header)
                except ValueError:
                    pass
        return LastStep(ts, row, records)
    finally:
        consumer.close()


def last_reading_ms(creds: dict[str, str]) -> int | None:
    """Timestamp of the newest reading in the topic, or None if it is empty."""
    last = last_step(creds)
    return last.ts_ms if last else None


def local_time(ts_ms: int, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    return datetime.fromtimestamp(ts_ms / 1000).strftime(fmt)


def catch_up(
    publisher: ReadingPublisher,
    dataset: Dataset,
    last_ms: int | None,
    until_ms: int,
    next_row: int,
    faults: FaultInjector | None = None,
    on_publish: Callable[[list[Reading]], None] | None = None,
) -> tuple[int, int]:
    """Publish one step (a reading per zone) every 10 s after `last_ms` up to `until_ms`, rows from `next_row` on.

    With an empty topic, starts HISTORY_READINGS steps before `until_ms`. Returns (newest timestamp, next row).
    """
    start = last_ms + STEP_MS if last_ms is not None else until_ms - (HISTORY_READINGS - 1) * STEP_MS
    # After a long break, there's no point loading more than the models look at. The rows still
    # continue where they left off, so the load never jumps (a jump would look like a real fault).
    start = max(start, until_ms - (HISTORY_READINGS - 1) * STEP_MS)
    if start > until_ms:
        return (last_ms if last_ms is not None else until_ms), next_row
    for ts in range(start, until_ms + 1, STEP_MS):
        readings = dataset.readings(ts, next_row)
        next_row = (next_row + 1) % len(dataset)
        if faults is not None:
            readings = faults.apply(readings)
        for reading in readings:
            publisher.publish(reading)
        if on_publish:
            on_publish(readings)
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
        raise RuntimeError("Nothing deployed yet. Run: uv run deploy lab5") from None
    return ReadingPublisher(creds), creds


def next_row_after(dataset: Dataset, newest: LastStep | None) -> int:
    """The row to send next: START_ROW for an empty topic, else the row after the newest step."""
    if newest is None or newest.row is None:
        return START_ROW
    return (newest.row + 1) % len(dataset)


def resume_fault(dataset: Dataset, newest: LastStep, faults: FaultInjector) -> str | None:
    """If the last run stopped during a simulated fault, ease that zone back instead of jumping. Returns the zone."""
    if newest.row is None:
        return None
    for zone, record in newest.records.items():
        if record.get("simulated_fault"):
            normal = dataset.load(newest.row, zone)
            factor = float(record["load_amps"]) / normal if normal > 0 else 1.0
            if abs(factor - 1) > 0.01:
                faults.ease_back_from(zone, factor)
                return zone
    return None


def fill_to_now(
    publisher: ReadingPublisher, creds: dict[str, str], dataset: Dataset, faults: FaultInjector | None = None
) -> tuple[int, int]:
    """Load the history (first run) or fill the gap since the last reading. Returns (newest timestamp, next row)."""
    newest = last_step(creds)
    last = newest.ts_ms if newest else None
    next_row = next_row_after(dataset, newest)
    if newest and faults is not None:
        zone = resume_fault(dataset, newest, faults)
        if zone:
            print(f"  The last run stopped during a simulated fault on {zone}; easing back first.")
    now = current_step_ms()
    if last is not None and last >= now:
        print(f"✓ Readings are up to date (latest {local_time(last)})")
        return last, next_row
    if last is None:
        hours = HISTORY_READINGS * STEP_MS / 3_600_000
        print(f"Loading {HISTORY_READINGS:,} readings per zone (the last {hours:.1f} hours) into {TOPIC} ...")
    else:
        gap = min((now - last) // STEP_MS, HISTORY_READINGS)
        print(f"Filling in {gap:,} readings per zone since {local_time(last)} ...")
    latest, next_row = catch_up(publisher, dataset, last, now, next_row, faults)
    print(f"✓ Readings up to date: latest {local_time(latest)} (your local time)")
    return latest, next_row


def backfill_for_deploy() -> None:
    """Called by `uv run deploy` after the lab5 Terraform apply."""
    use_system_certs()
    if control_port_in_use():  # a second writer would send duplicate readings
        print("✓ lab5-stream is running and keeps the readings up to date; skipping the history load.")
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
                "step_ms": STEP_MS,
                "fault": (
                    {
                        "key": progress[0].key,
                        "label": progress[0].label,
                        "zone": progress[0].zone,
                        "done": progress[1],
                        "readings": progress[0].readings,
                        "total": progress[0].total_readings,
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
            if fault is None:
                self._json({"error": "A simulation is already running. Wait for it to finish."}, HTTPStatus.CONFLICT)
                return
            self._json({"ok": True, "fault": fault.label})  # reply first: printing can block on a paused console
            status.say(f"  ⚡ Simulated fault: {fault.label} (load x{fault.factor:g} for {fault.readings} readings)")

    return Handler


class ControlServer(ThreadingHTTPServer):
    # On Windows, SO_REUSEADDR lets a second process bind a port that is already
    # in use, which would hide a second `lab5-stream` instead of refusing it.
    allow_reuse_address = sys.platform != "win32"


def start_control_server(status: StreamStatus, port: int = CONTROL_PORT) -> ThreadingHTTPServer:
    try:
        server = ControlServer(("127.0.0.1", port), make_control_handler(status))
    except OSError as e:
        raise RuntimeError(
            f"Can't use port {port} ({e.strerror}). Is `uv run lab5-stream` already running in another terminal? "
            "Only one stream should run at a time."
        ) from None
    threading.Thread(target=server.serve_forever, daemon=True, name="lab5-control").start()
    return server


def stream_live(
    publisher: ReadingPublisher,
    dataset: Dataset,
    newest: int,
    next_row: int,
    stop: threading.Event,
    status: StreamStatus,
    on_publish: Callable[[list[Reading]], None] | None = None,
) -> None:
    """Publish one reading per zone every 10 seconds, on the step, until `stop` is set.

    If the machine sleeps, the missed steps are filled in when it wakes up.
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
    """True if something (usually another lab5-stream) is already listening on the control port."""
    import socket

    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def main() -> None:
    use_system_certs()
    sys.stdout.reconfigure(line_buffering=True, errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(errors="replace")  # type: ignore[union-attr]
    parser = argparse.ArgumentParser(description="Stream live Laayoune feeder zone loads into Kafka")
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
    print("\nStreaming one reading per zone every 10 seconds. Press Ctrl+C to stop.")
    print("Open the dashboard in another terminal: uv run lab5-dashboard\n")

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

    def show(readings: list[Reading]) -> None:
        # One status line, rewritten every step. Fault readings get their own
        # lines so the terminal keeps a record of what was injected.
        loads = "  ".join(f"{r.zone} {r.load_amps:6.1f} A" for r in readings)
        line = f"  {local_time(readings[0].ts_ms, '%H:%M:%S')}  {loads}"
        simulated = any(r.simulated_fault for r in readings)
        say(f"\r{line}  ⚡ simulated fault\n" if simulated else f"\r{line}   ")

    try:
        stream_live(publisher, dataset, newest, next_row, stop, status, show)
    finally:
        server.shutdown()
    print("\n✓ Stopped. Run `uv run lab5-stream` again any time; it fills in what you missed.")


def cli() -> None:
    """Entry point for `uv run lab5-stream`: plain-English errors instead of tracebacks."""
    try:
        main()
    except (RuntimeError, FileNotFoundError, KafkaException) as e:
        print(f"✗ {e}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:  # Ctrl+C during the initial catch-up, before the signal handlers are installed
        print("\n✓ Stopped. Run it again any time; it fills in what you missed.")


if __name__ == "__main__":
    cli()
