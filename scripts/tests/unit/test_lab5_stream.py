"""Lab 5 stream: the same rows for every deployment, no jumps across a break, and plain errors."""

import json
import threading
import urllib.request
from urllib.error import HTTPError

import pytest
from confluent_kafka import KafkaError, KafkaException

from scripts.lab5 import stream

DATASET = stream.Dataset()


class FakePublisher:
    def __init__(self) -> None:
        self.sent: list[stream.Reading] = []

    def publish(self, reading: stream.Reading) -> None:
        self.sent.append(reading)

    def flush(self) -> None:
        pass


def steps(readings: list[stream.Reading]) -> list[list[stream.Reading]]:
    by_ts: dict[int, list[stream.Reading]] = {}
    for r in readings:
        by_ts.setdefault(r.ts_ms, []).append(r)
    return [by_ts[t] for t in sorted(by_ts)]


def test_fresh_topic_starts_at_the_same_row_for_everyone():
    for now in (1_800_000_000_000, 1_900_000_120_000):  # two deployments at different times
        pub = FakePublisher()
        stream.catch_up(pub, DATASET, None, now, stream.next_row_after(DATASET, None))
        sent = steps(pub.sent)
        assert len(sent) == stream.HISTORY_READINGS
        assert all(len(step) == len(stream.ZONES) for step in sent)
        assert [s[0].row for s in sent[:2]] == [stream.START_ROW, (stream.START_ROW + 1) % len(DATASET)]
        assert sent[-1][0].ts_ms == now


def test_break_continues_the_rows_without_a_jump():
    pub = FakePublisher()
    newest, next_row = stream.catch_up(pub, DATASET, None, 1_800_000_000_000, stream.START_ROW)
    last = steps(pub.sent)[-1]
    eight_hours_later = newest + 8 * 3600 * 1000  # longer than the 4.6-hour history cap
    pub2 = FakePublisher()
    stream.catch_up(pub2, DATASET, newest, eight_hours_later, next_row)
    first = steps(pub2.sent)[0]
    assert first[0].row == (last[0].row + 1) % len(DATASET)
    for a, b in zip(last, first, strict=True):
        assert abs(a.load_amps - b.load_amps) < 40  # one 10-minute step, not a jump to another time of day


def last_step_of(readings: list[stream.Reading]) -> stream.LastStep:
    step = steps(readings)[-1]
    return stream.LastStep(step[0].ts_ms, step[0].row, {r.zone: r.to_record() for r in step})


def test_restart_resumes_after_the_row_in_the_header():
    pub = FakePublisher()
    stream.catch_up(pub, DATASET, None, 1_800_000_000_000, 1234)
    newest = last_step_of(pub.sent)
    assert stream.next_row_after(DATASET, newest) == (newest.row + 1) % len(DATASET)


def test_a_topic_without_row_headers_starts_over_at_start_row():
    assert stream.next_row_after(DATASET, stream.LastStep(0, None, {})) == stream.START_ROW


def test_restart_during_a_simulated_fault_eases_back():
    faults = stream.FaultInjector()
    faults.trigger("zone2_overload")
    readings = faults.apply(DATASET.readings(0, 2000))
    newest = stream.LastStep(0, 2000, {r.zone: r.to_record() for r in readings})
    resumed = stream.FaultInjector()
    assert stream.resume_fault(DATASET, newest, resumed) == "zone2"
    nxt = resumed.apply(DATASET.readings(10_000, 2001))
    zone2 = next(r for r in nxt if r.zone == "zone2")
    assert zone2.simulated_fault
    assert DATASET.load(2001, "zone2") < zone2.load_amps < DATASET.load(2001, "zone2") * stream.FAULTS["zone2_overload"].factor


def test_outage_fault_drops_one_zone_to_zero_then_eases_back():
    faults = stream.FaultInjector()
    fault = faults.trigger("zone3_outage")
    loads = []
    for i in range(fault.total_readings + 1):
        step = faults.apply(DATASET.readings(i * stream.STEP_MS, 3000 + i))
        assert [r.simulated_fault for r in step if r.zone != "zone3"] == [False, False]
        loads.append(next(r for r in step if r.zone == "zone3"))
    assert all(r.load_amps == 0 for r in loads[: fault.readings])
    assert 0 < loads[fault.readings].load_amps < DATASET.load(3000 + fault.readings, "zone3")
    assert not loads[-1].simulated_fault


def test_the_real_outage_arrives_about_28_minutes_after_deploy():
    first_live = (stream.START_ROW + stream.HISTORY_READINGS) % len(DATASET)
    zero = next(i for i in range(len(DATASET)) if DATASET.load(first_live + i, "zone1") <= 1.0)
    assert 25 <= zero * stream.STEP_MS / 60_000 <= 31


def test_fault_request_gets_its_reply_even_if_printing_blocks():
    release = threading.Event()
    status = stream.StreamStatus(stream.FaultInjector())
    status.say = lambda _msg: release.wait(10)  # like a Windows console stuck in Select mode
    server = stream.start_control_server(status, port=0)
    try:
        port = server.server_address[1]
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        req = urllib.request.Request(f"http://127.0.0.1:{port}/fault/zone3_outage", method="POST")
        with opener.open(req, timeout=3) as resp:
            assert json.load(resp)["ok"] is True

        second = urllib.request.Request(f"http://127.0.0.1:{port}/fault/zone2_overload", method="POST")
        with pytest.raises(HTTPError) as rejected:
            opener.open(second, timeout=3)
        assert rejected.value.code == 409
        assert status.faults.progress == (stream.FAULTS["zone3_outage"], 0)
    finally:
        release.set()
        server.shutdown()


class TimedOutConsumer:
    def get_watermark_offsets(self, *_args, **_kwargs):
        raise KafkaException(KafkaError(KafkaError._TIMED_OUT))


def test_blocked_kafka_is_a_plain_runtime_error():
    with pytest.raises(RuntimeError, match=r"Can't reach Kafka at pkc-test\.confluent\.cloud:9092"):
        stream.watermarks(TimedOutConsumer(), stream.TOPIC, {"bootstrap_servers": "pkc-test.confluent.cloud:9092"})
