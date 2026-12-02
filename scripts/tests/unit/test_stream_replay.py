"""Every deployment replays the same rows in the same order, and the load never jumps across a break."""

from scripts.lab4 import stream

DATASET = stream.Dataset()


class FakePublisher:
    def __init__(self) -> None:
        self.sent: list[stream.Reading] = []

    def publish(self, reading: stream.Reading) -> None:
        self.sent.append(reading)

    def flush(self) -> None:
        pass


def rows_of(readings: list[stream.Reading]) -> list[int | None]:
    return [DATASET.row_of(r.values) for r in readings]


def test_fresh_topic_starts_at_the_same_row_for_everyone():
    for now in (1_800_000_000_000, 1_900_000_123_000):  # two deployments at different times
        pub = FakePublisher()
        stream.catch_up(pub, DATASET, None, now, stream.next_row_after(DATASET, None))
        assert len(pub.sent) == stream.HISTORY_READINGS
        assert rows_of(pub.sent[:3]) == [stream.START_ROW, stream.START_ROW + 1, stream.START_ROW + 2]
        assert pub.sent[-1].ts_ms == now


def test_break_continues_the_rows_without_a_jump():
    pub = FakePublisher()
    newest, next_row = stream.catch_up(pub, DATASET, None, 1_800_000_000_000, stream.START_ROW)
    last = pub.sent[-1]
    two_hours_later = newest + 2 * 3600 * 1000  # longer than the 75-minute history cap
    pub2 = FakePublisher()
    stream.catch_up(pub2, DATASET, newest, two_hours_later, next_row)
    first = pub2.sent[0]
    assert DATASET.row_of(first.values) == (DATASET.row_of(last.values) + 1) % len(DATASET)
    assert abs(first.values["HUFL"] - last.values["HUFL"]) < 0.5  # the dataset moves at most ~0.25 per row


def test_row_is_found_even_during_a_simulated_fault():
    reading = DATASET.reading(0, 1234)
    faulted = {**reading.values, "HUFL": reading.values["HUFL"] + 8, "simulated_fault": True}
    assert stream.next_row_after(DATASET, (0, faulted)) == 1235


def test_wraps_at_the_end_of_the_dataset():
    last = DATASET.reading(0, len(DATASET) - 1)
    assert stream.next_row_after(DATASET, (0, dict(last.values))) == 0


def test_attendees_reach_the_forecast_as_the_load_climbs_toward_the_peak():
    row = (stream.START_ROW + stream.HISTORY_READINGS + 8 * 60) % len(DATASET)
    ahead = [DATASET.rows[(row + i) % len(DATASET)]["HUFL"] for i in range(0, 2160, 60)]
    assert max(ahead) > DATASET.rows[row]["HUFL"] + 10  # a big peak inside the 36-minute forecast
