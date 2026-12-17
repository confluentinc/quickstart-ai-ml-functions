"""Unit tests for the Lab 6 dashboard's state: PII types, feed, latency and per-minute counts."""

import re
import time
from datetime import datetime, timezone
from pathlib import Path

from scripts.lab6.dashboard.server import MAX_TEXT, SAMPLES, LabState, pii_types
from scripts.lab6.lab6_flink import pipeline_statements

ROOT = Path(__file__).parent.parent.parent.parent


def _dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def test_pii_types_from_mask_tags() -> None:
    redacted = "Hi, this is <GIVENNAME> <SURNAME>. Card <CREDITCARDNUMBER>, again <GIVENNAME>."
    assert pii_types(redacted) == ["GIVENNAME", "SURNAME", "CREDITCARDNUMBER"]
    assert pii_types("Will the rain jacket be back in stock?") == []
    assert pii_types("") == []


def test_samples_fit_and_include_one_without_pii() -> None:
    assert all(0 < len(s["text"]) <= MAX_TEXT for s in SAMPLES)
    assert any(s["label"] == "No PII" for s in SAMPLES)


def test_message_and_redacted_copy_join_into_one_feed_row() -> None:
    state = LabState()
    sent = int(time.time() * 1000)
    state.on_message({"message_id": "m1", "sent_at": _dt(sent), "message": "My SSN is 512-44-7821.", "simulated": True})
    state.on_redacted(
        {
            "message_id": "m1",
            "sent_at": _dt(sent),
            "simulated": True,
            "has_pii": True,
            "pii_found": 1,
            "redacted_message": "My SSN is <SOCIALNUM>",
        }
    )
    snap = state.snapshot(watch="m1")
    row = snap["watch"]
    assert row["text"] == "My SSN is 512-44-7821."
    assert row["redacted"] == "My SSN is <SOCIALNUM>"
    assert row["types"] == ["SOCIALNUM"]
    assert row["latency"] is not None and row["latency"] < 5
    assert snap["pii_messages"] == 1 and snap["redacted_total"] == 1 and snap["raw_total"] == 1
    assert snap["types"] == [["SOCIALNUM", 1]] or snap["types"] == [("SOCIALNUM", 1)]
    assert sum(snap["minutes"]["pii"]) == 1


def test_history_read_back_has_no_latency() -> None:
    """Messages sent before the dashboard started are read back from Kafka: no redaction time for them."""
    state = LabState()
    old = int(time.time() * 1000) - 10 * 60_000
    state.on_redacted(
        {"message_id": "old", "sent_at": _dt(old), "simulated": False, "has_pii": False, "pii_found": 0,
         "redacted_message": "Thanks, that fixed it!"}
    )  # fmt: skip
    assert state.snapshot(watch="old")["watch"]["latency"] is None
    assert state.snapshot()["latency"]["median"] is None


def test_walkthrough_pipeline_is_one_redaction_table() -> None:
    statements = pipeline_statements(ROOT)
    assert [table for table, _ in statements] == ["chat_messages_redacted"]
    sql = statements[0][1]
    assert "AI_DETECT_PII" in sql and "'redact'" in sql
    # The safe table must never copy the original text or the findings (they contain the PII itself).
    select = sql.split("FROM (", 1)[0]
    assert not re.search(r"\bmessage\b(?!_)", select), "chat_messages_redacted must not keep the original message"
    assert "entities " not in select.replace("CARDINALITY(pii.entities)", "")
