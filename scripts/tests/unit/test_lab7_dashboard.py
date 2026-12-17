"""Unit tests for the Lab 7 dashboard's state: per-product sentiment, alerts, latency and posting."""

import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from scripts.lab7.dashboard.server import (
    ASPECTS,
    MAX_TEXT,
    PRODUCTS,
    SAMPLES,
    TRICKY,
    LabState,
    parse_post,
)
from scripts.lab7.lab7_flink import pipeline_statements, reads_posted_reviews_only

ROOT = Path(__file__).parent.parent.parent.parent


def _dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _review(rid: str, ms: int, product: str = "Nimbus Watch", platform: str = "social", simulated: bool = False):
    return {"review_id": rid, "product": product, "platform": platform, "posted_at": _dt(ms),
            "review": "The battery is dead by lunchtime.", "simulated": simulated}  # fmt: skip


def _score(rid: str, ms: int, aspect: str = "battery", sentiment: str = "negative", product: str = "Nimbus Watch"):
    return {**_review(rid, ms, product), "aspect": aspect, "sentiment": sentiment, "score": 0.9}


def test_samples_cover_every_aspect() -> None:
    assert set(SAMPLES) == set(ASPECTS)
    assert all(0 < len(t) <= MAX_TEXT for s in SAMPLES.values() for t in s.values())
    for aspect, s in SAMPLES.items():
        assert all(aspect in t.lower() for t in s.values()), "each sample must name its aspect, or the model skips it"


def test_review_and_score_join_into_one_feed_row() -> None:
    state = LabState()
    now = int(time.time() * 1000)
    state.on_review(_review("r1", now, simulated=True))
    state.on_scored(_score("r1", now))
    snap = state.snapshot(watch="r1")
    row = snap["watch"][0]
    assert row["text"] == "The battery is dead by lunchtime."
    assert row["scores"] == [{"aspect": "battery", "sentiment": "negative", "score": 0.9}]
    assert row["latency"] is not None and row["latency"] < 5
    assert snap["products"]["Nimbus Watch"]["battery"]["negative"] == 1
    assert snap["platforms"]["social"]["negative"] == 1
    assert snap["scored_reviews"] == 1 and snap["totals"]["negative"] == 1


def test_history_read_back_has_no_latency() -> None:
    state = LabState()
    old = int(time.time() * 1000) - 10 * 60_000
    state.on_scored(_score("old", old, sentiment="positive"))
    assert state.snapshot(watch="old")["watch"][0]["latency"] is None
    assert state.snapshot()["latency"]["median"] is None


def test_recent_alerts_are_live_old_ones_are_not() -> None:
    state = LabState()
    now = int(time.time() * 1000)
    state.on_review(_review("r1", now))
    minute = now // 60_000 * 60_000
    state.on_alert(
        {"window_end": _dt(minute), "product": "Nimbus Speaker", "aspect": "sound", "negative": 6, "reviews": 8}
    )
    state.on_alert({"window_end": _dt(minute - 10 * 60_000), "product": "Nimbus Buds", "aspect": "price",
                    "negative": 4, "reviews": 5})  # fmt: skip
    snap = state.snapshot()
    assert snap["live_alerts"] == [["Nimbus Speaker", "sound"]]
    assert [a["product"] for a in snap["alerts"]] == ["Nimbus Speaker", "Nimbus Buds"]


def test_parse_post() -> None:
    assert parse_post({"text": " Great sound! ", "product": "Nimbus Buds"}) == [
        ("Great sound!", "Nimbus Buds", "web store")
    ]
    for bad in ({"text": "x", "product": "Nimbus Phone"}, {"text": "", "product": PRODUCTS[0]},
                {"text": "x" * (MAX_TEXT + 1), "product": PRODUCTS[0]},
                {"text": "x", "product": PRODUCTS[0], "platform": "fax"}):  # fmt: skip
        with pytest.raises(ValueError):
            parse_post(bad)


def test_walkthrough_pipeline_is_scores_alerts_then_llm() -> None:
    statements = pipeline_statements(ROOT)
    assert [table for table, _ in statements] == ["review_sentiment", "aspect_alerts", "review_sentiment_llm"]
    scores, alerts, llm = (sql for _, sql in statements)
    assert "AI_SENTIMENT" in scores and all(f"'{a}'" in scores for a in ASPECTS)
    assert "HOP(TABLE review_sentiment" in alerts and "HAVING" in alerts
    # AI_COMPLETE finds the aspects, AI_SENTIMENT scores them; only for reviews posted from the dashboard
    assert "AI_COMPLETE(`system.anthropic.claude-sonnet" in llm and "AI_SENTIMENT" in llm
    assert reads_posted_reviews_only(llm) and not reads_posted_reviews_only(scores)


def test_tricky_samples_are_distinct_and_short() -> None:
    texts = [t["text"] for t in TRICKY]
    assert len(set(texts)) == len(texts) and all(0 < len(t) <= MAX_TEXT for t in texts)


def test_unknown_rows_are_kept_but_not_counted() -> None:
    """review_sentiment keeps rows for aspects a review doesn't mention, as "unknown"; the pies skip them."""
    state = LabState()
    now = int(time.time() * 1000)
    state.on_scored(_score("r1", now, aspect="battery", sentiment="negative"))
    state.on_scored(_score("r1", now, aspect="sound", sentiment="unknown"))
    snap = state.snapshot(watch="r1")
    assert snap["products"]["Nimbus Watch"]["battery"]["negative"] == 1
    assert sum(snap["products"]["Nimbus Watch"]["sound"].values()) == 0
    assert len(snap["watch"][0]["scores"]) == 2
