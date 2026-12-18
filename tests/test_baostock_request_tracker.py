from __future__ import annotations

import json

from duckdb_storage.viewer import BaoStockRequestTracker


def test_baostock_request_tracker_default_total_limit_is_1500000(tmp_path):
    tracker = BaoStockRequestTracker(str(tmp_path))

    assert tracker.daily_limit is None
    assert tracker.display_limit == 1_500_000
    assert tracker.total_limit == 1_500_000
    assert "1500000" in tracker.limit_message


def test_baostock_request_tracker_stops_at_total_limit_and_persists(tmp_path):
    tracker = BaoStockRequestTracker(str(tmp_path))
    tracker._count = 1_499_999

    assert tracker.consume() is True
    assert tracker.get_count() == 1_500_000
    assert tracker.is_limit_reached() is True
    assert tracker.consume() is False

    saved = json.loads(
        (tmp_path / "baostock_request_usage.json").read_text(encoding="utf-8")
    )
    assert saved["count"] == 1_500_000
    assert saved["total_count"] == 1_500_000
