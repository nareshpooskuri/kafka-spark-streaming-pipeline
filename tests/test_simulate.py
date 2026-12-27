import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from simulate import aggregate


def test_aggregate_dedupes_and_buckets_by_minute():
    events = [
        {"event_id": "e1", "event_type": "click", "event_time": "2026-01-01T10:00:05"},
        {"event_id": "e1", "event_type": "click", "event_time": "2026-01-01T10:00:05"},
        {"event_id": "e2", "event_type": "view", "event_time": "2026-01-01T10:01:00"},
    ]
    result = aggregate(events)
    assert result["2026-01-01T10:00"]["click"] == 1
    assert result["2026-01-01T10:01"]["view"] == 1
