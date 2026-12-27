"""Local simulation of the streaming aggregation (no Kafka/Spark needed)."""
import json
from collections import Counter, defaultdict


def aggregate(events):
    seen = set()
    per_minute = defaultdict(Counter)
    for event in events:
        if event["event_id"] in seen:
            continue
        seen.add(event["event_id"])
        minute = event["event_time"][:16]
        per_minute[minute][event["event_type"]] += 1
    return {minute: dict(counts) for minute, counts in sorted(per_minute.items())}


if __name__ == "__main__":
    with open("data/events.jsonl") as fh:
        events = [json.loads(line) for line in fh if line.strip()]
    print(json.dumps(aggregate(events), indent=2))
