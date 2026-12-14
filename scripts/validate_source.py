#!/usr/bin/env python3
"""Validate the downloaded public dataset without modifying it."""

import argparse
import csv
from collections import Counter
from datetime import datetime, timezone, timedelta
from pathlib import Path

BEHAVIORS = {"pv", "cart", "fav", "buy"}
CHINA = timezone(timedelta(hours=8))


def validate_file(path: str, limit: int = 0) -> dict:
    count = invalid = 0
    types = Counter()
    minimum = maximum = None
    with Path(path).open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        for row in reader:
            count += 1
            if limit and count > limit:
                count -= 1
                break
            if len(row) != 5:
                invalid += 1
                continue
            user_id, item_id, category_id, behavior, raw_ts = row
            try:
                timestamp = int(raw_ts)
                int(user_id)
                int(item_id)
                int(category_id)
                if timestamp <= 0 or behavior not in BEHAVIORS:
                    raise ValueError
            except ValueError:
                invalid += 1
                continue
            types[behavior] += 1
            minimum = timestamp if minimum is None else min(minimum, timestamp)
            maximum = timestamp if maximum is None else max(maximum, timestamp)

    return {
        "rows_checked": count,
        "invalid_rows": invalid,
        "behavior_counts": dict(sorted(types.items())),
        "minimum_ts": minimum,
        "maximum_ts": maximum,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("file", help="Path to the headerless UserBehavior.csv")
    parser.add_argument("--limit", type=int, default=0, help="Validate at most this many rows (0 means all)")
    args = parser.parse_args()
    result = validate_file(args.file, args.limit)

    print(f"rows_checked={result['rows_checked']}")
    print(f"invalid_rows={result['invalid_rows']}")
    print(f"behavior_counts={result['behavior_counts']}")
    if result["minimum_ts"] is not None:
        print("event_time_min_china=" + datetime.fromtimestamp(result["minimum_ts"], CHINA).isoformat(sep=" "))
        print("event_time_max_china=" + datetime.fromtimestamp(result["maximum_ts"], CHINA).isoformat(sep=" "))
    return 1 if result["invalid_rows"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

