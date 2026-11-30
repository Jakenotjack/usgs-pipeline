"""Generate bounded UTC-month Step Functions input without contacting AWS."""

import argparse
import calendar
import json
import sys
from datetime import datetime, timezone
from pathlib import Path


def build_windows(start_year: int, end_year: int) -> list[dict[str, str]]:
    windows = []
    for year in range(start_year, end_year + 1):
        for month in range(1, 13):
            last_day = calendar.monthrange(year, month)[1]
            windows.append(
                {
                    "window_id": f"{year:04d}-{month:02d}",
                    "start_time": f"{year:04d}-{month:02d}-01T00:00:00.000Z",
                    "end_time": (
                        f"{year:04d}-{month:02d}-{last_day:02d}T23:59:59.999Z"
                    ),
                }
            )
    return windows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--start-year", type=int, default=2015)
    parser.add_argument("--end-year", type=int, default=2024)
    parser.add_argument("--batch-id", default="backfill-2015-2024-v1")
    parser.add_argument(
        "--run-id",
        default=datetime.now(timezone.utc).strftime("run-%Y%m%d-%H%M%S"),
    )
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.start_year > args.end_year:
        parser.error("--start-year must be no later than --end-year")
    payload = {
        "schema_version": "1.0",
        "batch_id": args.batch_id,
        "run_id": args.run_id,
        "bucket": args.bucket,
        "event_type": "earthquake",
        "min_magnitude": 4.5,
        "page_size": args.page_size,
        "windows": build_windows(args.start_year, args.end_year),
    }
    rendered = json.dumps(payload, indent=2) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
        print(
            f"generated_windows={len(payload['windows'])} output={args.output}",
            file=sys.stderr,
        )
    else:
        sys.stdout.write(rendered)


if __name__ == "__main__":
    main()
