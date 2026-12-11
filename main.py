"""Local entry point for Jetstream collection.

Usage:
    python main.py --duration 60 --max-events 100
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
from pathlib import Path

from dotenv import load_dotenv

from src.ingestion.jetstream_client import (
    DEFAULT_HOST,
    append_jsonl,
    build_subscription_url,
    event_statistics,
    receive_events,
)

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_OUTPUT = PROJECT_ROOT / "data" / "raw" / "bluesky_events.jsonl"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Collect Bluesky Jetstream events to JSONL.")
    parser.add_argument("--duration", type=float, default=60.0,
                        help="Maximum collection time in seconds (default: 60).")
    parser.add_argument("--max-events", type=int, default=100,
                        help="Maximum number of events to collect (default: 100).")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT,
                        help=f"Output JSONL path (default: {DEFAULT_OUTPUT}).")
    return parser.parse_args()


async def run(duration: float, max_events: int, output: Path) -> dict[str, int]:
    host = os.getenv("JETSTREAM_HOST", DEFAULT_HOST)
    url = build_subscription_url(host=host)
    logging.getLogger(__name__).info("Subscribing to %s", url)

    events = await receive_events(url, max_events=max_events, duration_s=duration)
    written = append_jsonl(events, output)

    stats = event_statistics(events)
    stats["written"] = written
    return stats


def main() -> None:
    load_dotenv()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args()
    try:
        stats = asyncio.run(run(args.duration, args.max_events, args.output))
    except KeyboardInterrupt:
        print("\nInterrupted — exiting gracefully.")
        return

    print("\n=== Collection statistics ===")
    for key, value in stats.items():
        print(f"{key:>14}: {value}")


if __name__ == "__main__":
    main()
