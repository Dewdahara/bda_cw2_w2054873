"""Phase 2.1 asynchronous event producer (Track ODD).

Simulates view / cart / purchase shopping events from the cleaned Kaggle
electronics records (Phase 1 Silver export) and sends them to Azure Event Hubs.

THESE ARE SIMULATED EVENTS, NOT AN ORIGINAL CLICKSTREAM. Every event carries
data_origin = "simulated_from_kaggle_record" and the Silver record it came from.

Seven-field contract (brief, Section 2.4): event_id, product_id, category,
event_type, metric_value, latency_ms, event_timestamp.

Generation rules (deterministic from SEED, so a rerun with the same seed and the
same replay start produces identical events):
  * Records are replayed in source order (source_row_number), cycling if needed.
  * metric_value = (CustomerSatisfaction - 3) / 2, range [-1, 1] (brief rule).
  * event_type: seeded choice. PurchaseIntent = 1 -> view 50%, cart 30%,
    purchase 20%; PurchaseIntent = 0 -> view 80%, cart 20%, purchase 0%.
  * latency_ms: simulated page-response time = base by event type
    (view 120, cart 180, purchase 250 ms) + seeded Gaussian jitter (sd 40 ms),
    never below 20 ms.
  * event_timestamp: replay timestamp = REPLAY START (wall-clock UTC when the
    run starts, recorded in the run manifest) + sequence_number / rate seconds.
    This is the "replay-time timestamp adjustment": the Kaggle file has no
    event times, so all times are generated.

Usage (PowerShell):
  $env:EVENTHUB_CONNECTION_STR = "<send-policy connection string>"
  $env:EVENTHUB_NAME = "shop-events"
  python producer.py --dry-run --duration 5        # no Azure, prints events
  python producer.py --rate 10 --duration 600      # send for 10 minutes
Stop early with Ctrl+C: the current batch finishes, the client closes cleanly
and the run manifest is still written.
"""

import argparse
import asyncio
import json
import logging
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

SEED = 6006
EVENT_NAMESPACE = uuid.UUID("6d0a6c8e-3f0b-4f6e-9a55-2c6f0b1d6006")
BASE_LATENCY_MS = {"view": 120, "cart": 180, "purchase": 250}
WEIGHTS = {1: (["view", "cart", "purchase"], [0.5, 0.3, 0.2]),
           0: (["view", "cart", "purchase"], [0.8, 0.2, 0.0])}
MAX_SEND_ATTEMPTS = 3

HERE = Path(__file__).resolve().parent
DEFAULT_INPUT = HERE.parent / "data" / "exports" / "silver_records.jsonl"
RUNS_DIR = HERE / "runs"

log = logging.getLogger("producer")


def load_records(path):
    """Read Silver records and keep the fields the simulation needs, in source order."""
    records = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            r = json.loads(line)
            records.append({
                "record_id": r["record_id"],
                "product_id": str(r["product_id"]),
                "category": r["category"],
                "satisfaction": int(r["CustomerSatisfaction"]),
                "intent": int(r["PurchaseIntent"]),
                "row": int(r["source_row_number"]),
            })
    records.sort(key=lambda r: r["row"])
    if not records:
        raise ValueError(f"No records in {path}")
    return records


def make_event(seq, record, rng, replay_start, rate):
    """Build one simulated event (seven contract fields + provenance labels)."""
    types, weights = WEIGHTS[record["intent"]]
    event_type = rng.choices(types, weights=weights, k=1)[0]
    latency = max(20, round(BASE_LATENCY_MS[event_type] + rng.gauss(0, 40)))
    ts = replay_start + timedelta(seconds=seq / rate)
    return {
        "event_id": str(uuid.uuid5(EVENT_NAMESPACE, f"{SEED}:{seq}")),
        "product_id": record["product_id"],
        "category": record["category"],
        "event_type": event_type,
        "metric_value": (record["satisfaction"] - 3) / 2,
        "latency_ms": latency,
        "event_timestamp": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        # provenance labels (not part of the seven-field contract)
        "data_origin": "simulated_from_kaggle_record",
        "source_record_id": record["record_id"],
        "replay_start_utc": replay_start.isoformat().replace("+00:00", "Z"),
    }


class Stats:
    def __init__(self):
        self.generated = self.sent = self.failed = self.batches = 0


async def send_with_retry(producer, batch_events, stats, failed_path):
    """Send one second's events. Retries with backoff; failed events are saved, not lost."""
    from azure.eventhub import EventData
    from azure.eventhub.exceptions import EventHubError

    # group by category so each category's events go to one partition, in order
    by_category = {}
    for e in batch_events:
        by_category.setdefault(e["category"], []).append(e)

    for category, events in by_category.items():
        for attempt in range(1, MAX_SEND_ATTEMPTS + 1):
            try:
                batch = await producer.create_batch(partition_key=category)
                for e in events:
                    data = EventData(json.dumps(e))
                    data.properties = {"data_origin": "simulated"}
                    batch.add(data)
                await producer.send_batch(batch)
                stats.sent += len(events)
                break
            except (EventHubError, ValueError, OSError) as exc:
                wait = 2 ** (attempt - 1)
                log.warning("Send failed for %d %s events (attempt %d/%d): %s",
                            len(events), category, attempt, MAX_SEND_ATTEMPTS, exc)
                if attempt == MAX_SEND_ATTEMPTS:
                    stats.failed += len(events)
                    with open(failed_path, "a", encoding="utf-8") as f:
                        for e in events:
                            f.write(json.dumps(e) + "\n")
                    log.error("Gave up on %d events; saved to %s", len(events), failed_path.name)
                else:
                    await asyncio.sleep(wait)


async def run(args, stop_event):
    records = load_records(args.input)
    rng = random.Random(SEED)
    replay_start = datetime.now(timezone.utc).replace(microsecond=0)
    RUNS_DIR.mkdir(exist_ok=True)
    run_id = replay_start.strftime("run_%Y%m%dT%H%M%SZ")
    failed_path = RUNS_DIR / f"{run_id}_failed_events.jsonl"
    stats = Stats()
    total = int(args.rate * args.duration)
    log.info("Run %s: %d events at %d/s, replay start %s, seed %d, %s",
             run_id, total, args.rate, replay_start.isoformat(), SEED,
             "DRY RUN" if args.dry_run else f"hub '{args.eventhub_name}'")

    producer = None
    if not args.dry_run:
        from azure.eventhub.aio import EventHubProducerClient
        producer = EventHubProducerClient.from_connection_string(
            args.connection_str, eventhub_name=args.eventhub_name, retry_total=2)

    started = time.monotonic()
    seq = 0
    try:
        while seq < total and not stop_event.is_set():
            second_events = []
            for _ in range(args.rate):
                if seq >= total:
                    break
                record = records[seq % len(records)]
                second_events.append(make_event(seq, record, rng, replay_start, args.rate))
                seq += 1
            stats.generated += len(second_events)

            if args.dry_run:
                for e in second_events[:3]:
                    print(json.dumps(e))
                stats.sent += len(second_events)
            else:
                await send_with_retry(producer, second_events, stats, failed_path)
            stats.batches += 1

            # keep real time in step with event time (rate events per second)
            target = started + stats.batches
            delay = target - time.monotonic()
            if delay > 0:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
            if stats.batches % 30 == 0:
                log.info("Progress: %d generated, %d sent, %d failed",
                         stats.generated, stats.sent, stats.failed)
    except asyncio.CancelledError:
        log.info("Cancelled: finishing shutdown")
    finally:
        if producer is not None:
            await producer.close()
        manifest = {
            "run_id": run_id,
            "data_origin": "simulated_from_kaggle_record (not an original clickstream)",
            "seed": SEED,
            "replay_start_utc": replay_start.isoformat().replace("+00:00", "Z"),
            "timestamp_rule": "event_timestamp = replay_start_utc + sequence / rate seconds",
            "rate_per_second": args.rate,
            "requested_events": total,
            "generated": stats.generated,
            "sent": stats.sent,
            "failed": stats.failed,
            "failed_events_file": failed_path.name if stats.failed else None,
            "stopped_early": stats.generated < total,
            "dry_run": args.dry_run,
            "eventhub_name": None if args.dry_run else args.eventhub_name,
            "input": str(args.input),
        }
        manifest_path = RUNS_DIR / f"{run_id}_manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        log.info("Shutdown complete: %d sent, %d failed. Manifest: %s",
                 stats.sent, stats.failed, manifest_path.name)
    return stats


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Simulated shopping-event producer (Track ODD)")
    p.add_argument("--rate", type=int, default=10, help="events per second, 5 to 20 (default 10)")
    p.add_argument("--duration", type=int, default=600, help="seconds to run (default 600)")
    p.add_argument("--input", type=Path, default=DEFAULT_INPUT, help="Silver records JSONL")
    p.add_argument("--dry-run", action="store_true", help="print events, send nothing")
    args = p.parse_args(argv)
    if not 5 <= args.rate <= 20:
        p.error("--rate must be between 5 and 20 events per second")
    args.connection_str = os.environ.get("EVENTHUB_CONNECTION_STR", "")
    args.eventhub_name = os.environ.get("EVENTHUB_NAME", "")
    if not args.dry_run and not (args.connection_str and args.eventhub_name):
        p.error("set EVENTHUB_CONNECTION_STR and EVENTHUB_NAME, or use --dry-run")
    return args


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("azure").setLevel(logging.WARNING)
    args = parse_args(argv)

    async def runner():
        stop_event = asyncio.Event()
        if sys.platform != "win32":
            import signal
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, stop_event.set)
        return await run(args, stop_event)

    try:
        stats = asyncio.run(runner())
    except KeyboardInterrupt:  # Windows: Ctrl+C cancels the task; cleanup already ran
        log.info("Stopped by Ctrl+C")
        return 0
    return 0 if stats.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
