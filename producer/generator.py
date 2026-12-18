"""Synthetic fintech payment event producer with fault injection.

Emits a mix of:
  * valid events
  * late events        (event_timestamp 5-15 minutes in the past)
  * duplicate events   (exact re-send of a recent valid payload)
  * malformed events   (corrupt JSON / contract violations -> routed to the DLQ by Spark)

`--fault-rate` is the fraction of messages that are NOT plain valid events:
40% of faults are malformed, 30% duplicates, 30% late.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

from schemas import PaymentEvent, TransactionStatus

CATEGORIES = ["RETAIL", "GROCERY", "CLOUD_SERVICES", "TRAVEL", "UTILITIES"]
TOPIC_MAIN = os.getenv("SOURCE_TOPIC", "payment-events")
POOL_SIZE = 200

BAD_PAYLOADS = [
    '{"corrupt_json": ',
    json.dumps({"account_id": "INVALID", "amount": -500.0}),
    json.dumps({"event_id": "bad-uuid", "amount": "NaN"}),
]


class Message(NamedTuple):
    key: str
    value: str
    kind: str  # valid | late | duplicate | malformed


def create_event(duplicate_pool: list[str], fault_rate: float) -> Message:
    roll = random.random()

    # 1. Malformed / schema-invalid payload (Spark routes these to the DLQ)
    if roll < fault_rate * 0.4:
        return Message("fault-key", random.choice(BAD_PAYLOADS), "malformed")

    # 2. Duplicate of a recent valid event
    if roll < fault_rate * 0.7 and duplicate_pool:
        dup_raw = random.choice(duplicate_pool)
        return Message(json.loads(dup_raw)["account_id"], dup_raw, "duplicate")

    # 3. Valid event, possibly arriving late (5-15 minutes old)
    kind = "valid"
    event_ts = datetime.now(UTC)
    if roll < fault_rate:
        event_ts -= timedelta(minutes=random.randint(5, 15))
        kind = "late"

    event = PaymentEvent(
        account_id=f"ACC-{random.randint(10000, 10250)}",
        merchant_category=random.choice(CATEGORIES),
        amount=round(random.uniform(5.0, 2500.0), 2),
        status=random.choices(
            [
                TransactionStatus.APPROVED,
                TransactionStatus.DECLINED,
                TransactionStatus.PENDING,
            ],
            weights=[0.85, 0.10, 0.05],
        )[0],
        event_timestamp=event_ts,
    )
    serialized = event.model_dump_json()
    duplicate_pool.append(serialized)
    if len(duplicate_pool) > POOL_SIZE:
        duplicate_pool.pop(0)

    return Message(event.account_id, serialized, kind)


def main() -> None:
    from confluent_kafka import (
        Producer,  # imported lazily so unit tests don't need librdkafka
    )

    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    )
    parser.add_argument("--rate", type=int, default=20, help="Events per second")
    parser.add_argument(
        "--fault-rate",
        type=float,
        default=0.05,
        help="Fraction of faulty/duplicate/late events",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=0,
        help="Stop after N events (0 = run forever)",
    )
    parser.add_argument(
        "--seed", type=int, default=None, help="Seed the RNG for reproducible runs"
    )
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    running = True

    def stop(_signum, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    delivery_errors = 0

    def delivery_callback(err, _msg):
        nonlocal delivery_errors
        if err:
            delivery_errors += 1
            print(f"[ERROR] Delivery failed: {err}", flush=True)

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap,
            "acks": "all",
            "enable.idempotence": True,
        }
    )

    duplicate_pool: list[str] = []
    counts: Counter[str] = Counter()
    interval = 1.0 / max(args.rate, 1)
    next_send = time.monotonic()

    print(
        f"Streaming to '{TOPIC_MAIN}' at {args.rate} msg/s "
        f"(bootstrap={args.bootstrap}, fault_rate={args.fault_rate})",
        flush=True,
    )

    sent = 0
    while running and (args.max_events == 0 or sent < args.max_events):
        msg = create_event(duplicate_pool, args.fault_rate)
        try:
            producer.produce(
                TOPIC_MAIN, key=msg.key, value=msg.value, callback=delivery_callback
            )
        except BufferError:
            producer.poll(1.0)  # local queue full: let it drain, then retry once
            producer.produce(
                TOPIC_MAIN, key=msg.key, value=msg.value, callback=delivery_callback
            )
        producer.poll(0)

        counts[msg.kind] += 1
        sent += 1
        if sent % 500 == 0:
            print(f"Published {sent} events {dict(counts)}", flush=True)

        next_send += interval
        delay = next_send - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    print("\nFlushing remaining messages...", flush=True)
    producer.flush(10)
    print(
        f"Done. Published {sent} events {dict(counts)}; delivery errors: {delivery_errors}",
        flush=True,
    )


if __name__ == "__main__":
    main()
