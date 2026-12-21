
import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CSV = ROOT / "data" / "raw" / "Reviews.csv"


def parse_args():
    parser = argparse.ArgumentParser(
        description="Replay Amazon customer reviews to Kafka"
    )

    parser.add_argument(
        "--file",
        default=str(DEFAULT_CSV)
    )

    parser.add_argument(
        "--bootstrap-server",
        default="127.0.0.1:9092"
    )

    parser.add_argument(
        "--topic",
        default="ecommerce.reviews"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=1000
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=0.05
    )

    return parser.parse_args()


def build_event(row):
    review_id = int(row["Id"])
    score = int(row["Score"])
    event_time = int(row["Time"])
    text = row["Text"].strip()
    product_id = row["ProductId"].strip()

    if not text or not product_id:
        raise ValueError("Missing review text or product ID")

    if not 1 <= score <= 5:
        raise ValueError("Invalid review score")

    return {
        "review_id": review_id,
        "product_id": product_id,
        "user_id": row["UserId"],
        "score": score,
        "summary": row["Summary"],
        "text": text,
        "helpfulness_numerator": int(
            row["HelpfulnessNumerator"]
        ),
        "helpfulness_denominator": int(
            row["HelpfulnessDenominator"]
        ),
        "event_time": event_time,
        "review_date": datetime.fromtimestamp(
            event_time, tz=timezone.utc
        ).strftime("%Y-%m-%d"),
        "ingestion_time": datetime.now(
            timezone.utc
        ).isoformat()
    }


def main():
    args = parse_args()

    if args.limit < 0 or args.delay < 0:
        raise ValueError("Limit and delay must be positive or zero")

    csv_path = Path(args.file)

    if not csv_path.is_file():
        raise FileNotFoundError(csv_path)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_server,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
        enable_idempotence=True,
        linger_ms=10
    )

    sent = 0
    skipped = 0
    pending = []
    start = time.monotonic()

    print("=" * 60)
    print("AMAZON REVIEWS KAFKA PRODUCER")
    print("=" * 60)
    print("Dataset:", csv_path)
    print("Broker:", args.bootstrap_server)
    print("Topic:", args.topic)
    print("Limit:", args.limit or "ALL")
    print("Delay:", args.delay, "seconds")
    print("=" * 60)

    try:
        with csv_path.open(
            encoding="utf-8-sig", newline=""
        ) as file:

            reader = csv.DictReader(file)

            for row in reader:
                if args.limit and sent >= args.limit:
                    break

                try:
                    event = build_event(row)

                except (ValueError, KeyError, TypeError):
                    skipped += 1
                    continue

                future = producer.send(
                    args.topic,
                    key=event["product_id"],
                    value=event
                )

                pending.append(future)
                sent += 1

                if sent % 100 == 0:
                    for item in pending:
                        item.get(timeout=60)

                    pending.clear()

                    print(
                        f"Confirmed reviews: {sent} | "
                        f"Skipped: {skipped}",
                        flush=True
                    )

                if args.delay > 0:
                    time.sleep(args.delay)

        for item in pending:
            item.get(timeout=60)

        producer.flush()

        elapsed = time.monotonic() - start

        print("=" * 60)
        print("PRODUCER COMPLETED SUCCESSFULLY")
        print("Total reviews confirmed:", sent)
        print("Skipped reviews:", skipped)
        print(f"Duration: {elapsed:.2f} seconds")
        print(f"Throughput: {sent / max(elapsed, 0.001):.2f} reviews/s")
        print("=" * 60)

    finally:
        producer.close()


if __name__ == "__main__":
    main()

