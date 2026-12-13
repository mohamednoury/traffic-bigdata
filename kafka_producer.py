import argparse
import csv
import json
import signal
import sys
import time
from pathlib import Path
from confluent_kafka import Producer
from data_generator import generate_sensor_batch

RUNNING = True


def _handle_stop(signum, frame):
    global RUNNING
    RUNNING = False


def delivery_report(err, msg):
    if err is not None:
        print(f"[KAFKA ERR] Delivery failed for {msg.key()}: {err}", file=sys.stderr)


def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8-sig") as f:
        return json.load(f)


def stream_rows(rows_iter, topic: str, interval: float, producer, dry_out, max_batches: int):
    batch_num = 0
    for batch in rows_iter:
        if not RUNNING:
            break
        for event in batch:
            payload = json.dumps(event).encode("utf-8")
            key = str(event["sensor_id"]).encode("utf-8")
            if dry_out is not None:
                dry_out.write(payload.decode("utf-8") + "\n")
            else:
                producer.produce(topic=topic, key=key, value=payload, callback=delivery_report)

        if producer is not None:
            producer.poll(0)
            producer.flush()

        batch_num += 1
        print(f"[BATCH {batch_num}] Published {len(batch)} events to '{topic}' (dry_run={dry_out is not None})")

        if max_batches > 0 and batch_num >= max_batches:
            break

        time.sleep(interval)


def iter_live_batches(sensors: list):
    while True:
        yield generate_sensor_batch(sensors)


def iter_csv_batches(csv_path: str, group_by_timestamp: bool = True):
    with open(csv_path, "r", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        current_ts = None
        current_batch = []

        for raw in reader:
            row = {
                "timestamp": raw["timestamp"],
                "source": raw.get("source", "replay_csv"),
                "sensor_id": raw["sensor_id"],
                "segment_id": raw["segment_id"],
                "speed_kmh": float(raw["speed_kmh"]),
                "vehicle_count": int(float(raw["vehicle_count"])),
                "occupancy": float(raw["occupancy"]),
                "congestion_level": raw.get("congestion_level", "MODERE"),
            }
            if not group_by_timestamp:
                yield [row]
                continue

            if current_ts is None:
                current_ts = row["timestamp"]
            if row["timestamp"] != current_ts and current_batch:
                yield current_batch
                current_batch = [row]
                current_ts = row["timestamp"]
            else:
                current_batch.append(row)

        if current_batch:
            yield current_batch


def main():
    parser = argparse.ArgumentParser(description="Publish simulated or replayed traffic events to Kafka.")
    parser.add_argument("--config", default="config.json", help="Path to config.json")
    parser.add_argument("--replay-csv", default="", help="Path to CSV file to replay instead of live generation")
    parser.add_argument("--loop", action="store_true", help="Loop CSV replay continuously from the start")
    parser.add_argument("--dry-run", action="store_true", help="Print & save JSONL locally without requiring Kafka")
    parser.add_argument("--max-batches", type=int, default=0, help="Stop after N batches (0 = infinite)")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    cfg = load_config(args.config)
    topic = cfg.get("topic", "trafic")
    interval = float(cfg.get("publish_interval_sec", 1.0))
    sensors = cfg["sensors"]

    producer = None
    dry_out = None
    if args.dry_run:
        Path("data").mkdir(parents=True, exist_ok=True)
        dry_out = open("data/sample_trafic.jsonl", "w", encoding="utf-8")
    else:
        producer = Producer({"bootstrap.servers": cfg["bootstrap_servers"]})

    try:
        if args.replay_csv:
            while RUNNING:
                stream_rows(
                    iter_csv_batches(args.replay_csv),
                    topic=topic,
                    interval=interval,
                    producer=producer,
                    dry_out=dry_out,
                    max_batches=args.max_batches,
                )
                if not args.loop or (args.max_batches > 0):
                    break
        else:
            stream_rows(
                iter_live_batches(sensors),
                topic=topic,
                interval=interval,
                producer=producer,
                dry_out=dry_out,
                max_batches=args.max_batches,
            )
    finally:
        if producer is not None:
            producer.flush()
        if dry_out is not None:
            dry_out.close()


if __name__ == "__main__":
    main()
