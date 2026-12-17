import argparse
import csv
import json
import pandas as pd
from kafka import KafkaProducer


def derive_congestion(speed_kmh, occupancy=None):
    if speed_kmh is not None and speed_kmh < 25:
        return "high"
    if occupancy is not None and occupancy > 25:
        return "high"
    if speed_kmh is not None and speed_kmh < 50:
        return "medium"
    return "low"


def make_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def stream_matrix(csv_path: str, source: str, bootstrap: str, topic: str, rows: int):
    df = pd.read_csv(csv_path, index_col=0).head(rows)
    producer = make_producer(bootstrap)
    count = 0
    for ts_label, row in df.iterrows():
        iso_ts = pd.to_datetime(ts_label, utc=True).isoformat()
        for sensor_id, val in row.items():
            if pd.isna(val):
                continue
            speed_kmh = round(float(val), 2)
            msg = {
                "timestamp": iso_ts,
                "source": source,
                "sensor_id": str(sensor_id),
                "segment_id": f"{source}_{sensor_id}",
                "speed_kmh": speed_kmh,
                "vehicle_count": None,
                "occupancy": None,
                "congestion_level": derive_congestion(speed_kmh),
            }
            producer.send(topic, value=msg)
            count += 1
    producer.flush()
    producer.close()
    print(f"Published {count} {source} records to {topic}")


def stream_pems(csv_path: str, bootstrap: str, topic: str, limit: int):
    producer = make_producer(bootstrap)
    count = 0
    with open(csv_path, mode="r", encoding="utf-8", newline="") as f:
        for idx, r in enumerate(csv.DictReader(f)):
            if limit and idx >= limit:
                break
            mph = r.get("Avg Speed (mph)")
            flow = r.get("Total Flow")
            occ = r.get("Avg Occupancy (%)")
            speed_kmh = round(float(mph) * 1.60934, 2) if mph else None
            veh_count = int(float(flow)) if flow else None
            occ_val = float(occ) if occ else None
            msg = {
                "timestamp": r.get("5 Minutes") or r.get("Timestamp"),
                "source": "pems",
                "sensor_id": str(r.get("Station", "unknown")),
                "segment_id": f"fwy_{r.get('Freeway', 'na')}_{r.get('Direction', 'na')}",
                "speed_kmh": speed_kmh,
                "vehicle_count": veh_count,
                "occupancy": occ_val,
                "congestion_level": derive_congestion(speed_kmh, occ_val),
            }
            producer.send(topic, value=msg)
            count += 1
    producer.flush()
    producer.close()
    print(f"Published {count} pems records to {topic}")


def main():
    parser = argparse.ArgumentParser(description="Stream traffic datasets to Kafka")
    parser.add_argument("--mode", required=True, choices=["matrix", "pems"])
    parser.add_argument("--file", required=True, dest="csv_path")
    parser.add_argument("--source", default="metr_la", choices=["metr_la", "pems_bay", "pems"])
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="trafic")
    parser.add_argument("--limit", type=int, default=200)
    args = parser.parse_args()

    if args.mode == "matrix":
        stream_matrix(args.csv_path, args.source, args.bootstrap, args.topic, args.limit)
    else:
        stream_pems(args.csv_path, args.bootstrap, args.topic, args.limit)


if __name__ == "__main__":
    main()
