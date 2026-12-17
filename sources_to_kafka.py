import argparse
import csv
import json
from datetime import datetime, timezone
from confluent_kafka import Producer


def derive_congestion(speed_kmh, occupancy_ratio=None):
    if speed_kmh is not None and speed_kmh < 25:
        return "SATURE"
    if occupancy_ratio is not None and occupancy_ratio > 0.25:
        return "SATURE"
    if speed_kmh is not None and speed_kmh < 50:
        return "MODERE"
    return "FLUIDE"


def parse_iso_utc(raw_ts: str | None) -> str | None:
    if not raw_ts:
        return None
    s = raw_ts.strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        for fmt in ("%m/%d/%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%m/%d/%Y %H:%M"):
            try:
                dt = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat()


def make_producer(bootstrap: str) -> Producer:
    return Producer({"bootstrap.servers": bootstrap})


def stream_matrix(csv_path: str, source: str, bootstrap: str, topic: str, rows: int):
    producer = make_producer(bootstrap)
    count = 0
    with open(csv_path, mode="r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if not header:
            print(f"Empty CSV: {csv_path}")
            return
        sensors = [h.strip() for h in header[1:]]
        for idx, row in enumerate(reader):
            if rows and idx >= rows:
                break
            if not row:
                continue
            iso_ts = parse_iso_utc(row[0])
            for sensor_id, raw_val in zip(sensors, row[1:]):
                val_str = (raw_val or "").strip()
                if not val_str:
                    continue
                try:
                    speed_mph = float(val_str)
                except ValueError:
                    continue
                speed_kmh = round(speed_mph * 1.60934, 2)
                msg = {
                    "timestamp": iso_ts,
                    "source": source,
                    "sensor_id": sensor_id,
                    "segment_id": f"{source}_{sensor_id}",
                    "speed_kmh": speed_kmh,
                    "vehicle_count": None,
                    "occupancy": None,
                    "congestion_level": derive_congestion(speed_kmh),
                }
                producer.produce(topic, key=str(msg["sensor_id"]).encode("utf-8"), value=json.dumps(msg).encode("utf-8"))
                count += 1
    producer.flush()
    print(f"Published {count} {source} records to {topic}")


def stream_pems(csv_path: str, bootstrap: str, topic: str, limit: int):
    producer = make_producer(bootstrap)
    count = 0
    with open(csv_path, mode="r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for idx, raw_row in enumerate(reader):
            if limit and idx >= limit:
                break
            r = {(k or "").strip(): (v or "").strip() for k, v in raw_row.items()}
            ts_raw = r.get("5 Minutes") or r.get("Timestamp") or None
            iso_ts = parse_iso_utc(ts_raw)

            mph = r.get("Avg Speed (mph)")
            flow = r.get("Total Flow")
            occ_pct = r.get("Avg Occupancy (%)")

            speed_kmh = round(float(mph) * 1.60934, 2) if mph else None
            veh_count = int(float(flow)) if flow else None
            occ_ratio = round(float(occ_pct) / 100.0, 4) if occ_pct else None

            msg = {
                "timestamp": iso_ts,
                "source": "pems",
                "sensor_id": r.get("Station") or "unknown",
                "segment_id": f"fwy_{r.get('Freeway') or 'na'}_{r.get('Direction') or 'na'}",
                "speed_kmh": speed_kmh,
                "vehicle_count": veh_count,
                "occupancy": occ_ratio,
                "congestion_level": derive_congestion(speed_kmh, occ_ratio),
            }
            producer.produce(topic, key=str(msg["sensor_id"]).encode("utf-8"), value=json.dumps(msg).encode("utf-8"))
            count += 1
    producer.flush()
    print(f"Published {count} pems records to {topic}")


def stream_pems_5minagg(txt_path: str, bootstrap: str, topic: str, limit: int):
    producer = make_producer(bootstrap)
    count = 0
    with open(txt_path, mode="r", encoding="utf-8-sig", newline="") as f:
        first_line = f.readline().strip()
        iso_ts = parse_iso_utc(first_line)
        reader = csv.reader(f)
        for row in reader:
            if limit and count >= limit:
                break
            if len(row) < 4:
                continue
            station_id = row[0].strip()
            flow_str = row[1].strip()
            occ_str = row[2].strip()
            mph_str = row[3].strip()
            if not station_id or not mph_str:
                continue
            try:
                speed_kmh = round(float(mph_str) * 1.60934, 2)
                veh_count = int(float(flow_str)) if flow_str else None
                occ_ratio = round(float(occ_str), 4) if occ_str else None
            except ValueError:
                continue
            msg = {
                "timestamp": iso_ts,
                "source": "pems",
                "sensor_id": station_id,
                "segment_id": f"pems_st_{station_id}",
                "speed_kmh": speed_kmh,
                "vehicle_count": veh_count,
                "occupancy": occ_ratio,
                "congestion_level": derive_congestion(speed_kmh, occ_ratio),
            }
            producer.produce(topic, key=str(msg["sensor_id"]).encode("utf-8"), value=json.dumps(msg).encode("utf-8"))
            count += 1
    producer.flush()
    print(f"Published {count} pems (5minagg) records to {topic}")


def main():
    parser = argparse.ArgumentParser(description="Stream traffic datasets to Kafka")
    parser.add_argument("--mode", required=True, choices=["matrix", "pems", "pems_5minagg"])
    parser.add_argument("--file", required=True, dest="csv_path")
    parser.add_argument("--source", default="metr_la", choices=["metr_la", "pems_bay", "pems"])
    parser.add_argument("--bootstrap", default="kafka:29092")
    parser.add_argument("--topic", default="trafic")
    parser.add_argument("--limit", type=int, default=200)
    args = parser.parse_args()

    if args.mode == "matrix":
        stream_matrix(args.csv_path, args.source, args.bootstrap, args.topic, args.limit)
    elif args.mode == "pems_5minagg":
        stream_pems_5minagg(args.csv_path, args.bootstrap, args.topic, args.limit)
    else:
        stream_pems(args.csv_path, args.bootstrap, args.topic, args.limit)


if __name__ == "__main__":
    main()
