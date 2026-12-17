"""Test Spark et Hudi isolé, sans Kafka ni MinIO. Exécuter comme module."""
import json
import os
import tempfile
from pathlib import Path

from kafka_producer import iter_csv_batches


def main():
    with tempfile.TemporaryDirectory() as tmp:
        os.environ["LAKE_ROOT"] = Path(tmp).as_uri()
        from .pipeline import process
        from .storage import ROOT, SILVER, GOLD, session

        spark = session()
        try:
            from .forecast import OUTPUT, load_or_train
            model = load_or_train(spark)

            def send(messages, batch):
                rows = [(0, i, message.encode()) for i, message in enumerate(messages)]
                process(spark.createDataFrame(rows, "partition INT, offset LONG, value BINARY"), batch, model)

            data = [row for group in iter_csv_batches("data/replay_trafic.csv") for row in group]
            messages = [json.dumps(row) for row in data]
            send(messages + [messages[0], "invalide"], 0)
            assert spark.read.parquet(ROOT + "/bronze/trafic").count() == len(data) + 2
            assert spark.read.parquet(ROOT + "/rejets").count() == 1
            assert spark.read.format("hudi").load(SILVER).count() == len(data)
            # Correction tardive dans la même fenêtre, puis rejeu.
            update = dict(data[0], speed_kmh=0.0)
            send([json.dumps(update)], 1)
            send([json.dumps(update)], 1)
            assert spark.read.format("hudi").load(SILVER).count() == len(data)
            data[0] = update
            groups = {}
            for row in data:
                key = row["segment_id"], row["timestamp"][:16]
                groups.setdefault(key, []).append(row["speed_kmh"])
            gold = spark.read.format("hudi").load(GOLD).collect()
            assert len(gold) == len(groups)
            for row in gold:
                speeds = groups.pop((row.segment_id, row.window_start.strftime("%Y-%m-%dT%H:%M")))
                avg = sum(speeds) / len(speeds)
                assert abs(row.mean_speed_kmh - avg) < 0.00501
                assert row.measurement_count == len(speeds)
                assert row.congestion_level == ("FLUIDE" if avg >= 55 else "MODERE" if avg >= 30 else "CONGESTIONNE")
            forecasts = spark.read.format("hudi").load(OUTPUT).collect()
            assert len(forecasts) == 6  # trois tronçons, deux périodes
            for forecast in forecasts:
                speeds = [r["speed_kmh"] for r in data
                          if r["segment_id"] == forecast.segment_id
                          and int(r["timestamp"][14:16]) // 5 == forecast.window_start.minute // 5]
                assert abs(forecast.mean_speed_kmh - sum(speeds) / len(speeds)) < 0.00501
                assert forecast.measurement_count == len(speeds)
                assert forecast.target_start == forecast.window_end
                assert 0 <= forecast.forecast_speed_kmh <= 300
            print(f"OK : {len(data)} mesures Silver, {len(gold)} fenêtres Gold.")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
