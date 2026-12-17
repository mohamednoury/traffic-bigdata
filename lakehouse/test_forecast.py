"""Test local du modèle sur METR-LA et d'une fenêtre chevauchant deux lots."""
import json
import csv
import os
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from .forecast import fit, predict, windows, examples, affected_windows


def main():
    spark = (SparkSession.builder.master("local[2]").appName("Test partie 3")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        data = (spark.read.option("header", True)
                .schema("segment_id string, window_start timestamp, mean_speed_kmh double")
                .csv("data/ml_history.csv"))
        model, scores = fit(data)
        print(json.dumps(scores), flush=True)
        assert scores["n_test"] > 1000 and 0 <= scores["mae_kmh"] < 300
        if os.getenv("EXPORT_EXAMPLES") == "1":
            # Le label reste hors du vecteur de variables.
            sample = (examples(data).where("window_start >= '2012-03-17 08:00:00'")
                      .orderBy("window_start", "segment_id").limit(60)
                      .withColumn("window_end", F.col("target_start")))
            result = predict(
                sample.withColumn("source", F.lit("metr_la")), model, 0)
            cols = ["segment_id", "window_start", "mean_speed_kmh", "target_start",
                    "forecast_speed_kmh", "forecast_level", "label"]
            with open("exemples_previsions.csv", "w", encoding="utf8", newline="") as out:
                writer = csv.writer(out)
                writer.writerow(cols[:-1] + ["actual_speed_kmh"])
                for row in result.selectExpr(*[f"cast({c} as string)" for c in cols]).collect():
                    writer.writerow(row)
        rows = spark.sql("""
            SELECT * FROM VALUES
            ('pems','A',TIMESTAMP '2026-01-01 10:00:00',20D),
            ('pems','A',TIMESTAMP '2026-01-01 10:04:59',40D),
            ('pems','A',TIMESTAMP '2026-01-01 10:05:00',60D),
            ('pems','A',TIMESTAMP '2026-01-01 10:15:00',90D),
            ('sim','A',TIMESTAMP '2026-01-01 10:00:00',80D)
            AS t(source,segment_id,event_time,speed_kmh)
        """)
        affected = affected_windows(rows, rows.where("speed_kmh = 40")).collect()
        assert len(affected) == 1 and affected[0].mean_speed_kmh == 30
        agg = windows(rows)
        assert examples(agg.where("source='pems'")).count() == 1
        preds = predict(agg, model, 1)
        assert preds.select("record_id").distinct().count() == 4
        first = preds.where("source='pems'").orderBy("window_start").first()
        assert first.mean_speed_kmh == 30 and first.measurement_count == 2
        assert first.target_start.minute == 5 and first.target_end.minute == 10
        assert 0 <= first.forecast_speed_kmh <= 300
        print("OK : fenêtres, sources, trous, cible et prédiction.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
