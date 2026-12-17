"""Affiche les dernières fenêtres Gold en lisant le snapshot Hudi."""
from .storage import GOLD, session


def main():
    spark = session()
    try:
        from .forecast import OUTPUT, METRICS
        spark.read.format("hudi").load(GOLD).createOrReplaceTempView("congestion")
        spark.sql("""
            SELECT window_start, segment_id, sensor_count, measurement_count,
                   mean_speed_kmh, congestion_level
            FROM congestion
            ORDER BY window_start DESC, segment_id
            LIMIT 12
        """).show(truncate=False)
        for location in [METRICS, OUTPUT]:
            path = spark._jvm.org.apache.hadoop.fs.Path(location)
            if not path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path):
                continue
            if location == METRICS:
                spark.read.json(location).show(truncate=False)
            else:
                (spark.read.format("hudi").load(location)
                 .select("source", "segment_id", "window_start", "mean_speed_kmh",
                         "target_start", "forecast_speed_kmh", "forecast_level")
                 .orderBy("window_start", ascending=False).show(12, truncate=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
