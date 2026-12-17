"""Affiche les dernières fenêtres Gold en lisant le snapshot Hudi."""
from .storage import GOLD, session


def main():
    spark = session()
    try:
        spark.read.format("hudi").load(GOLD).createOrReplaceTempView("congestion")
        spark.sql("""
            SELECT window_start, segment_id, sensor_count, measurement_count,
                   mean_speed_kmh, congestion_level
            FROM congestion
            ORDER BY window_start DESC, segment_id
            LIMIT 12
        """).show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
