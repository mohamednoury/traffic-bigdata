"""Partie Grafana : pont Hudi (Gold + prévisions) -> PostgreSQL.

Grafana ne lit pas les tables Hudi sur MinIO directement. Ce petit
exporteur tourne dans la même image que le lakehouse (il a donc Spark
et les connecteurs Hudi), lit les résultats de l'équipe toutes les
30 secondes et les écrit dans PostgreSQL, que Grafana sait lire.

Lancement (service `exporter` du docker-compose) :
    python -m lakehouse.export_grafana
"""
import os
import time
from datetime import timezone

import psycopg2
from psycopg2.extras import execute_values

from .forecast import OUTPUT as PREVISIONS
from .storage import GOLD, session

INTERVAL = int(os.getenv("EXPORT_INTERVAL_SECONDS", "30"))

DDL = """
CREATE TABLE IF NOT EXISTS gold_congestion (
    window_start         TIMESTAMPTZ NOT NULL,
    segment_id           TEXT NOT NULL,
    mean_speed_kmh       DOUBLE PRECISION,
    mean_occupancy       DOUBLE PRECISION,
    vehicle_observations BIGINT,
    sensor_count         BIGINT,
    measurement_count    BIGINT,
    congestion_level     TEXT,
    PRIMARY KEY (window_start, segment_id)
);
CREATE TABLE IF NOT EXISTS previsions_5min (
    source             TEXT NOT NULL,
    segment_id         TEXT NOT NULL,
    window_start       TIMESTAMPTZ NOT NULL,
    mean_speed_kmh     DOUBLE PRECISION,
    target_start       TIMESTAMPTZ,
    forecast_speed_kmh DOUBLE PRECISION,
    forecast_level     TEXT,
    PRIMARY KEY (source, segment_id, window_start)
);
"""

UPSERT_GOLD = """
INSERT INTO gold_congestion VALUES %s
ON CONFLICT (window_start, segment_id) DO UPDATE SET
    mean_speed_kmh = EXCLUDED.mean_speed_kmh,
    mean_occupancy = EXCLUDED.mean_occupancy,
    vehicle_observations = EXCLUDED.vehicle_observations,
    sensor_count = EXCLUDED.sensor_count,
    measurement_count = EXCLUDED.measurement_count,
    congestion_level = EXCLUDED.congestion_level
"""

UPSERT_PREVISIONS = """
INSERT INTO previsions_5min VALUES %s
ON CONFLICT (source, segment_id, window_start) DO UPDATE SET
    mean_speed_kmh = EXCLUDED.mean_speed_kmh,
    target_start = EXCLUDED.target_start,
    forecast_speed_kmh = EXCLUDED.forecast_speed_kmh,
    forecast_level = EXCLUDED.forecast_level
"""


def connect():
    return psycopg2.connect(
        host=os.getenv("PGHOST", "postgres"),
        port=os.getenv("PGPORT", "5432"),
        dbname=os.getenv("PGDATABASE", "trafic"),
        user=os.getenv("PGUSER", "trafic"),
        password=os.environ["PGPASSWORD"],
    )


def utc(value):
    """Les timestamps Spark sont en UTC (voir storage.session)."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def exists(spark, path):
    jpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jpath.getFileSystem(spark._jsc.hadoopConfiguration()).exists(jpath)


def recent(spark, path, columns):
    """Dernières 24 h de données, par rapport à la fenêtre la plus récente.

    On ne filtre pas par rapport à l'heure du PC : les données rejouées
    ou simulées peuvent porter des dates différentes.
    """
    df = spark.read.format("hudi").load(path).select(*columns)
    latest = df.agg({"window_start": "max"}).first()[0]
    if latest is None:
        return []
    rows = df.filter(
        "window_start >= timestampadd(HOUR, -24, "
        f"timestamp '{latest:%Y-%m-%d %H:%M:%S}')"
    ).collect()
    return [tuple(utc(v) if hasattr(v, "tzinfo") else v for v in row)
            for row in rows]


def export_once(spark, conn):
    gold = recent(spark, GOLD, [
        "window_start", "segment_id", "mean_speed_kmh", "mean_occupancy",
        "vehicle_observations", "sensor_count", "measurement_count",
        "congestion_level",
    ])
    previsions = []
    if exists(spark, PREVISIONS):
        previsions = recent(spark, PREVISIONS, [
            "source", "segment_id", "window_start", "mean_speed_kmh",
            "target_start", "forecast_speed_kmh", "forecast_level",
        ])
    with conn.cursor() as cur:
        cur.execute(DDL)
        if gold:
            execute_values(cur, UPSERT_GOLD, gold)
        if previsions:
            execute_values(cur, UPSERT_PREVISIONS, previsions)
    conn.commit()
    print(f"Export Grafana : {len(gold)} lignes Gold, "
          f"{len(previsions)} prévisions", flush=True)


def main():
    spark = session()
    conn = None
    try:
        while True:
            try:
                if conn is None or conn.closed:
                    conn = connect()
                export_once(spark, conn)
            except Exception as error:  # on réessaie au prochain cycle
                print(f"Export Grafana en attente : {error}", flush=True)
                if conn is not None and not conn.closed:
                    conn.rollback()
            time.sleep(INTERVAL)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
