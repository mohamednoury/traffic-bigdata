"""Règles métier du projet ISSE-06. Toutes les dates sont en UTC."""
from pyspark.sql import Window, functions as F

SCHEMA = """
    timestamp STRING, source STRING, sensor_id STRING, segment_id STRING,
    speed_kmh DOUBLE, vehicle_count INT, occupancy DOUBLE, congestion_level STRING,
    _corrupt_record STRING
"""


def decode(raw):
    # Le JSON original reste intact dans Bronze, même en cas d'erreur.
    rows = (raw.select("partition", "offset", "value",
                       F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
            .select("partition", "offset", "value", "m.*")
            .withColumn("event_time", F.expr("try_cast(timestamp as timestamp)")))
    for field in ("sensor_id", "segment_id", "source"):
        rows = rows.withColumn(field, F.trim(field))
    error = (F.when(F.col("_corrupt_record").isNotNull(), "JSON ou type invalide")
             .when(F.col("event_time").isNull(), "Date invalide")
             .when(~F.coalesce("sensor_id", F.lit("")).rlike("^[a-zA-Z0-9_.:-]+$"), "Capteur invalide")
             .when(F.coalesce("segment_id", F.lit("")) == "", "Tronçon absent")
             .when(~F.coalesce("speed_kmh", F.lit(-1)).between(0, 300), "Vitesse invalide")
             .when(F.col("vehicle_count").isNotNull() & (F.col("vehicle_count") < 0), "Comptage invalide")
             .when(F.col("occupancy").isNotNull() & ~F.col("occupancy").between(0, 1), "Occupation invalide"))
    return rows.withColumn("error", error)


def silver_rows(decoded, batch_id):
    # Le producteur utilise le capteur comme clé Kafka. En cas de correction
    # du même instant, l'offset le plus élevé de sa partition l'emporte.
    order = Window.partitionBy("sensor_id", "event_time").orderBy(
        F.desc("offset"), F.desc("partition"))
    return (decoded.where("error IS NULL")
            .withColumn("rank", F.row_number().over(order)).where("rank = 1")
            .select("sensor_id", "segment_id", "event_time", "source", "speed_kmh",
                    "vehicle_count", "occupancy", "partition", "offset")
            .withColumn("record_id", F.concat_ws("|", "sensor_id", F.unix_micros("event_time")))
            .withColumn("batch_id", F.lit(batch_id).cast("long")))


def gold_rows(measures, batch_id):
    # Une moyenne par minute sur toutes les observations du tronçon.
    # Les seuils viennent du générateur. On classe avant l'arrondi.
    return (measures.groupBy("segment_id", F.window("event_time", "1 minute").alias("w"))
            .agg(F.avg("speed_kmh").alias("mean_speed_kmh"),
                 F.avg("occupancy").alias("mean_occupancy"),
                 F.sum("vehicle_count").alias("vehicle_observations"),
                 F.countDistinct("sensor_id").alias("sensor_count"),
                 F.count("*").alias("measurement_count"))
            .select("*", F.col("w.start").alias("window_start"),
                    F.col("w.end").alias("window_end")).drop("w")
            .withColumn("congestion_level",
                        F.when(F.col("mean_speed_kmh") >= 55, "FLUIDE")
                        .when(F.col("mean_speed_kmh") >= 30, "MODERE")
                        .otherwise("CONGESTIONNE"))
            .withColumn("mean_speed_kmh", F.round("mean_speed_kmh", 2))
            .withColumn("day_utc", F.date_format("window_start", "yyyy-MM-dd"))
            .withColumn("record_id", F.concat_ws("|", "segment_id", F.unix_micros("window_start")))
            .withColumn("batch_id", F.lit(batch_id).cast("long")))
