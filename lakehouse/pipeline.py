"""Consommation continue du topic trafic, avec reprise sur checkpoint."""
import os
from pyspark.sql import functions as F
from .storage import ROOT, SILVER, GOLD, session, upsert
from .transform import decode, silver_rows, gold_rows


def process(batch, batch_id, model=None):
    spark = batch.sparkSession
    if batch.isEmpty():
        return
    # Un répertoire déterministe par lot. Si Spark rejoue un lot après une
    # panne, il réécrit uniquement ce lot avec les mêmes offsets Kafka.
    bronze = f"{ROOT}/bronze/trafic/batch_id={batch_id}"
    batch.write.mode("overwrite").parquet(bronze)
    decoded = decode(spark.read.parquet(bronze)).cache()
    try:
        invalid = decoded.where("error IS NOT NULL")
        if not invalid.isEmpty():
            invalid.write.mode("overwrite").parquet(f"{ROOT}/rejets/batch_id={batch_id}")
        clean = silver_rows(decoded, batch_id)
        if clean.isEmpty():
            return
        upsert(clean, SILVER, "mesures", "sensor_id")

        # Relire la minute complète depuis Silver évite les doubles comptes
        # et intègre les mesures tardives, même après un redémarrage.
        minutes = clean.select(F.date_trunc("minute", "event_time").alias("minute")).distinct()
        snapshot = spark.read.format("hudi").load(SILVER)
        affected = snapshot.join(F.broadcast(minutes),
                                 F.date_trunc("minute", "event_time") == minutes.minute,
                                 "left_semi")
        upsert(gold_rows(affected, batch_id), GOLD, "congestion", "day_utc")
        if model is not None:
            from .forecast import publish
            publish(snapshot, clean, model, batch_id)
        print(f"Lot {batch_id} enregistré dans Bronze, Silver et Gold.", flush=True)
    finally:
        decoded.unpersist()


def main():
    spark = session()
    model = None
    if os.getenv("ENABLE_FORECAST", "1") == "1":
        from .forecast import load_or_train
        model = load_or_train(spark)
    events = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.getenv("BROKER", "kafka:29092"))
              .option("subscribe", "trafic")
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 10000).load())
    query = (events.writeStream.foreachBatch(lambda df, epoch: process(df, epoch, model))
             .option("checkpointLocation", ROOT + "/checkpoints/trafic")
             .trigger(processingTime="30 seconds").start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
