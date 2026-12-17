"""Partie 3 : vitesse moyenne et prévision par source et tronçon."""
from pyspark.sql import functions as F, Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from .storage import ROOT, upsert

OUTPUT = ROOT + "/gold/previsions_5min"
MODEL = ROOT + "/models/vitesse_5min"
METRICS = ROOT + "/metrics/vitesse_5min"
CUTOFF = "2012-03-12 00:00:00"
TEST_START = "2012-03-15 00:00:00"
VERSION = "gbt-delta-metr-la-20120311-v1"
KEY = ["source", "segment_id", "window_start"]


def windows(rows):
    return (rows.groupBy("source", "segment_id", F.window("event_time", "5 minutes").alias("w"))
            .agg(F.avg("speed_kmh").alias("mean_speed_kmh"),
                 F.count("*").alias("measurement_count"),
                 F.max("event_time").alias("last_event_time"))
            .select("source", "segment_id", F.col("w.start").alias("window_start"),
                    F.col("w.end").alias("window_end"), "mean_speed_kmh",
                    "measurement_count", "last_event_time"))


def features(df):
    minute = F.hour("window_start") * 60 + F.minute("window_start")
    angle = minute * (6.283185307179586 / 1440)
    return (df.withColumn("time_sin", F.sin(angle))
            .withColumn("time_cos", F.cos(angle))
            .withColumn("weekend", F.dayofweek("window_start").isin(1, 7).cast("double")))


def examples(history):
    order = Window.partitionBy("segment_id").orderBy("window_start")
    return (features(history)
            .withColumn("target_start", F.lead("window_start").over(order))
            .withColumn("label", F.lead("mean_speed_kmh").over(order))
            .where("target_start = window_start + INTERVAL 5 MINUTES AND label IS NOT NULL"))


def projected_speed():
    return F.greatest(F.lit(0.0), F.least(F.lit(300.0), F.col("mean_speed_kmh") + F.col("delta")))


def fit(history):
    pairs = examples(history).cache()
    try:
        train = pairs.where(F.col("target_start") < F.lit(CUTOFF).cast("timestamp"))
        test = pairs.where(F.col("window_start") >= F.lit(TEST_START).cast("timestamp"))
        size = train.count()
        if size < 100 or test.isEmpty():
            raise ValueError("Historique insuffisant pour la séparation chronologique.")
        assembler = VectorAssembler(inputCols=["mean_speed_kmh", "time_sin", "time_cos", "weekend"],
                                    outputCol="features")
        forest = GBTRegressor(maxIter=14, maxDepth=5, lossType="absolute",
                              labelCol="change", predictionCol="delta", seed=6)
        model = Pipeline(stages=[assembler, forest]).fit(train.withColumn("change", F.col("label") - F.col("mean_speed_kmh")))
        error = projected_speed() - F.col("label")
        baseline = F.col("mean_speed_kmh") - F.col("label")
        scores = model.transform(test).agg(
            F.count("*").alias("n_test"), F.avg(F.abs(error)).alias("mae_kmh"),
            F.sqrt(F.avg(error * error)).alias("rmse_kmh"),
            F.avg(F.abs(baseline)).alias("baseline_mae_kmh"),
            F.sqrt(F.avg(baseline * baseline)).alias("baseline_rmse_kmh")).first().asDict()
        return model, dict(scores, n_train=size, cutoff=CUTOFF, test_start=TEST_START, version=VERSION)
    finally:
        pairs.unpersist()


def train(spark):
    history = (spark.read.option("header", True)
               .schema("segment_id string, window_start timestamp, mean_speed_kmh double")
               .csv("data/ml_history.csv"))
    model, report = fit(history)
    model.write().overwrite().save(MODEL)
    spark.createDataFrame([report]).coalesce(1).write.mode("overwrite").json(METRICS)
    print("Validation MLlib :", report, flush=True)
    return model


def predict(aggregates, model, batch_id):
    df = model.transform(features(aggregates))
    speed = projected_speed()
    return (df.withColumn("target_start", F.col("window_end"))
            .withColumn("target_end", F.expr("window_end + INTERVAL 5 MINUTES"))
            .withColumn("forecast_level", F.when(speed >= 55, "FLUIDE")
                        .when(speed >= 30, "MODERE").otherwise("CONGESTIONNE"))
            .withColumn("forecast_speed_kmh", F.round(speed, 2))
            .withColumn("mean_speed_kmh", F.round("mean_speed_kmh", 2))
            .withColumn("model_version", F.lit(VERSION))
            .withColumn("in_training_period", F.col("window_start") < F.lit(CUTOFF).cast("timestamp"))
            .withColumn("day_utc", F.date_format("window_start", "yyyy-MM-dd"))
            .withColumn("record_id", F.sha2(F.to_json(F.struct(*KEY)), 256))
            .withColumn("batch_id", F.lit(batch_id).cast("long"))
            .drop("features", "time_sin", "time_cos", "weekend", "delta"))


def affected_windows(snapshot, changed):
    # Un micro-lot ne couvre pas forcément une fenêtre entière. Silver contient
    # les mesures précédentes et leurs corrections, déjà dédoublonnées.
    touched = (changed.select("source", "segment_id",
               F.window("event_time", "5 minutes").start.alias("window_start")).distinct())
    rows = (snapshot.withColumn("window_start", F.window("event_time", "5 minutes").start)
            .join(F.broadcast(touched), KEY, "left_semi"))
    return windows(rows)


def publish(snapshot, changed, model, batch_id):
    forecasts = predict(affected_windows(snapshot, changed), model, batch_id)
    upsert(forecasts, OUTPUT, "previsions_5min", "day_utc")
    print(f"Lot {batch_id} : prévisions à +5 min dans {OUTPUT}", flush=True)


def load_or_train(spark):
    from pyspark.ml import PipelineModel
    path = spark._jvm.org.apache.hadoop.fs.Path(METRICS + "/_SUCCESS")
    if path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path):
        version = spark.read.json(METRICS).select("version").first()[0]
        if version == VERSION:
            return PipelineModel.load(MODEL)
    return train(spark)


if __name__ == "__main__":
    from .storage import session
    spark = session()
    try:
        train(spark)
    finally:
        spark.stop()
