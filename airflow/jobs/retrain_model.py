
import json
import math
import sys
from pathlib import Path

from lakehouse.storage import session
from lakehouse.forecast import fit


def retrain(history_path, output_directory):

    spark = session()
    output = Path(output_directory)
    output.mkdir(parents=True, exist_ok=True)

    try:
        history = (
            spark.read.option("header", True)
            .schema(
                "segment_id string, "
                "window_start timestamp, "
                "mean_speed_kmh double"
            )
            .csv(history_path)
        )

        history = history.filter(
            F_valid(history)
        ).dropDuplicates(
            ["segment_id", "window_start"]
        )

        if history.count() < 100:
            raise ValueError(
                "Insufficient training history"
            )

        model, metrics = fit(history)

        for metric in ("mae_kmh", "rmse_kmh"):
            value = float(metrics[metric])

            if not math.isfinite(value) or value < 0:
                raise ValueError(
                    f"Invalid metric: {metric}"
                )

        model_path = output / "spark_model"

        model.write().overwrite().save(
            model_path.resolve().as_uri()
        )

        metrics["model_path"] = str(model_path)
        metrics["training_source"] = history_path

        metrics["beats_baseline"] = (
            metrics["mae_kmh"]
            <= metrics["baseline_mae_kmh"]
        )

        metrics["status"] = "candidate"

        (output / "metrics.json").write_text(
            json.dumps(metrics, indent=4),
            encoding="utf-8"
        )

        print(json.dumps(metrics, indent=4))

    finally:
        spark.stop()


def F_valid(history):
    from pyspark.sql import functions as F

    return (
        F.col("segment_id").isNotNull()
        & F.col("window_start").isNotNull()
        & F.col("mean_speed_kmh").between(0, 300)
    )


if __name__ == "__main__":
    retrain(sys.argv[1], sys.argv[2])
