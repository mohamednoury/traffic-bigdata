
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F
from lakehouse.storage import GOLD, session


def build_report(report_date):

    spark = session()

    try:
        data = (
            spark.read.format("hudi")
            .load(GOLD)
            .filter(F.col("day_utc") == report_date)
        )

        total = data.count()

        if total == 0:
            raise ValueError(
                f"No Gold data for {report_date}"
            )

        valid = data.filter(
            F.col("segment_id").isNotNull()
            & F.col("mean_speed_kmh").between(0, 300)
            & (F.col("vehicle_observations") >= 0)
            & (F.col("measurement_count") > 0)
            & F.col("mean_occupancy").between(0, 1)
        ).cache()

        count = valid.count()

        if count == 0:
            raise ValueError("No valid Gold records")

        summary = valid.agg(
            F.sum("vehicle_observations").alias(
                "total_vehicles"
            ),
            F.sum("measurement_count").alias(
                "total_measurements"
            ),
            (
                F.sum(
                    F.col("mean_speed_kmh")
                    * F.col("measurement_count")
                )
                / F.sum("measurement_count")
            ).alias("average_speed"),
            F.avg("mean_occupancy").alias(
                "average_occupancy"
            )
        ).first().asDict()

        roads = valid.groupBy("segment_id").agg(
            (
                F.sum(
                    F.col("mean_speed_kmh")
                    * F.col("measurement_count")
                )
                / F.sum("measurement_count")
            ).alias("average_speed"),

            F.sum("vehicle_observations").alias(
                "vehicle_count"
            ),

            F.count("*").alias("total_windows")
        )

        roads = roads.withColumn(
            "congestion_level",
            F.when(
                F.col("average_speed") >= 55, "FLUIDE"
            ).when(
                F.col("average_speed") >= 30, "MODERE"
            ).otherwise("CONGESTIONNE")
        )

        statistics = [
            row.asDict()
            for row in roads.orderBy("segment_id").collect()
        ]

        report = {
            "report_date": report_date,
            "data_source": "hudi_gold",
            "total_records": total,
            "valid_records": count,
            "invalid_records": total - count,
            "data_quality": round(count / total * 100, 2),
            "average_speed": round(
                summary["average_speed"], 2
            ),
            "average_occupancy": round(
                summary["average_occupancy"], 4
            ),
            "total_vehicles": summary["total_vehicles"],
            "total_measurements": summary["total_measurements"],
            "congested_roads": sum(
                row["congestion_level"] == "CONGESTIONNE"
                for row in statistics
            ),
            "road_statistics": statistics
        }

        valid.unpersist()

        return report

    finally:
        spark.stop()


if __name__ == "__main__":

    report_date = sys.argv[1]
    output = Path(sys.argv[2])

    report = build_report(report_date)

    output.parent.mkdir(parents=True, exist_ok=True)

    output.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print(f"Gold report generated: {output}")
