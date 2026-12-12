from pyspark.sql import functions as F

from src.batch.gold import performance, vehicle_day
from src.lake import exists, read, replace
from src.warehouse.load import publish


def materialize(clean, start, end, inject=False):
    spark = clean.sparkSession
    replace(clean, "silver/batch", start, end)
    silver = (
        read(spark, "silver/batch").where((F.col("day") >= start) & (F.col("day") < end)).cache()
    )
    try:
        daily = vehicle_day(silver)
        replace(daily, "gold/vehicle_day", start, end)
        daily = read(spark, "gold/vehicle_day").where(
            (F.col("day") >= start) & (F.col("day") < end)
        )
        replace(performance(daily), "gold/fleet_group", start, end)
        groups = [
            tuple(row)
            for row in silver.where("dataset='groups'")
            .select("fleet_group", "region")
            .distinct()
            .collect()
        ]
        frames = {
            "vehicle_snapshot": silver.where("dataset='vehicles'"),
            "fact_trip": silver.where("dataset='trips'"),
            "fact_maintenance": silver.where("dataset='maintenance'"),
            "fact_vehicle_day": daily,
        }
        if exists(spark, "silver/events"):
            events = read(spark, "silver/events").where(
                (F.col("day") >= start) & (F.col("day") < end)
            )
            diagnostics = events.where("dataset='diagnostics'")
            telemetry = (
                events.where("dataset='telemetry'")
                .groupBy("day", "vehicle_id")
                .agg(
                    F.count("*").alias("samples"),
                    F.avg("speed").alias("mean_speed"),
                    F.max("engine_temperature").alias("peak_temperature"),
                    F.sum(F.expr("int(age_seconds>600)")).alias("late"),
                )
            )
            replace(telemetry, "gold/telemetry", start, end)
            replace(
                diagnostics.groupBy("day", "severity", "diagnostic_code").count(),
                "gold/diagnostics",
                start,
                end,
            )
            frames.update(fact_vehicle_telemetry_daily=telemetry, fact_diagnostic_event=diagnostics)
        return publish(frames, groups, start, end, inject)
    finally:
        silver.unpersist()
