from pyspark.sql import functions as F


def vehicle_day(clean):
    """One row per fleet vehicle and operating day, including vehicles without trips."""
    keys = ["day", "vehicle_id"]
    vehicles = clean.filter("dataset='vehicles'").select(*keys, "fleet_group", "service_status")
    trips = (
        clean.filter("dataset='trips'")
        .groupBy(*keys)
        .agg(
            F.sum("distance").alias("miles"),
            F.sum("fuel_consumed").alias("gallons"),
            F.sum("operating_duration").alias("minutes"),
            F.count("*").alias("trips"),
        )
    )
    service = (
        clean.filter("dataset='maintenance'")
        .groupBy(*keys)
        .agg(
            F.sum("maintenance_cost").alias("cost"),
            F.sum("downtime_hours").alias("downtime"),
            F.sum(F.expr("int(maintenance_type='Preventive')")).alias("due"),
            F.sum(
                F.expr("int(maintenance_type='Preventive' AND completion_date<=scheduled_date)")
            ).alias("on_time"),
        )
    )
    return (
        vehicles.join(trips, keys, "left")
        .join(service, keys, "left")
        .fillna(0)
        .withColumn("mpg", F.expr("miles/nullif(gallons,0)"))
    )


def performance(daily):
    return daily.groupBy("day", "fleet_group").agg(
        F.count("*").alias("vehicles"),
        F.avg(F.expr("int(trips>0)")).alias("utilization"),
        F.expr("sum(miles)/nullif(sum(gallons),0)").alias("mpg"),
        F.expr("sum(on_time)/nullif(sum(due),0)").alias("compliance"),
        F.sum("cost").alias("cost"),
        F.avg("downtime").alias("average_downtime"),
    )
