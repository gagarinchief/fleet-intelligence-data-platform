from pyspark.sql import functions as F


def vehicle_day(clean):
    """One row per fleet vehicle and operating day, including vehicles without trips."""
    # All three sources share a typed projection. Aggregate once instead of
    # shuffling two fact frames and joining them back onto the entire fleet.
    return (
        clean.where("dataset in ('vehicles','maintenance','trips')")
        .groupBy("day", "vehicle_id")
        .agg(
            *[
                F.expr(expr).alias(name)
                for name, expr in {
                    "fleet_group": "max(fleet_group) filter(where dataset='vehicles')",
                    "service_status": "max(service_status) filter(where dataset='vehicles')",
                    "miles": "sum(distance) filter(where dataset='trips')",
                    "gallons": "sum(fuel_consumed) filter(where dataset='trips')",
                    "minutes": "sum(operating_duration) filter(where dataset='trips')",
                    "trips": "count_if(dataset='trips')",
                    "cost": "sum(maintenance_cost) filter(where dataset='maintenance')",
                    "downtime": "sum(downtime_hours) filter(where dataset='maintenance')",
                    "due": "count_if(dataset='maintenance' and maintenance_type='Preventive')",
                    "on_time": "count_if(dataset='maintenance' and maintenance_type='Preventive' and completion_date<=scheduled_date)",
                }.items()
            ]
        )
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
