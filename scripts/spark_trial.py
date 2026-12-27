"""One Spark application per topology. Generate deterministic trip facts in the JVM."""

import json
import sys
import time

from src.lake import session


def trial(label, rows, repeats):
    spark = session("fleet-scale-" + label)
    results = {}
    try:
        spark.conf.set("spark.sql.shuffle.partitions", "12")
        fleet = spark.range(10000, numPartitions=3).selectExpr(
            "id as vehicle", "id % 4 as fleet_group"
        )
        trips = spark.range(rows, numPartitions=24).selectExpr(
            "id % 10000 as vehicle", "1 + id % 100 as miles"
        )

        def collect(hint):
            return sorted(
                tuple(r)
                for r in trips.join(fleet.hint(hint), "vehicle")
                .groupBy("fleet_group")
                .agg({"miles": "sum", "vehicle": "count"})
                .selectExpr("fleet_group", "`count(vehicle)`", "`sum(miles)`")
                .collect()
            )

        for name, hint, adaptive in [
            ("merge", "merge", True),
            ("broadcast", "broadcast", True),
            ("merge_fixed", "merge", False),
        ]:
            spark.conf.set("spark.sql.adaptive.enabled", str(adaptive).lower())
            spark.sparkContext.setJobGroup(name, name)
            times = []
            for i in range(repeats + 1):
                started = time.perf_counter()
                totals = collect(hint)
                seconds = time.perf_counter() - started
                if i:
                    times.append(round(seconds, 6))
                else:
                    warm = totals
                if totals != warm:
                    raise ValueError("Unstable aggregation")
            results[name] = {"seconds": times, "groups": totals}
        app = spark.sparkContext.applicationId
        print(
            "FLEET_RESULT=" + json.dumps({"app": app, "version": spark.version, "tests": results})
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    trial(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]))
