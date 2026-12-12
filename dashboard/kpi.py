def divide(numerator, denominator, scale=1):
    return float(numerator) * scale / float(denominator) if denominator else None


def fleet_metrics(r):
    return {
        "Total vehicles": (r["vehicles"], ",.0f", ""),
        "Active vehicles": (r["active"], ",.0f", ""),
        "Utilization": (divide(r["active_days"], r["days"], 100), ".1f", "%"),
        "Fuel economy": (divide(r["miles"], r["gallons"]), ".1f", " mpg"),
        "PM compliance": (divide(r["on_time"], r["due"], 100), ".1f", "%"),
        "Avg downtime": (divide(r["downtime"], r["days"]), ".2f", " h"),
    }


def fmt(value, spec=",.0f", unit=""):
    return "—" if value is None or value != value else f"{value:{spec}}{unit}"
