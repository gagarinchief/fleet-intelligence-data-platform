from dashboard.kpi import fleet_metrics, fmt


def test_totals_are_weighted():
    r = dict(
        vehicles=2,
        active=2,
        active_days=3,
        days=4,
        miles=144,
        gallons=12,
        on_time=2,
        due=4,
        downtime=8,
    )
    metrics = fleet_metrics(r)
    assert [fmt(*v) for v in metrics.values()] == ["2", "2", "75.0%", "12.0 mpg", "50.0%", "2.00 h"]
    r.update(due=0, gallons=0)
    assert fmt(*fleet_metrics(r)["PM compliance"]) == "—"
    assert fmt(*fleet_metrics(r)["Fuel economy"]) == "—"
