from streamlit.testing.v1 import AppTest

app = AppTest.from_file("dashboard/app.py").run(timeout=30)
assert not app.exception, app.exception
assert len(app.tabs) == 3
assert len(app.metric) == 18
assert app.metric[0].value == "120"
app.selectbox[1].select("Atlantic").run(timeout=30)
assert not app.exception
assert 0 < int(app.metric[0].value) < 120
frames = [frame.value for frame in app.dataframe]
costs = next(df for df in frames if "maintenance_per_mile" in df.columns)
ranking = next(df for df in frames if "downtime_rank" in df.columns)
assert len(costs) > 0 and costs["observed_days"].between(1, 30).all()
assert len(ranking) == 20 and ranking["downtime_rank"].is_monotonic_increasing
print("Three tabs, warehouse metrics, group filter and dbt marts passed")
