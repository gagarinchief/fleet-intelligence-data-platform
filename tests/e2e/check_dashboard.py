from streamlit.testing.v1 import AppTest

app = AppTest.from_file("dashboard/app.py").run(timeout=30)
assert not app.exception, app.exception
assert len(app.tabs) == 3
assert len(app.metric) == 18
assert app.metric[0].value == "120"
app.selectbox[1].select("Atlantic").run(timeout=30)
assert not app.exception
assert 0 < int(app.metric[0].value) < 120
print("Three tabs, warehouse metrics, fleet group filter passed")
