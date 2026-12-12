FROM python:3.11.11-slim-bookworm
WORKDIR /app
ENV PYTHONPATH=/app
COPY dashboard/requirements.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt
CMD ["streamlit","run","dashboard/app.py","--server.address=0.0.0.0","--browser.gatherUsageStats=false"]
