# Container for running the poller as a Cloud Run job (or anywhere Docker runs).
#   docker build -t bikeshare-poller poller/
#   docker run --rm -e EVENTSTREAM_CONN_STR=... -e RUN_MINUTES=60 bikeshare-poller
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY poller.py .
ENV PYTHONUNBUFFERED=1
USER nobody
ENTRYPOINT ["python", "poller.py"]
