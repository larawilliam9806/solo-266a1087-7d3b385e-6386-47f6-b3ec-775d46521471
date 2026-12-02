FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    BACKUP_DB_PATH=/data/backups.db

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8000

# One uvicorn worker keeps in-process write traffic simple.  Correctness under
# multiple processes (e.g. the optional compose replica or external backup
# workers sharing the SQLite file) is guaranteed by WAL + busy_timeout,
# BEGIN IMMEDIATE write transactions and the UNIQUE(site_id, local_date) and
# UNIQUE(dispatch_id, record_type) indexes.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
