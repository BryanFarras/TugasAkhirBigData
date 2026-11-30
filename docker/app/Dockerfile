# Image bersama untuk API dan dashboard. Kode tidak disalin: repo di-mount ke /app.
FROM python:3.12-slim

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

ENV PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1
USER nobody
ENV HOME=/tmp
WORKDIR /app
