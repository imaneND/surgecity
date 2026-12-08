# Téléchargement des données + simulateur de flux (replay)
FROM python:3.11-slim-bookworm
COPY requirements/ /tmp/requirements/
RUN pip install --no-cache-dir -r /tmp/requirements/ingestion.txt
WORKDIR /opt/surgecity
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "ingestion/replay_producer.py"]
