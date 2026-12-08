# Générateur OLTP (PostgreSQL source du CDC)
FROM python:3.11-slim-bookworm
COPY requirements/ /tmp/requirements/
RUN pip install --no-cache-dir -r /tmp/requirements/generator.txt
WORKDIR /opt/surgecity
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "generator/generate_oltp.py"]
