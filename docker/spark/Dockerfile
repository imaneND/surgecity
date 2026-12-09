# Image Spark commune : master, worker, client (jobs batch/ML) et speed layer. 
FROM python:3.11-slim-bookworm 
  
RUN apt-get update \ 
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl tini \ 
 && rm -rf /var/lib/apt/lists/* 
  
COPY requirements/ /tmp/requirements/ 
RUN pip install --no-cache-dir -r /tmp/requirements/spark.txt 
  
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \ 
    PYTHONPATH=/opt/surgecity/src:/opt/surgecity \ 
    PYTHONUNBUFFERED=1 
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}" 
  
RUN mkdir -p /opt/ivy && chmod 777 /opt/ivy 
WORKDIR /opt/surgecity 
ENTRYPOINT ["tini", "--"] 
CMD ["sleep", "infinity"]