# Spark 4.0.2 engine image for the Seismic Pulse job code (PySpark, Track A).
#
# Why this is not just apache/spark: that image ships Python 3.10 and no pandas/pyarrow, while the course asks for
# Python 3.11+. This image keeps the official Spark 4.0.2 distribution and its Java 17 runtime (copied from the pinned
# apache/spark digest) on top of the pinned python:3.12-slim used everywhere else in the project.
# Kafka and Avro data sources are baked in (docker/spark/jars.lock), so jobs never resolve packages at run time.
#
# Build (from the project root, after the jars are in cache/jars):
#   docker build -f docker/spark/Dockerfile -t seismic-spark:4.0.2 .
ARG SPARK_IMAGE=apache/spark@sha256:87e5d6062e955a045b68376bbf97487d5057ecd8f4f896fb0590339981645de3
ARG PYTHON_IMAGE=python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

FROM ${SPARK_IMAGE} AS spark

FROM ${PYTHON_IMAGE}
RUN groupadd -g 185 spark && useradd -u 185 -g 185 -m -d /home/spark -s /bin/bash spark
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
COPY cache/jars/ /opt/spark/jars/
COPY docker/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt && rm /tmp/requirements-spark.txt

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
    PATH=/opt/java/openjdk/bin:/opt/spark/bin:${PATH} \
    LANG=C.UTF-8 \
    TZ=UTC \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
USER spark
WORKDIR /opt/spark/work-dir
