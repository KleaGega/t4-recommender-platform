# One image for every T4-A process: batch jobs, streaming jobs, simulators, tests, benchmarks.
FROM eclipse-temurin:17.0.13_11-jre-jammy AS jre

FROM python:3.11-slim-bookworm

# Java 17 for Spark, copied from the official Temurin image (no apt mirror needed)
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace \
    SPARK_IVY=/opt/ivy \
    PYSPARK_PYTHON=python

# vendor/ may hold pre-downloaded wheels / sdists (slow or unreliable networks); pip falls
# back to PyPI for anything that is not there.
COPY requirements.txt /tmp/requirements.txt
COPY vendor/ /tmp/vendor/
RUN if ls /tmp/vendor/*.whl >/dev/null 2>&1; then \
      pip install --no-cache-dir --no-index --find-links /tmp/vendor -r /tmp/requirements.txt; \
    else \
      pip install --no-cache-dir --retries 10 --timeout 120 -r /tmp/requirements.txt; \
    fi \
 && rm -rf /tmp/vendor

# Pre-fetch the Delta and Kafka connector jars so that containers start offline and fast.
COPY t4a/spark.py /tmp/prefetch/t4a/spark.py
RUN cd /tmp/prefetch && touch t4a/__init__.py \
 && python -c "from t4a.spark import get_spark; get_spark('prefetch').stop()" \
 && rm -rf /tmp/prefetch

WORKDIR /workspace
