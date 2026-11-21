FROM apache/spark:3.5.1

USER root
RUN pip install --no-cache-dir \
    "PyYAML>=6.0,<7" \
    "numpy==1.24.4" \
    "cassandra-driver>=3.29,<4"
USER spark
