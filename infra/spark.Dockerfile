FROM apache/spark:3.5.1

USER root
ENV CASS_DRIVER_NO_CYTHON=1
RUN python3 -m pip install --no-cache-dir --index-url https://pypi.org/simple "pip>=24,<25"
RUN pip install --no-cache-dir \
    "PyYAML>=6.0,<7" \
    "numpy==1.24.4" \
    "cassandra-driver>=3.29,<4"
RUN pip install --no-cache-dir --index-url https://pypi.org/simple \
    --only-binary=confluent-kafka "confluent-kafka==2.6.1"
USER spark
