FROM apache/spark:3.5.1

USER root
RUN pip install --no-cache-dir "PyYAML>=6.0,<7"
USER spark
