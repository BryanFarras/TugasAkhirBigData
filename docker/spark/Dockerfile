# Spark 4.2.0 dengan konektor Kafka dan klien HBase (happybase) sudah terpasang.
FROM apache/spark:4.2.0-python3

USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir happybase==1.3.0

# Konektor diunduh saat build supaya demo tidak bergantung pada internet.
RUN echo 'pass' > /tmp/resolve.py \
 && /opt/spark/bin/spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
      --conf spark.jars.ivy=/tmp/ivy /tmp/resolve.py \
 && cp -n /tmp/ivy/jars/*.jar /opt/spark/jars/ \
 && rm -rf /tmp/ivy /tmp/resolve.py

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
ENV HOME=/tmp PATH=/opt/spark/bin:$PATH PYTHONPATH=/app
WORKDIR /app
