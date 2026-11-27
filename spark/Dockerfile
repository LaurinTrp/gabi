FROM apache/spark:3.5.1-python3

USER root

ENV SPARK_HOME=/opt/spark \
    SPARK_JARS_DIR=/opt/spark/jars

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# Kafka source + ClickHouse JDBC (+ AWS jars kept for a future MinIO lake)
RUN cd "${SPARK_JARS_DIR}" \
 && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
 && curl -fsSL -O https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.6.0-patch5/clickhouse-jdbc-0.6.0-patch5-all.jar \
 && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && curl -fsSL -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

COPY jobs/ /opt/gabi/jobs/
COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY entrypoint.sh /opt/gabi/entrypoint.sh
RUN chmod +x /opt/gabi/entrypoint.sh \
 && mkdir -p /lake /checkpoints \
 && chown -R spark:spark /opt/gabi /lake /checkpoints /opt/spark/conf/spark-defaults.conf

USER spark
WORKDIR /opt/gabi
