# flink.Dockerfile - Pipeline 4: ShopStream | Class 4 | ESILV MSc A4
#
# Extends flink:1.20-scala_2.12 with:
#   - Python 3 + PyFlink 1.20.0
#   - Kafka connector JAR (for source)
#   - PostgreSQL JDBC JAR (for JDBC sink)
#   - psycopg2-binary, minio, kafka-python (for Python sinks)
#
# Build: docker compose up -d --build  (first time ~4-5 min)

FROM flink:1.20-scala_2.12

RUN apt-get update -qq && \
    apt-get install -y --no-install-recommends python3 python3-pip curl && \
    ln -sf python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir \
    apache-flink==1.20.0 \
    psycopg2-binary \
    minio \
    kafka-python==2.3.1 \
    python-dotenv

# Kafka connector JAR - must match Flink 1.20 + Kafka 3.x
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.3.0-1.20.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar

# PostgreSQL JDBC JAR - for JDBC sink connector
RUN curl -fsSL -o /opt/flink/lib/postgresql-42.7.5.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.5.jar
