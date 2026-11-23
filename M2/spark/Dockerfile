# Spark 4.2.1 as a Spark Connect server, with every jar M2 needs baked in at fixed versions,
# so nothing is downloaded when the server starts.
#   - The Kafka connector (the same four jars as Lab 7): Spark reads Kafka topics (T15).
#   - The PostgreSQL JDBC driver: Spark saves each analysis as a PostgreSQL table (T18, T19).
FROM apache/spark:4.2.1-python3
USER root
ARG M=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && \
    wget -nv --timeout=30 --tries=3 $M/org/apache/spark/spark-sql-kafka-0-10_2.13/4.2.1/spark-sql-kafka-0-10_2.13-4.2.1.jar && \
    wget -nv --timeout=30 --tries=3 $M/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.2.1/spark-token-provider-kafka-0-10_2.13-4.2.1.jar && \
    wget -nv --timeout=30 --tries=3 $M/org/apache/kafka/kafka-clients/3.9.2/kafka-clients-3.9.2.jar && \
    wget -nv --timeout=30 --tries=3 $M/org/apache/commons/commons-pool2/2.13.1/commons-pool2-2.13.1.jar && \
    wget -nv --timeout=30 --tries=3 $M/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
USER spark
