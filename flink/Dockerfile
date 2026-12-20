FROM flink:1.19.1-scala_2.12-java17

# Download the Kafka SQL connector matching Flink 1.19.x
RUN curl -fsSL \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.19/flink-sql-connector-kafka-3.2.0-1.19.jar \
    -o /opt/flink/lib/flink-sql-connector-kafka-3.2.0-1.19.jar
