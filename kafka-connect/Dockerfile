# ---- stage 1: resolve the Iceberg sink connector and its dependencies from Maven Central
FROM maven:3.9-eclipse-temurin-17 AS iceberg
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:copy-dependencies -DoutputDirectory=/plugins/iceberg-sink \
        -DexcludeGroupIds=org.apache.kafka,org.slf4j,ch.qos.logback

# ---- stage 2: Debezium PostgreSQL source connector plugin
FROM alpine:3.20 AS debezium
ARG DEBEZIUM_VERSION=3.3.2.Final
RUN mkdir -p /plugins && wget -qO- \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz \
    | tar -xz -C /plugins

# ---- stage 3: Apicurio Registry Avro converter (schema-registry aware Avro serde)
FROM alpine:3.20 AS apicurio
ARG APICURIO_VERSION=3.3.6
RUN mkdir -p /plugins/apicurio-converter && wget -qO- \
    https://repo1.maven.org/maven2/io/apicurio/apicurio-registry-distro-connect-converter/${APICURIO_VERSION}/apicurio-registry-distro-connect-converter-${APICURIO_VERSION}.tar.gz \
    | tar -xz -C /plugins/apicurio-converter

# ---- final: Apache Kafka image running Connect in distributed mode
FROM apache/kafka:4.1.1
COPY --from=iceberg  /plugins /opt/connect-plugins
COPY --from=debezium /plugins /opt/connect-plugins
COPY --from=apicurio /plugins /opt/connect-plugins
COPY entrypoint.sh /entrypoint-connect.sh
USER root
RUN chmod +x /entrypoint-connect.sh
USER appuser
EXPOSE 8083
ENTRYPOINT ["/entrypoint-connect.sh"]
