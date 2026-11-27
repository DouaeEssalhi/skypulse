# Apache Iceberg REST catalog server, backed by a PostgreSQL JDBC catalog store
# (the stock image only ships SQLite, which keeps catalog state in a local file).
FROM apache/iceberg-rest-fixture:1.10.1
ADD --chown=iceberg:iceberg \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar \
    /usr/lib/iceberg-rest/postgresql.jar
WORKDIR /usr/lib/iceberg-rest
CMD ["java", "-cp", "iceberg-rest-adapter.jar:postgresql.jar", "org.apache.iceberg.rest.RESTCatalogServer"]
