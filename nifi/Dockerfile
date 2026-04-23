# Pinned NiFi base image.
FROM apache/nifi:1.27.0

USER root

# Install curl (needed by the entrypoint script to fetch the JDBC jar at first run).
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# ClickHouse JDBC driver. Baked at build time so offline container starts work.
# Pinned to 0.4.6 because newer (0.6.x) stopped shipping a proper shaded
# uber-jar under the `-all` classifier; the 0.6.x `-all.jar` is missing
# top-level com.clickhouse.client classes and NiFi's DBCPConnectionPool
# fails with NoClassDefFoundError on enable.
ARG CH_JDBC_VERSION=0.4.6
RUN mkdir -p /opt/nifi/nifi-current/jdbc-drivers \
    && curl -fsSL \
        "https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/${CH_JDBC_VERSION}/clickhouse-jdbc-${CH_JDBC_VERSION}-all.jar" \
        -o /opt/nifi/nifi-current/jdbc-drivers/clickhouse-jdbc.jar \
    && chown -R nifi:nifi /opt/nifi/nifi-current/jdbc-drivers

USER nifi
