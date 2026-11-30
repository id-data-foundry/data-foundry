# Self-contained container for running DataFoundry's H2 1.4 -> 2.x offline migration
# without requiring Java to be installed on the host.
FROM eclipse-temurin:25-jre

ARG H2_V1_VERSION=1.4.199
ARG H2_V2_VERSION=2.5.252

ENV H2_V1_VERSION=${H2_V1_VERSION} \
    H2_V2_VERSION=${H2_V2_VERSION}

# Ensure curl and CA certificates are available for downloading H2 JARs
RUN if ! command -v curl >/dev/null 2>&1; then \
      apt-get update && \
      apt-get install -y --no-install-recommends curl ca-certificates && \
      rm -rf /var/lib/apt/lists/*; \
    fi

WORKDIR /opt/h2-migration

COPY migrate_h2.sh /opt/h2-migration/migrate_h2.sh

# Pre-cache both H2 JARs inside the image so migrations work offline
RUN chmod +x /opt/h2-migration/migrate_h2.sh && \
    mkdir -p /opt/h2-migration/.h2-migration-jars && \
    curl -fsSL -o "/opt/h2-migration/.h2-migration-jars/h2-${H2_V1_VERSION}.jar" \
      "https://repo1.maven.org/maven2/com/h2database/h2/${H2_V1_VERSION}/h2-${H2_V1_VERSION}.jar" && \
    curl -fsSL -o "/opt/h2-migration/.h2-migration-jars/h2-${H2_V2_VERSION}.jar" \
      "https://repo1.maven.org/maven2/com/h2database/h2/${H2_V2_VERSION}/h2-${H2_V2_VERSION}.jar" && \
    chmod -R a+rX /opt/h2-migration

# Default working directory so mounting a host folder to /app/data matches ./data/play
WORKDIR /app

ENTRYPOINT ["/opt/h2-migration/migrate_h2.sh"]
