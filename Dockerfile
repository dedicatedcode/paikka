FROM eclipse-temurin:25-jre

LABEL maintainer="dedicatedcode"
LABEL org.opencontainers.image.source="https://github.com/dedicatedcode/paikka"
LABEL org.opencontainers.image.description="Paikka - a specialized reverse geocoding service designed to provide high-performance location resolution"
LABEL org.opencontainers.image.licenses="MIT"

# Create a non-root user and group
RUN userdel ubuntu
RUN adduser paikka --uid 1000

# add osmium-tool and other needed applications
RUN apt update && DEBIAN_FRONTEND=noninteractive apt-get -yq install osmium-tool wget util-linux
# Set environment variables
ENV SPRING_PROFILES_ACTIVE=docker
ENV APP_HOME=/app
ENV DATA_DIR=/data
ENV STATS_DIR=/stats

# Create application directory
RUN mkdir -p $APP_HOME && \
    chown -R paikka:paikka $APP_HOME

WORKDIR $APP_HOME

# Copy the application jar
COPY --chown=paikka:paikka target/*.jar $APP_HOME/app.jar

COPY scripts/* $APP_HOME/

RUN ln -s $APP_HOME/filter_osm.sh /usr/bin/prepare
RUN ln -s $APP_HOME/filter_history.sh /usr/bin/prepare-history
RUN ln -s $APP_HOME/filter_boundaries.sh /usr/bin/prepare-boundaries
RUN ln -s $APP_HOME/import.sh /usr/bin/import
RUN ln -s $APP_HOME/import-boundaries.sh /usr/bin/import-boundaries

RUN chmod +x /usr/bin/prepare
RUN chmod +x /usr/bin/prepare-history
RUN chmod +x /usr/bin/prepare-boundaries
RUN chmod +x /usr/bin/import
RUN chmod +x /usr/bin/import-boundaries

# Create a script to start the application with configurable UID/GID
RUN cat <<'EOF' > /entrypoint.sh
#!/bin/sh
if [ -n "$APP_UID" ] && [ -n "$APP_GID" ]; then
  echo "Changing paikka user/group to UID:$APP_UID / GID:$APP_GID"
  groupmod -g $APP_GID paikka
  usermod -u $APP_UID paikka
  chown -R paikka:paikka $APP_HOME
fi

mkdir -p $DATA_DIR
chown -R paikka:paikka $DATA_DIR

mkdir -p $STATS_DIR
chown -R paikka:paikka $STATS_DIR

# Optional scratch directory for RocksDB temp data (may live on faster storage)
if [ -n "$SCRATCH_DIR" ]; then
  mkdir -p $SCRATCH_DIR
  chown -R paikka:paikka $SCRATCH_DIR
fi

# Optional regional extract cache directory (when EXTRACTS_ENABLED=true)
if [ "$EXTRACTS_ENABLED" = "true" ]; then
  EXTRACTS_CACHE_DIR="${EXTRACTS_CACHE_DIR:-/extract-cache}"
  mkdir -p "$EXTRACTS_CACHE_DIR"
  chown -R paikka:paikka "$EXTRACTS_CACHE_DIR"
fi

# Switch to data directory
cd $DATA_DIR

# Check if the first argument is a known script
if [ "$1" = "prepare" ]; then
    echo "Running script: $1"
    shift
    exec runuser -u paikka -- prepare "$@"
elif [ "$1" = "prepare-history" ]; then
    echo "Running script: $1"
    shift
    exec runuser -u paikka -- prepare-history "$@"
elif [ "$1" = "prepare-boundaries" ]; then
    echo "Running script: $1"
    shift
    exec runuser -u paikka -- prepare-boundaries "$@"
elif [ "$1" = "import" ]; then
    echo "Running script: $1"
    shift
    exec runuser -u paikka -- import --jar-file "$APP_HOME/app.jar" "$@"
elif [ "$1" = "import-boundaries" ]; then
    echo "Running script: $1"
    shift
    exec runuser -u paikka -- import-boundaries --jar-file "$APP_HOME/app.jar" "$@"
fi

# Default: Execute the Java application
exec runuser -u paikka -- java -XX:-UseBASE64Intrinsics $JAVA_OPTS -jar $APP_HOME/app.jar -Dspring.profiles.active=docker "$@"
EOF

RUN chmod +x /entrypoint.sh
# Expose the application port
EXPOSE 8080

# Add healthcheck
HEALTHCHECK --interval=5s --timeout=3s --start-period=1s --retries=20 \
  CMD wget --no-verbose --tries=1 --spider http://localhost:8080/actuator/health || exit 1

# Run as root initially to allow UID/GID changes
USER root

ENTRYPOINT ["/entrypoint.sh"]
