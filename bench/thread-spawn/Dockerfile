FROM ubuntu:24.04

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        coreutils \
        libgcc-s1 \
        libstdc++6 \
        util-linux \
    && rm -rf /var/lib/apt/lists/*

COPY scripts/container-entrypoint.sh /usr/local/bin/thread-spawn-container-entrypoint
RUN chmod +x /usr/local/bin/thread-spawn-container-entrypoint

ENTRYPOINT ["/usr/local/bin/thread-spawn-container-entrypoint"]
