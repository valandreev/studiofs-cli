# EloqKV is downloaded at build time from the official release; no EloqKV binary
# or source is stored in this repository (upstream is GPLv2/AGPLv3).
#
# Base image pinned to the multi-arch index digest of ubuntu:24.04.
# Fetch stage runs on the builder platform; the runtime stage is pinned to linux/amd64.
FROM --platform=$BUILDPLATFORM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391 AS fetch

ARG ELOQKV_VERSION=1.3.8
ARG ELOQKV_SHA256=5efa93fe78b3701a990eff7b55b85225467edff5146cd9c7414e4271fe74e857

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

# Release tags have no "v" prefix (the tag is 1.3.8). sha256sum -c fails the build on mismatch.
RUN set -eux; \
    curl -fsSL -o /tmp/eloqkv.tar.gz \
      "https://github.com/eloqdata/eloqkv/releases/download/${ELOQKV_VERSION}/eloqkv-${ELOQKV_VERSION}-rocksdb-ubuntu24-amd64.tar.gz"; \
    echo "${ELOQKV_SHA256}  /tmp/eloqkv.tar.gz" | sha256sum -c -; \
    mkdir -p /opt/eloqkv; \
    tar -xzf /tmp/eloqkv.tar.gz -C /opt/eloqkv --strip-components=1; \
    rm -f /tmp/eloqkv.tar.gz

# Runtime stage pinned to linux/amd64 to match the amd64-only EloqKV release tarball.
FROM --platform=linux/amd64 ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391

ARG ELOQKV_VERSION=1.3.8
LABEL org.opencontainers.image.version="${ELOQKV_VERSION}"

# No apt packages at runtime: ldd on bin/eloqkv and bin/host_manager resolves
# every library from the bundled lib/ directory, plus libc/libm from this base.
COPY --from=fetch /opt/eloqkv /opt/eloqkv
COPY eloqkv-entrypoint.sh /usr/local/bin/eloqkv-entrypoint.sh

# Force LF endings in case the file was checked out with CRLF (Windows autocrlf).
RUN sed -i 's/\r$//' /usr/local/bin/eloqkv-entrypoint.sh \
 && chmod 0755 /usr/local/bin/eloqkv-entrypoint.sh \
 && mkdir -p /data /opt/eloqkv/logs \
 && chmod 0755 /data

WORKDIR /opt/eloqkv
VOLUME ["/data"]
EXPOSE 6379

ENTRYPOINT ["/usr/local/bin/eloqkv-entrypoint.sh"]
