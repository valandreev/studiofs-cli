# Lavik is downloaded at build time from the official release; no Lavik binary
# or source is stored in this repository (see the upstream license in the image).
#
# Base image pinned to the multi-arch index digest of ubuntu:24.04.
# Fetch stage runs on the builder platform; the runtime stage is pinned to linux/amd64.
FROM --platform=$BUILDPLATFORM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391 AS fetch

ARG LAVIK_VERSION=0.3.2
# SHA-256 of lavik-v0.3.2-linux-x86_64-minimal.tar.gz, matching the release's
# .sha256 asset and the GitHub release API digest.
ARG LAVIK_SHA256=1c7d8ffcb1c048199882536465b6f6a5eff2c05787441023de0a4576351f39a0

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

# Release tags carry a "v" prefix (the tag is v0.3.2). sha256sum -c fails the build on mismatch.
RUN set -eux; \
    curl -fsSL -o /tmp/lavik.tar.gz \
      "https://github.com/eloqdata/lavik/releases/download/v${LAVIK_VERSION}/lavik-v${LAVIK_VERSION}-linux-x86_64-minimal.tar.gz"; \
    echo "${LAVIK_SHA256}  /tmp/lavik.tar.gz" | sha256sum -c -; \
    mkdir -p /opt/lavik; \
    tar -xzf /tmp/lavik.tar.gz -C /opt/lavik --strip-components=1; \
    rm -f /tmp/lavik.tar.gz

# Runtime stage pinned to linux/amd64 to match the x86_64-only Lavik release tarball.
FROM --platform=linux/amd64 ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391

ARG LAVIK_VERSION=0.3.2
LABEL org.opencontainers.image.version="${LAVIK_VERSION}"

# No apt packages at runtime: ldd on bin/lavik resolves only libc, libm and the
# dynamic loader, all provided by this base. The minimal build uses kernel TCP
# and io_uring only, so no DPDK/SPDK libraries are needed.
COPY --from=fetch /opt/lavik /opt/lavik
COPY lavik-entrypoint.sh /usr/local/bin/lavik-entrypoint.sh

# Force LF endings in case the file was checked out with CRLF (Windows autocrlf).
RUN sed -i 's/\r$//' /usr/local/bin/lavik-entrypoint.sh \
 && chmod 0755 /usr/local/bin/lavik-entrypoint.sh \
 && mkdir -p /data \
 && chmod 0755 /data

WORKDIR /opt/lavik
VOLUME ["/data"]
EXPOSE 6379

ENTRYPOINT ["/usr/local/bin/lavik-entrypoint.sh"]
