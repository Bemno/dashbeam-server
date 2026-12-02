# Build context is the repository root: docker build -f dashbeam/Dockerfile .
# The binary is cross-compiled on the build host (cargo-zigbuild), so an arm64 image
# needs no slow emulated Rust build.
FROM --platform=$BUILDPLATFORM rust:1.91-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip \
 && pip3 install --break-system-packages ziglang cargo-zigbuild
ARG TARGETARCH
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src ./src
RUN case "$TARGETARCH" in amd64) T=x86_64 ;; arm64) T=aarch64 ;; *) exit 1 ;; esac \
 && rustup target add "$T-unknown-linux-musl" \
 && cargo zigbuild --release --locked --target "$T-unknown-linux-musl" \
 && cp "target/$T-unknown-linux-musl/release/dashbeam-server" /dashbeam-server

FROM alpine:3.20
ARG BUILD_ARCH=amd64
RUN apk add --no-cache jq ca-certificates
COPY --from=build /dashbeam-server /usr/bin/dashbeam-server
COPY dashbeam/run.sh /run.sh
RUN chmod 755 /run.sh
LABEL io.hass.type="addon" \
      io.hass.arch="${BUILD_ARCH}" \
      org.opencontainers.image.source="https://github.com/Bemno/dashbeam-server" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
CMD ["/run.sh"]
