# Build context is the repository root: docker build -f dashbeam/Dockerfile .
FROM rust:1.91-alpine AS build
RUN apk add --no-cache musl-dev git
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src ./src
RUN cargo build --release --locked && cp target/release/dashbeam-server /dashbeam-server

FROM alpine:3.20
RUN apk add --no-cache jq ca-certificates
COPY --from=build /dashbeam-server /usr/bin/dashbeam-server
COPY dashbeam/run.sh /run.sh
RUN chmod 755 /run.sh
LABEL io.hass.type="addon" \
      io.hass.arch="amd64" \
      org.opencontainers.image.source="https://github.com/Bemno/dashbeam-server" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
CMD ["/run.sh"]
