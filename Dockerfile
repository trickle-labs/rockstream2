FROM rust:1.100.1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc AS build

WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates/ ./crates/
COPY fixtures/ ./fixtures/
RUN cargo build --locked --release --package rock-cli --bin rockstream

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e

# The pinned Rust build image supplies the CA bundle used by reqwest/rustls.
# Keep it in the slim runtime image so Azure client construction and HTTPS work.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
RUN test -s /etc/ssl/certs/ca-certificates.crt \
    && mkdir -p /var/lib/rockstream \
    && chown 10001:10001 /var/lib/rockstream
COPY --from=build --chown=10001:10001 /src/target/release/rockstream /usr/local/bin/rockstream

USER 10001:10001
WORKDIR /var/lib/rockstream
VOLUME ["/var/lib/rockstream"]
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/rockstream", "--data-dir", "/var/lib/rockstream", "--port", "55432"]
