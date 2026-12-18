FROM rust:1.88-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock README.md ./
COPY src ./src
COPY experiments ./experiments
COPY tests ./tests
RUN cargo build --release --locked --bin aleks-torrserver-rs

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd --system --uid 10001 --create-home aleks && mkdir /data && chown 10001:10001 /data
COPY --from=build /src/target/release/aleks-torrserver-rs /usr/local/bin/aleks-torrserver-rs
USER 10001:10001
ENV TORRSERVER_RS_DATA=/data TORRSERVER_RS_BIND=0.0.0.0:8090
VOLUME ["/data"]
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/aleks-torrserver-rs"]
