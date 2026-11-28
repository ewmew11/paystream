# One image holds every service binary; Compose picks which one runs.
FROM rust:1.98-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential pkg-config python3 && rm -rf /var/lib/apt/lists/*
WORKDIR /src

# Cache dependency builds: compile against stub sources first.
COPY Cargo.toml Cargo.lock ./
COPY crates/common/Cargo.toml crates/common/
COPY services/payment-api/Cargo.toml services/payment-api/
COPY services/fraud-detector/Cargo.toml services/fraud-detector/
COPY services/ledger-service/Cargo.toml services/ledger-service/
COPY services/payment-query/Cargo.toml services/payment-query/
COPY services/ledger-service/migrations services/ledger-service/migrations
RUN mkdir -p crates/common/src && echo "" > crates/common/src/lib.rs \
 && for s in payment-api fraud-detector ledger-service payment-query; do \
      mkdir -p services/$s/src && echo "fn main() {}" > services/$s/src/main.rs; done \
 && cargo build --release && rm -rf crates/*/src services/*/src target/release/deps/*common* target/release/.fingerprint/common-*

COPY crates crates
COPY services services
RUN touch crates/common/src/lib.rs services/*/src/main.rs && cargo build --release

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* && useradd -r -u 10001 app
COPY --from=build /src/target/release/payment-api \
                  /src/target/release/fraud-detector \
                  /src/target/release/ledger-service \
                  /src/target/release/payment-query /usr/local/bin/
USER app
ENV LOG_FORMAT=json
