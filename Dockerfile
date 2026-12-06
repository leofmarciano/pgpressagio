# Gate (all roles), Relay, Edge and bench binaries (Linux). Used by deploy/dev/compose.yml.
#   docker build -t pressagio:dev .
FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends clang libclang-dev && rm -rf /var/lib/apt/lists/*
# .cargo/config.toml points LIBCLANG_PATH at Homebrew (macOS dev); the environment wins.
ENV LIBCLANG_PATH=/usr/lib/llvm-14/lib
WORKDIR /src
COPY . .
RUN cargo build --release -p pressagio-gate -p pressagio-relay -p pressagio-edge -p pressagio-bench && \
    mkdir -p /out && cp target/release/pressagio-gate target/release/pressagio-relay target/release/pressagio-edge target/release/pressagio-bench /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates postgresql-client && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY sql /opt/pressagio/sql
COPY LICENSE NOTICE /usr/share/doc/pressagio/
