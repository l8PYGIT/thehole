FROM golang:1.27-bookworm AS reality
WORKDIR /src
COPY packaging/reality/ packaging/reality/
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build bash packaging/reality/build.sh

FROM rust:1.99.1-bookworm AS builder
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
ENV CARGO_BUILD_JOBS=2 CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=8
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/usr/local/cargo/git --mount=type=cache,target=/src/target cargo build --locked --release -p zurvan-cli && cp target/release/zurvan /zurvan

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* && install -d -o 10001 -g 10001 -m 700 /data
COPY --from=builder /zurvan /usr/local/bin/zurvan
COPY --from=reality /src/target/release/thehole-reality /usr/local/bin/thehole-reality
COPY --from=reality /src/target/release/REALITY-NOTICES /usr/share/doc/thehole/
COPY --chmod=755 packaging/stack.sh /usr/local/bin/stack
WORKDIR /data
USER 10001:10001
CMD ["/usr/local/bin/stack"]
