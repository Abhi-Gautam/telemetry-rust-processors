FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release -p processor
FROM debian:bookworm-slim
COPY --from=build /src/target/release/processor /usr/local/bin/processor
ENTRYPOINT ["processor"]
