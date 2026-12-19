FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
COPY migrations migrations
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN useradd -r conveyor
COPY --from=build /src/target/release/conveyor /src/target/release/conveyorctl /usr/local/bin/
USER conveyor
EXPOSE 8080
ENTRYPOINT ["conveyor"]
