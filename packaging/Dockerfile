# velocior as a container image. From the top folder of the repository:
#
#   docker build -f packaging/Dockerfile -t velocior .
#
# Clients outside of Docker need --advertise, as in compose.yml.
FROM rust:1-slim-bookworm AS build
WORKDIR /build
COPY . .
RUN cargo build --release --locked && mkdir /data

# The program needs glibc. This base has it, and no shell.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /build/target/release/velocior /velocior
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
WORKDIR /data
VOLUME /data
EXPOSE 9092
STOPSIGNAL SIGTERM
ENTRYPOINT ["/velocior"]
CMD ["--data", "/data", "--listen", "0.0.0.0:9092"]
