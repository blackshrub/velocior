# velocior as a container image. From the top folder of the repository:
#
#   docker build -f packaging/Dockerfile -t velocior .
#
# Clients outside of Docker need --advertise, as in compose.yml.
FROM rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a AS build
WORKDIR /build
COPY . .
RUN cargo build --release --locked && mkdir /data

# The program needs glibc. This base has it, and no shell.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /build/target/release/velocior /velocior
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
WORKDIR /data
VOLUME /data
EXPOSE 9092
STOPSIGNAL SIGTERM
ENTRYPOINT ["/velocior"]
CMD ["--data", "/data", "--listen", "0.0.0.0:9092"]
