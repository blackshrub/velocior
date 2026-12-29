# Compiles velocior for x86-64 and ARM64, and packs the release archives and the container image. packaging/build.sh runs it.
#
# The same commit has to give the same bytes next year as well. So the image is fixed, and the packages are those of the day on
# which the image was made. Another image changes the programs.
FROM --platform=linux/amd64 rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a AS tools-amd64
SHELL ["bash", "-euo", "pipefail", "-c"]
RUN sed -Ei '/^URIs:/d; s/^# (http)/URIs: \1/' /etc/apt/sources.list.d/debian.sources
RUN apt-get -o Acquire::Check-Valid-Until=false -o Acquire::Retries=5 -o Acquire::http::Timeout=30 update \
 && apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 install -y --no-install-recommends \
      gcc-aarch64-linux-gnu libc6-dev-arm64-cross python3
RUN rustup target add aarch64-unknown-linux-gnu

FROM tools-amd64 AS build
# The folder of the source and of the registry. It must not show in the programs: packaging/build.sh --check uses two of them.
ARG TOP=/build
# The date of the commit. The C compiler takes it for __DATE__ and __TIME__.
ARG SOURCE_DATE_EPOCH
WORKDIR $TOP/source
COPY . .
ENV CARGO_HOME=$TOP/cargo \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    RUSTFLAGS="--remap-path-prefix=$TOP=/velocior -Clink-arg=-Wl,--build-id=none"
RUN cargo build --release --locked --bin velocior --target x86_64-unknown-linux-gnu
RUN cargo build --release --locked --bin velocior --target aarch64-unknown-linux-gnu
RUN <<'END'
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml)
mkdir /out /data
for arch in amd64:x86_64 arm64:aarch64; do
  name=velocior-$version-linux-${arch%:*}
  install -D -t "/pack/$name" "target/${arch#*:}-unknown-linux-gnu/release/velocior"
  install -m 644 -t "/pack/$name" LICENSE NOTICE packaging/velocior.service
  install -D -m 644 -t "/pack/$name/protocol" protocol/LICENSE
  install -D -m 644 -t "/pack/$name/LICENSES" LICENSES/GPL-3.0.txt
  tar -C /pack --sort=name --mtime="@$SOURCE_DATE_EPOCH" --owner=0 --group=0 --numeric-owner -c "$name" | gzip -n9 > "/out/$name.tar.gz"
done
cargo metadata --locked --format-version 1 --filter-platform x86_64-unknown-linux-gnu --filter-platform aarch64-unknown-linux-gnu \
  | packaging/components.py > "/out/velocior-$version-components.json"
cd /out
sha256sum -- * > /tmp/sums
mv /tmp/sums SHA256SUMS
END

# The container image, with the program of the archive. The rest is as in packaging/Dockerfile.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS image
ARG TARGETARCH
COPY --from=build /pack/velocior-*-linux-$TARGETARCH/velocior /velocior
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
WORKDIR /data
VOLUME /data
EXPOSE 9092
STOPSIGNAL SIGTERM
ENTRYPOINT ["/velocior"]
CMD ["--data", "/data", "--listen", "0.0.0.0:9092"]

# The last stage is the default.
FROM scratch AS archives
COPY --from=build /out /
