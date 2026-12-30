# Cross-builds Freefall for ARM Linux on an x86_64 machine, about 2 minutes instead
# of a native build on a laptop. The releases only have x86_64 builds.
FROM rust:1-trixie
RUN dpkg --add-architecture arm64 && apt-get update && apt-get install -y --no-install-recommends \
  build-essential crossbuild-essential-arm64 nasm cmake pkg-config clang libclang-dev patch \
  libopus-dev:arm64 libpipewire-0.3-dev:arm64 libwayland-dev:arm64 libxkbcommon-dev:arm64 libxcb1-dev:arm64 \
  libegl-dev:arm64 libgbm-dev:arm64 libdrm-dev:arm64 libgl-dev:arm64 libx11-dev:arm64 libxcursor-dev:arm64 \
  libxi-dev:arm64 libxrandr-dev:arm64 libdbus-1-dev:arm64
RUN rustup target add aarch64-unknown-linux-gnu
ENV CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
  CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc CXX_aarch64_unknown_linux_gnu=aarch64-linux-gnu-g++ \
  PKG_CONFIG_ALLOW_CROSS=1 PKG_CONFIG_LIBDIR=/usr/lib/aarch64-linux-gnu/pkgconfig:/usr/share/pkgconfig \
  BINDGEN_EXTRA_CLANG_ARGS_aarch64_unknown_linux_gnu="--target=aarch64-linux-gnu -I/usr/include/aarch64-linux-gnu" \
  CARGO_HOME=/src/target/arm64/cargo CARGO_TARGET_DIR=/src/target/arm64/target
ENV HOME=/tmp
WORKDIR /src
ENTRYPOINT ["cargo", "build", "--release", "--locked", "--bins", "--target", "aarch64-unknown-linux-gnu"]
