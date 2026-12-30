set shell := ["bash", "-euo", "pipefail", "-c"]

# Format the client, test drivers and package
fmt:
    cargo fmt --all
    alejandra -q flake.nix

fmt-check:
    cargo fmt --all --check
    alejandra --check flake.nix

lint:
    cargo clippy --locked --all-targets -- -D warnings

# Run offline Rust tests, including the simulated input helpers
test:
    cargo test --locked

check: fmt-check lint test

# Cross-check all targets for Windows (x86_64-pc-windows-gnu) from Linux
check-windows:
    nix develop .#windows --command cargo clippy --target x86_64-pc-windows-gnu --locked --all-targets -- -D warnings

# Cross-build release Windows binaries (freefall.exe and freefall-rtc.exe) from Linux
build-windows:
    nix develop .#windows --command cargo build --release --target x86_64-pc-windows-gnu --locked --bin freefall --bin freefall-rtc

# Build the client and both media and input workers
build-native:
    cargo build --release --locked --bins

# Cross-build for ARM Linux with Docker, into target/arm64
build-arm64:
    docker build -t freefall-arm64 packaging/arm64
    docker run --rm --ulimit nofile=65536 --user "$(id -u):$(id -g)" -v "$PWD:/src" freefall-arm64

# Build for ARM Linux and install it on a host over ssh, as ~/.local/opt/freefall
install-arm64 host: build-arm64
    #!/usr/bin/env bash
    set -euo pipefail
    build="freefall-builds/$(git describe --always --dirty)-$(date +%s)"
    ssh {{host}} "mkdir -p ~/.local/opt/$build"
    scp -q target/arm64/target/aarch64-unknown-linux-gnu/release/{freefall,freefall-rtc,freefall-wayland} "{{host}}:.local/opt/$build/"
    ssh {{host}} "set -e; cd ~/.local/opt; $build/freefall --version
      if [ -L freefall ]; then ln -sfn \"\$(readlink freefall)\" freefall.old; fi
      ln -sfn $build freefall"

# Return a host to the build before the last install-arm64
rollback-arm64 host:
    ssh {{host}} 'cd ~/.local/opt && old="$(readlink freefall.old)" && ln -sfn "$old" freefall && freefall/freefall --version'

# Verify apps, typing and ink on a private Wayland display, without signaling
test-headless *args: build-native
    cargo build --release --locked --example replay --example headless
    nix develop .#headless --command target/release/examples/headless {{args}}

# Exercise browser controls, pending permissions, signaling cancellation and cleanup
test-ui *args: build-native
    cargo build --release --locked --example ui_lifecycle
    target/release/examples/ui_lifecycle {{args}}

# Decode real loopback Opus packets and measure the tone on a private speaker
test-audio:
    cargo build --release --locked --example voice
    target/release/examples/voice

# Explicitly use the live service on an isolated display
test-live *args: build-native
    cargo build --release --locked --example headless
    nix develop .#headless --command target/release/examples/headless --live {{args}}

# Run the live two-click sandbox task
run-sandbox: build-native
    target/release/freefall

# Serve the manual browser UI with Wayland capture and overlays
run-linux-ui port="0": build-native
    target/release/freefall --mode linux --ui --port {{port}}

# Run a brief Wayland session with input disabled
run-linux-dry: build-native
    target/release/freefall --mode linux --fps 5 --timeout 15 --prompt "Move the mouse to the center of the screen, do not click anything, then stop."

# Format Android Kotlin code
android-fmt:
    nix develop .#android --command bash -c 'cd android && ./gradlew ktlintFormat'

# Run Android formatting, lint, JVM unit tests, and debug APK assembly
android-check:
    nix develop .#android --command bash -c 'cd android && ./gradlew ktlintCheck lintDebug testDebugUnitTest assembleDebug'

# Build Android debug APK
android-build:
    nix develop .#android --command bash -c 'cd android && ./gradlew assembleDebug'

# Install Android debug APK to a connected ADB device
android-install *args:
    nix develop .#android --command bash -c 'cd android && ./gradlew assembleDebug && adb {{args}} install -r app/build/outputs/apk/debug/app-debug.apk'
