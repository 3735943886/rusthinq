#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# The sans-IO cores take no I/O runtime, network or TLS stack and write no logs of their own:
# a host carries out what they return, logs included. The wasm builds below catch most of
# this, but not a dependency that compiles everywhere (tokio without I/O, tracing).
sans_io_forbidden='tokio|tokio-openssl|mio|socket2|hyper|reqwest|rumqttc|openssl|openssl-sys|native-tls|rustls|tracing|log|env_logger'
# Every crate under crates/core is a sans-IO core.
sans_io_crates=()
for sans_io_dir in crates/core/*/; do sans_io_crates+=("$(basename "$sans_io_dir")"); done
for sans_io_crate in "${sans_io_crates[@]}"; do
    if found=$(cargo tree -p "$sans_io_crate" --all-features -e normal --prefix none | awk '{print $1}' | sort -u | grep -xE "$sans_io_forbidden"); then
        echo "$sans_io_crate depends on: $found" >&2
        exit 1
    fi
done
cargo fmt --all -- --check
cargo test --workspace --no-fail-fast -j 2
cargo clippy --workspace --all-targets -j 2 -- -D warnings
for rusthinq_features in '' bridge scripting gui bridge,scripting bridge,gui scripting,gui bridge,scripting,gui; do
    if [[ -z "$rusthinq_features" ]]; then
        cargo clippy -p rusthinq-app --no-default-features --all-targets -j 2 -- -D warnings
    else
        cargo clippy -p rusthinq-app --no-default-features --features "$rusthinq_features" --all-targets -j 2 -- -D warnings
    fi
done
cargo clippy -p rusthinq-runtime --all-targets -j 2 -- -D warnings
# The sans-IO crates build for wasm. wasm32-unknown-unknown has no host imports at all;
# wasm32-wasip1 keeps the scripting crate's file-based harness.
for wasm_target in wasm32-unknown-unknown wasm32-wasip1; do
    if rustup target list --installed 2>/dev/null | grep -qx "$wasm_target"; then
        for sans_io_crate in "${sans_io_crates[@]}"; do
            cargo check -p "$sans_io_crate" --all-features --target "$wasm_target" -j 2
        done
    fi
done
# rusthinq-wasm: its ABI exists only on wasm32, so lint it there; then the loader tests,
# wasm/native parity over every driver when a scripts checkout is given, and appliance
# sessions over real sockets through the wasm broker.
if rustup target list --installed 2>/dev/null | grep -qx wasm32-unknown-unknown; then
    cargo clippy -p rusthinq-wasm --target wasm32-unknown-unknown -j 2 -- -D warnings
    cargo build -p rusthinq-wasm --release --target wasm32-unknown-unknown -j 2
    cargo build -p rusthinq-wasm --release --example jsonl -j 2
    RUSTHINQ_WASM=target/wasm32-unknown-unknown/release/rusthinq_wasm.wasm \
        RUSTHINQ_WASM_NATIVE=target/release/examples/jsonl \
        node --test crates/wasm/rusthinq-wasm/js/test.mjs crates/wasm/rusthinq-wasm/js/broker.test.mjs \
        crates/wasm/rusthinq-wasm/js/runtime.test.mjs crates/wasm/rusthinq-wasm/js/conformance.test.mjs \
        crates/wasm/rusthinq-wasm/js/authority.test.mjs crates/wasm/rusthinq-wasm/js/https.test.mjs \
        crates/wasm/rusthinq-wasm/js/lg.test.mjs crates/wasm/rusthinq-wasm/js/lg-conformance.test.mjs \
        crates/wasm/rusthinq-wasm/js/firmware.test.mjs
fi
node --check crates/tokio/rusthinq-app/assets/controls.js
node --check crates/tokio/rusthinq-app/assets/cloud-feed.js
node --check crates/tokio/rusthinq-app/assets/ui.js
node --check crates/tokio/rusthinq-app/assets/panel.js
node --check crates/tokio/rusthinq-app/assets/monitor.js
bash scripts/tests/thinqctl.sh
if [[ -n "${RUSTHINQ_SCRIPTS_CHECKOUT:-}" ]]; then
    cargo run -p rusthinq-tools --bin rusthinq-script-test -- "$RUSTHINQ_SCRIPTS_CHECKOUT"
fi
