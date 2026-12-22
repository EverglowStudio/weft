#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export CARGO_INCREMENTAL=0

format() {
    # The virtual workspace selects its members. --all also follows external path dependencies.
    cargo fmt -- --check
    for manifest in plugins/{local-import,protocol-fixture}/Cargo.toml tools/{weft-bindgen,weft-bench}/Cargo.toml; do
        cargo fmt --manifest-path "$manifest" -- --check
    done
}

lint() {
    cargo clippy --workspace --all-targets --locked -- -D warnings -D clippy::dbg_macro
    cargo clippy --manifest-path plugins/local-import/Cargo.toml --all-targets --locked -- -D warnings
}

prepare_fixture() {
    local exports
    exports=$(python3 tools/local_import_fixture.py --shell)
    eval "$exports"
}

native() {
    python3 -B -m unittest discover -s tools -p 'test_local_import_fixture.py'
    prepare_fixture
    cargo test --workspace --locked --no-fail-fast
    # The native decoder contracts are feature gated and use the archive owner
    # directly. Type-check them even on hosts without the external media fixtures.
    cargo check --locked -p weft-archive --features native-libarchive --tests
    cargo test --manifest-path plugins/local-import/Cargo.toml --locked
    cargo test --manifest-path plugins/protocol-fixture/Cargo.toml --locked
}

wasm() {
    cargo check --workspace --target wasm32-unknown-unknown --locked
}

check_generator_linux_graph() {
    # The default Linux generator must link only the JavaScript N-API implementation.
    local linux_graph
    linux_graph=$(cargo tree --manifest-path tools/weft-bindgen/Cargo.toml --locked \
        --target x86_64-unknown-linux-gnu -e normal,build --prefix none)
    if grep -Eq '^napi-ohos v' <<< "$linux_graph"; then
        echo 'The default Linux binding generator enables napi-ohos.' >&2
        return 1
    fi
}

check_tools() {
    cargo build --manifest-path tools/weft-bindgen/Cargo.toml --locked
    check_generator_linux_graph
    cargo check --manifest-path tools/weft-bench/Cargo.toml --bins --locked
    cargo check --manifest-path tools/weft-bench/Cargo.toml --bins --features postgres --locked
}

if [[ "${1:-}" == check && $# -gt 1 ]]; then
    [[ "$2" == --packages && $# -gt 2 ]] || { echo 'Usage: tools/ci.sh check --packages <name>...' >&2; exit 2; }
    shift 2
    packages=(--manifest-path "${WEFT_CHECK_MANIFEST:-Cargo.toml}")
    for package in "$@"; do packages+=(-p "$package"); done
    cargo fmt "${packages[@]}" -- --check
    if [[ -n "${WEFT_CHECK_FEATURES:-}" ]]; then packages+=(--features "$WEFT_CHECK_FEATURES"); fi
    if [[ -n "${WEFT_CHECK_CONFIG:-}" ]]; then
        cargo() { command cargo "$1" --config "$WEFT_CHECK_CONFIG" "${@:2}"; }
    fi
    cargo clippy "${packages[@]}" --all-targets --locked -- -D warnings -D clippy::dbg_macro
    case " $* " in *" weft-ingest "*|*" weft-file-host "*) prepare_fixture ;; esac
    cargo test "${packages[@]}" --locked --no-fail-fast
    if [[ "${WEFT_CHECK_MANIFEST:-Cargo.toml}" -ef Cargo.toml ]]; then
        cargo check "${packages[@]}" --locked --target wasm32-unknown-unknown
    elif [[ " $* " == *" weft-bench "* ]]; then
        cargo check "${packages[@]}" --locked --bins --features postgres
    elif [[ " $* " == *" weft-bindgen "* ]]; then
        check_generator_linux_graph
    fi
    exit 0
fi

case "${1:-all}" in
    fmt) format ;;
    clippy) lint ;;
    native) native ;;
    wasm) wasm ;;
    tools) check_tools ;;
    all|check) format; lint; native; wasm; check_tools ;;
    *) echo 'Usage: tools/ci.sh [all|check|fmt|clippy|native|wasm|tools]' >&2; exit 2 ;;
esac
