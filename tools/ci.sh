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
    # FileHost must exercise the executable matching the provider artifact built from this checkout.
    exports=$(python3 - <<'PY'
import json
import shlex
import subprocess

build = subprocess.run(
    ["cargo", "build", "--manifest-path", "plugins/local-import/Cargo.toml", "--locked",
     "--bin", "weft-local-import", "--message-format=json-render-diagnostics"],
    check=True, stdout=subprocess.PIPE, text=True,
)
messages = [json.loads(line) for line in build.stdout.splitlines()]
[binary] = [m for m in messages if m["reason"] == "compiler-artifact"
            and m["target"]["name"] == "weft-local-import" and m["executable"]]
[artifact] = [value for m in messages if m["reason"] == "build-script-executed"
              and m["package_id"] == binary["package_id"]
              for key, value in m["env"] if key == "WEFT_LOCAL_IMPORT_ARTIFACT"]
print("export WEFT_LOCAL_IMPORT_EXECUTABLE=" + shlex.quote(binary["executable"]))
print("export WEFT_LOCAL_IMPORT_ARTIFACT=" + shlex.quote(artifact))
PY
    )
    eval "$exports"
}

native() {
    prepare_fixture
    cargo test --workspace --locked --no-fail-fast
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
