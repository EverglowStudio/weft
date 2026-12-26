# macOS host probes use the system FFmpeg development packages.
export CC="$(xcrun --find clang)" CXX="$(xcrun --find clang++)"
export LIBCLANG_PATH="$(dirname "$CC")/../lib"
sysroot=$(xcrun --sdk macosx --show-sdk-path)
export BINDGEN_EXTRA_CLANG_ARGS_aarch64_apple_darwin="-isysroot $sysroot -isystem $sysroot/usr/include/c++/v1"
