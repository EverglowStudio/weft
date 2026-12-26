# Source before building an independent host consumer.
export CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 ERIKA_USE_SYSTEM_LIBS=1
export CC="$(xcrun --find clang)" CXX="$(xcrun --find clang++)"
export LIBCLANG_PATH="$(dirname "$CC")/../lib"
sysroot=$(xcrun --sdk macosx --show-sdk-path)
export BINDGEN_EXTRA_CLANG_ARGS="-isysroot $sysroot -isystem $sysroot/usr/include/c++/v1"
