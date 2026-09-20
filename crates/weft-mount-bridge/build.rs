fn main() {
    connectrpc_build::Config::new()
        .files(&["../../proto/weft/mount/v1/mount.proto"])
        .includes(&["../../proto"])
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate typed mount Connect protocol");
}
