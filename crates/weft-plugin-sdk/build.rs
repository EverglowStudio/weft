fn main() {
    connectrpc_build::Config::new()
        .files(&["../../proto/weft/plugin/v1/plugin.proto"])
        .includes(&["../../proto"])
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate independent plugin protocol");
}
