fn main() {
    connectrpc_build::Config::new()
        .files(&["../../proto/weft/v1/routes.proto"])
        .includes(&["../../proto"])
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Connect client and service");
}
