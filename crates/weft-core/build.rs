fn main() {
    connectrpc_build::Config::new()
        .files(&[
            "../../proto/weft/v1/files.proto",
            "../../proto/weft/v1/items.proto",
            "../../proto/weft/v1/routes.proto",
            "../../proto/weft/v1/relay.proto",
            "../../proto/weft/v1/peers.proto",
        ])
        .includes(&["../../proto"])
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Rust Connect client and service");
}
