fn main() {
    connectrpc_build::Config::new()
        .files(&[
            "../../proto/weft/v1/counter.proto",
            "../../proto/weft/v1/files.proto",
            "../../proto/weft/v1/documents.proto",
            "../../proto/weft/v1/jobs.proto",
        ])
        .includes(&["../../proto"])
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Rust Connect client and service");
}
