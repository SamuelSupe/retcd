fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: build.rs is single-threaded during prost/tonic code generation.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }

    for p in [
        "proto/etcd/kv.proto",
        "proto/etcd/auth.proto",
        "proto/etcd/rpc.proto",
        "proto/internal/raft.proto",
        "proto/grpc/health/v1/health.proto",
    ] {
        println!("cargo:rerun-if-changed={p}");
    }

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .bytes(".")
        .compile_protos(
            &[
                "proto/etcd/kv.proto",
                "proto/etcd/auth.proto",
                "proto/etcd/rpc.proto",
                "proto/internal/raft.proto",
                "proto/grpc/health/v1/health.proto",
            ],
            &["proto/etcd", "proto/internal", "proto/grpc/health/v1"],
        )?;

    Ok(())
}
