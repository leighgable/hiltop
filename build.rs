//! Codegen for the optional gRPC notification sink (proto/notifications.proto).
//! Requires `protoc` on PATH (nix: `protobuf` package; see flake.nix).

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::compile_protos("proto/notifications.proto")?;
    Ok(())
}
