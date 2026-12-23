use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("../../../contracts/proto");
    let files = ["jammy/v1/envelope.proto", "jammy/v1/profiles.proto"];
    for file in files {
        println!("cargo:rerun-if-changed={}", root.join(file).display());
    }
    let descriptors = protox::compile(files, [&root])?;
    let out = PathBuf::from(std::env::var("OUT_DIR")?);
    prost_build::Config::new()
        .bytes(["."])
        .btree_map(["."])
        .file_descriptor_set_path(out.join("jammy.bin"))
        .skip_protoc_run()
        .compile_fds(descriptors.clone())?;
    std::fs::write(
        out.join("jammy.bin"),
        prost::Message::encode_to_vec(&descriptors),
    )?;
    Ok(())
}
