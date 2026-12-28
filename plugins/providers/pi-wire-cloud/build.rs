use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use flate2::Compression;
use flate2::write::GzEncoder;

fn main() {
    println!("cargo:rerun-if-changed=src/data/amazon-bedrock.json");
    if std::env::var_os("CARGO_FEATURE_AWS_BEDROCK").is_some() {
        let bytes = std::fs::read("src/data/amazon-bedrock.json")
            .expect("read amazon-bedrock catalog JSON");
        let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
        let file = File::create(out_dir.join("amazon-bedrock.json.gz"))
            .expect("create compressed amazon-bedrock catalog");
        let mut encoder = GzEncoder::new(BufWriter::new(file), Compression::best());
        encoder
            .write_all(&bytes)
            .expect("compress amazon-bedrock catalog JSON");
        encoder.finish().expect("finish gzip amazon-bedrock stream");
    }
}
