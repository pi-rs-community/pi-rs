use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use flate2::Compression;
use flate2::write::GzEncoder;

fn main() {
    println!("cargo:rerun-if-changed=src/data/specialized.json");
    let bytes = std::fs::read("src/data/specialized.json").expect("read specialized catalog JSON");
    let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    let file = File::create(out_dir.join("specialized.json.gz"))
        .expect("create compressed specialized catalog");
    let mut encoder = GzEncoder::new(BufWriter::new(file), Compression::best());
    encoder
        .write_all(&bytes)
        .expect("compress specialized catalog JSON");
    encoder.finish().expect("finish gzip specialized stream");
}
