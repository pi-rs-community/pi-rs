use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use flate2::Compression;
use flate2::write::GzEncoder;

fn compress_json(relative_src: &str, out_name: &str) {
    println!("cargo:rerun-if-changed={relative_src}");
    let bytes = std::fs::read(relative_src).expect("read provider catalog JSON");
    let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR"));
    let out_path = out_dir.join(out_name);
    let file = File::create(&out_path).expect("create compressed catalog output");
    let mut encoder = GzEncoder::new(BufWriter::new(file), Compression::best());
    encoder.write_all(&bytes).expect("compress catalog JSON");
    encoder.finish().expect("finish gzip catalog stream");
}

fn main() {
    compress_json("src/data/catalog.json", "catalog.json.gz");
    compress_json("src/data/radius.json", "radius.json.gz");
    compress_json("src/data/specialized.json", "specialized.json.gz");
    compress_json("src/data/openrouter.json", "openrouter.json.gz");
}
