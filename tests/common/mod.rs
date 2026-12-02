//! Builders for small FTDC archives used by the integration tests.

#![allow(dead_code)]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A fresh, empty directory under the system temp dir. Removed on drop.
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ftdc-rs-it-{label}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn varint(mut n: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            return;
        }
    }
}

/// Column-major deltas, with zero runs as `[0, k - 1]`.
fn deltas(values: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut index = 0;
    while index < values.len() {
        if values[index] != 0 {
            varint(values[index], &mut out);
            index += 1;
            continue;
        }
        let start = index;
        while index < values.len() && values[index] == 0 {
            index += 1;
        }
        varint(0, &mut out);
        varint((index - start - 1) as u64, &mut out);
    }
    out
}

/// One type 1 wrapper document, serialized.
pub fn metric_chunk(
    reference: &bson::Document,
    metric_count: u32,
    sample_count: u32,
    column_major_deltas: &[u64],
) -> Vec<u8> {
    let mut payload = Vec::new();
    reference.to_writer(&mut payload).unwrap();
    payload.extend_from_slice(&metric_count.to_le_bytes());
    payload.extend_from_slice(&sample_count.to_le_bytes());
    payload.extend(deltas(column_major_deltas));

    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&payload).unwrap();
    let mut blob = (payload.len() as u32).to_le_bytes().to_vec();
    blob.extend(encoder.finish().unwrap());

    document(&bson::doc! {
        "_id": bson::DateTime::from_millis(1_700_000_000_000),
        "type": 1i32,
        "data": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: blob },
    })
}

pub fn metadata(doc: bson::Document) -> Vec<u8> {
    document(&bson::doc! {
        "_id": bson::DateTime::from_millis(1_700_000_000_000),
        "type": 0i32,
        "doc": doc,
    })
}

pub fn document(doc: &bson::Document) -> Vec<u8> {
    let mut out = Vec::new();
    doc.to_writer(&mut out).unwrap();
    out
}

/// The README example: `a` counts 1..=4, `x` stays 2, `s` is skipped.
pub fn sample_archive() -> Vec<u8> {
    let mut bytes = metadata(bson::doc! { "host": "a.example" });
    bytes.extend(metric_chunk(
        &bson::doc! { "a": 1i32, "x": 2i32, "s": "t" },
        2,
        3,
        &[1, 1, 1, 0, 0, 0],
    ));
    bytes
}

pub fn read_parquet(path: &Path) -> polars::prelude::DataFrame {
    use polars::prelude::SerReader;
    let mut file = std::fs::File::open(path).unwrap();
    polars::prelude::ParquetReader::new(&mut file)
        .finish()
        .unwrap()
}

pub fn column_names(frame: &polars::prelude::DataFrame) -> Vec<String> {
    frame
        .get_column_names()
        .iter()
        .map(|name| name.to_string())
        .collect()
}
