//! Decode the real archives in `test_data/`, when they are present.
//!
//! Every directory under `test_data/` is searched, at any depth. Each
//! `metrics.*` file found is one archive, and every test runs on every
//! archive. The directory is not committed. Each test returns early
//! without it.

use ftdc_rs::{Archive, MetricKind};
use std::path::{Path, PathBuf};

/// `metrics.*` files directly inside `dir`, then those in its
/// subdirectories, recursively.
fn collect(dir: &Path, files: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect(&path, files);
            continue;
        }
        let is_metrics = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("metrics."));
        if path.is_file() && is_metrics {
            files.push(path);
        }
    }
}

fn archives() -> Vec<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("test_data");
    if !root.is_dir() {
        eprintln!("skipping: {} not found", root.display());
        return Vec::new();
    }
    let mut files = Vec::new();
    collect(&root, &mut files);
    files.sort();
    assert!(
        !files.is_empty(),
        "{} exists but holds no metrics.* files",
        root.display()
    );
    files
}

#[test]
fn every_real_archive_decodes_into_a_rectangle() {
    for path in archives() {
        let archive = Archive::open(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert!(
            !archive.chunks.is_empty(),
            "{}: no metric chunks",
            path.display()
        );
        // `metrics.interim` is only the chunk being filled. The server
        // rewrites it with one type 1 document (`file_writer.cpp`), so it
        // has no type 0 metadata. A rotated archive starts with one.
        if path
            .file_name()
            .is_some_and(|name| name == "metrics.interim")
        {
            assert!(archive.metadata.is_empty(), "{}", path.display());
            assert_eq!(archive.chunks.len(), 1, "{}", path.display());
        } else {
            assert!(
                !archive.metadata.is_empty(),
                "{}: no type 0 metadata",
                path.display()
            );
        }
        assert!(archive.document_count >= archive.chunks.len() + archive.metadata.len());

        let metrics = archive
            .decode(|_| true)
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert!(!metrics.is_empty(), "{}", path.display());
        let height = metrics[0].values.len();
        assert!(height >= archive.chunks.len(), "{}", path.display());
        for (name, column) in &metrics {
            assert_eq!(column.values.len(), height, "{}: {name}", path.display());
            assert!(!name.starts_with('.'), "{}: {name}", path.display());
        }
    }
}

#[test]
fn real_archives_have_monotonic_sample_clocks() {
    for path in archives() {
        let metrics = Archive::open(&path).unwrap().decode(|_| true).unwrap();
        let Some(start) = metrics.get("start") else {
            continue;
        };
        assert_eq!(start.kind, MetricKind::Date, "{}", path.display());
        let times: Vec<u64> = start.values.iter().flatten().copied().collect();
        assert!(!times.is_empty());
        assert!(
            times.windows(2).all(|pair| pair[0] <= pair[1]),
            "{}: `start` goes backwards",
            path.display()
        );
    }
}

#[test]
fn filter_on_real_data_keeps_row_count() {
    for path in archives() {
        let archive = Archive::open(&path).unwrap();
        let all = archive.decode(|_| true).unwrap();
        let height = all[0].values.len();
        let kept = archive
            .decode(|name| name.starts_with("serverStatus."))
            .unwrap();
        assert!(!kept.is_empty(), "{}", path.display());
        assert!(kept.len() < all.len(), "{}", path.display());
        for (name, column) in &kept {
            assert!(
                name.starts_with("serverStatus."),
                "{}: {name}",
                path.display()
            );
            assert_eq!(column.values.len(), height, "{}: {name}", path.display());
            assert_eq!(
                column.values,
                all[name].values,
                "{}: {name}",
                path.display()
            );
        }
    }
}

#[cfg(feature = "parquet")]
#[test]
fn real_archive_round_trips_through_parquet() {
    use polars::prelude::SerReader;

    for (index, path) in archives().into_iter().enumerate() {
        let out = std::env::temp_dir().join(format!(
            "ftdc-rs-real-{}-{index}.parquet",
            std::process::id()
        ));
        let sidecar = out.with_extension("metadata.json");
        Archive::write_to_parquet(&path, &out, Some(sidecar.as_path()), |_| true)
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));

        let expected = Archive::open(&path).unwrap().decode(|_| true).unwrap();
        let mut file = std::fs::File::open(&out).unwrap();
        let frame = polars::prelude::ParquetReader::new(&mut file)
            .finish()
            .unwrap();
        let json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&sidecar).unwrap()).unwrap();
        let _ = std::fs::remove_file(&out);
        let _ = std::fs::remove_file(&sidecar);

        assert_eq!(frame.width(), expected.len(), "{}", path.display());
        assert_eq!(
            frame.height(),
            expected[0].values.len(),
            "{}",
            path.display()
        );
        assert_eq!(
            json["metrics"].as_array().unwrap().len(),
            expected.len(),
            "{}",
            path.display()
        );
        for (name, column) in &expected {
            let read: Vec<Option<u64>> = frame
                .column(name)
                .unwrap()
                .u64()
                .unwrap()
                .into_iter()
                .collect();
            assert_eq!(&read, &column.values, "{}: {name}", path.display());
        }
    }
}
