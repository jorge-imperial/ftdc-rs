//! Decode the real archives in `test_data/`, when they are present.
//!
//! The directory is not committed. Each test returns early without it.

use ftdc_rs::{Archive, MetricKind};
use std::path::{Path, PathBuf};

fn archives() -> Vec<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("test_data");
    let Ok(dirs) = std::fs::read_dir(&root) else {
        eprintln!("skipping: {} not found", root.display());
        return Vec::new();
    };
    let mut files = Vec::new();
    for dir in dirs.flatten() {
        let Ok(entries) = std::fs::read_dir(dir.path()) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let is_metrics = path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("metrics."));
            if path.is_file() && is_metrics {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

#[test]
fn every_real_archive_decodes_into_a_rectangle() {
    for path in archives() {
        let archive = Archive::open(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert!(!archive.chunks.is_empty(), "{}: no metric chunks", path.display());
        assert!(!archive.metadata.is_empty(), "{}: no type 0 metadata", path.display());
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
    let Some(path) = archives().into_iter().next() else {
        return;
    };
    let archive = Archive::open(&path).unwrap();
    let all = archive.decode(|_| true).unwrap();
    let height = all[0].values.len();
    let kept = archive.decode(|name| name.starts_with("serverStatus.")).unwrap();
    assert!(!kept.is_empty());
    assert!(kept.len() < all.len());
    for (name, column) in &kept {
        assert!(name.starts_with("serverStatus."));
        assert_eq!(column.values.len(), height, "{name}");
        assert_eq!(column.values, all[name].values, "{name}");
    }
}

#[cfg(feature = "parquet")]
#[test]
fn real_archive_round_trips_through_parquet() {
    use polars::prelude::SerReader;

    let Some(path) = archives().into_iter().next() else {
        return;
    };
    let out = std::env::temp_dir().join(format!("ftdc-rs-real-{}.parquet", std::process::id()));
    let sidecar = out.with_extension("metadata.json");
    Archive::write_to_parquet(&path, &out, Some(sidecar.as_path()), |_| true).unwrap();

    let expected = Archive::open(&path).unwrap().decode(|_| true).unwrap();
    let mut file = std::fs::File::open(&out).unwrap();
    let frame = polars::prelude::ParquetReader::new(&mut file).finish().unwrap();
    let json: serde_json::Value = serde_json::from_slice(&std::fs::read(&sidecar).unwrap()).unwrap();
    let _ = std::fs::remove_file(&out);
    let _ = std::fs::remove_file(&sidecar);

    assert_eq!(frame.width(), expected.len());
    assert_eq!(frame.height(), expected[0].values.len());
    assert_eq!(json["metrics"].as_array().unwrap().len(), expected.len());
    let (name, column) = expected.get_index(expected.len() / 2).unwrap();
    let read: Vec<Option<u64>> = frame.column(name).unwrap().u64().unwrap().into_iter().collect();
    assert_eq!(&read, &column.values, "{name}");
}
