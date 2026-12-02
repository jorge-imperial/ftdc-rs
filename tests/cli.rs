#![cfg(feature = "parquet")]

//! End-to-end runs of the `ftdc-rs` binary.

mod common;

use common::{TempDir, column_names, read_parquet, sample_archive};
use std::path::Path;
use std::process::{Command, Output};

fn run(args: &[&std::ffi::OsStr]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ftdc-rs"))
        .args(args)
        .env("RUST_LOG", "warn")
        .output()
        .expect("binary runs")
}

fn os(value: &(impl AsRef<std::ffi::OsStr> + ?Sized)) -> &std::ffi::OsStr {
    value.as_ref()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn single_file_becomes_parquet_in_the_output_directory() {
    let input = TempDir::new("cli-in");
    let output = TempDir::new("cli-out");
    let file = input.path().join("anything.bin");
    std::fs::write(&file, sample_archive()).unwrap();

    let result = run(&[os("-p"), os(&file), os("-o"), os(output.path())]);
    assert!(result.status.success(), "{}", stderr(&result));

    let parquet = output.path().join("anything.bin.parquet");
    let frame = read_parquet(&parquet);
    assert_eq!(column_names(&frame), ["a", "x"]);
    assert_eq!(frame.height(), 4);
    assert!(!output.path().join("anything.bin.metadata.json").exists());
}

#[test]
fn directory_converts_only_metrics_files_and_writes_sidecars() {
    let input = TempDir::new("cli-dir");
    let output = TempDir::new("cli-dir-out");
    std::fs::write(input.path().join("metrics.interim"), sample_archive()).unwrap();
    std::fs::write(
        input.path().join("metrics.2025-01-01T00-00-00Z-00000"),
        sample_archive(),
    )
    .unwrap();
    std::fs::write(input.path().join("notes.txt"), b"not an archive").unwrap();

    let result = run(&[
        os("--path"),
        os(input.path()),
        os("--output-path"),
        os(output.path()),
        os("--metadata"),
    ]);
    assert!(result.status.success(), "{}", stderr(&result));

    let mut produced: Vec<String> = std::fs::read_dir(output.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    produced.sort();
    assert_eq!(
        produced,
        [
            "metrics.2025-01-01T00-00-00Z-00000.metadata.json",
            "metrics.2025-01-01T00-00-00Z-00000.parquet",
            "metrics.interim.metadata.json",
            "metrics.interim.parquet",
        ]
    );

    let sidecar: serde_json::Value = serde_json::from_slice(
        &std::fs::read(output.path().join("metrics.interim.metadata.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(sidecar["metadata"][0]["doc"]["host"], "a.example");
    assert_eq!(sidecar["metrics"], serde_json::json!(["a", "x"]));
}

#[test]
fn filter_keeps_matching_columns() {
    let input = TempDir::new("cli-filter");
    let output = TempDir::new("cli-filter-out");
    let file = input.path().join("metrics.interim");
    std::fs::write(&file, sample_archive()).unwrap();

    let result = run(&[
        os("-p"),
        os(&file),
        os("-o"),
        os(output.path()),
        os("-f"),
        os("^x$"),
    ]);
    assert!(result.status.success(), "{}", stderr(&result));
    let frame = read_parquet(&output.path().join("metrics.interim.parquet"));
    assert_eq!(column_names(&frame), ["x"]);
    assert_eq!(frame.height(), 4);
}

#[test]
fn info_prints_file_details() {
    let input = TempDir::new("cli-info");
    let output = TempDir::new("cli-info-out");
    let file = input.path().join("metrics.interim");
    let bytes = sample_archive();
    std::fs::write(&file, &bytes).unwrap();

    let result = run(&[os("-p"), os(&file), os("-o"), os(output.path()), os("-i")]);
    assert!(result.status.success(), "{}", stderr(&result));
    let stdout = String::from_utf8_lossy(&result.stdout);
    assert!(
        stdout.contains(&format!("Size: {} bytes", bytes.len())),
        "{stdout}"
    );
    assert!(stdout.contains("Successfully written"), "{stdout}");
}

#[test]
fn invalid_filter_fails_before_writing() {
    let input = TempDir::new("cli-badre");
    let output = TempDir::new("cli-badre-out");
    let file = input.path().join("metrics.interim");
    std::fs::write(&file, sample_archive()).unwrap();

    let result = run(&[
        os("-p"),
        os(&file),
        os("-o"),
        os(output.path()),
        os("-f"),
        os("("),
    ]);
    assert!(!result.status.success());
    assert!(
        stderr(&result).contains("invalid --filter"),
        "{}",
        stderr(&result)
    );
    assert_eq!(std::fs::read_dir(output.path()).unwrap().count(), 0);
}

#[test]
fn directory_without_metrics_files_fails() {
    let input = TempDir::new("cli-empty");
    std::fs::write(input.path().join("readme"), b"").unwrap();
    let result = run(&[os("-p"), os(input.path())]);
    assert!(!result.status.success());
    assert!(
        stderr(&result).contains("no metrics.* files"),
        "{}",
        stderr(&result)
    );
}

#[test]
fn missing_input_fails() {
    let output = TempDir::new("cli-missing-out");
    let result = run(&[
        os("-p"),
        os(Path::new("/definitely/not/here/metrics.interim")),
        os("-o"),
        os(output.path()),
    ]);
    assert!(!result.status.success());
    assert!(
        stderr(&result).contains("failed to open"),
        "{}",
        stderr(&result)
    );
}

#[test]
fn one_bad_file_fails_the_run_but_others_are_written() {
    let input = TempDir::new("cli-mixed");
    let output = TempDir::new("cli-mixed-out");
    std::fs::write(input.path().join("metrics.a"), sample_archive()).unwrap();
    std::fs::write(input.path().join("metrics.b"), [1u8, 2]).unwrap();
    std::fs::write(input.path().join("metrics.c"), sample_archive()).unwrap();

    let result = run(&[os("-p"), os(input.path()), os("-o"), os(output.path())]);
    assert!(!result.status.success());
    assert!(output.path().join("metrics.a.parquet").exists());
    assert!(!output.path().join("metrics.b.parquet").exists());
    assert!(output.path().join("metrics.c.parquet").exists());
}

#[test]
fn missing_required_path_is_a_usage_error() {
    let result = run(&[]);
    assert!(!result.status.success());
    assert!(stderr(&result).contains("--path"), "{}", stderr(&result));
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn metrics_prints_names_and_writes_nothing() {
    let input = TempDir::new("cli-metrics");
    let output = TempDir::new("cli-metrics-out");
    let file = input.path().join("metrics.interim");
    std::fs::write(&file, sample_archive()).unwrap();

    let result = run(&[
        os("-p"),
        os(&file),
        os("-o"),
        os(output.path()),
        os("--metrics"),
        os("--info"),
    ]);
    assert!(result.status.success(), "{}", stderr(&result));
    assert_eq!(stdout(&result), "a\nx\n");
    assert!(stderr(&result).contains("Size:"), "{}", stderr(&result));
    assert_eq!(std::fs::read_dir(output.path()).unwrap().count(), 0);
}

#[test]
fn metrics_follow_first_seen_order_across_chunks_and_filter() {
    let input = TempDir::new("cli-metrics-order");
    let file = input.path().join("metrics.interim");
    let mut bytes = common::metric_chunk(&bson::doc! { "z": 1i32, "a": 2i32 }, 2, 0, &[]);
    bytes.extend(common::metric_chunk(
        &bson::doc! { "m": 3i32, "z": 4i32, "ab": 5i32 },
        3,
        0,
        &[],
    ));
    std::fs::write(&file, bytes).unwrap();

    let result = run(&[os("-p"), os(&file), os("--metrics")]);
    assert!(result.status.success(), "{}", stderr(&result));
    assert_eq!(stdout(&result), "z\na\nm\nab\n");

    let result = run(&[os("-p"), os(&file), os("--metrics"), os("-f"), os("^a")]);
    assert!(result.status.success(), "{}", stderr(&result));
    assert_eq!(stdout(&result), "a\nab\n");
}

#[test]
fn metrics_for_a_directory_prints_each_name_once_and_reports_bad_ones() {
    let input = TempDir::new("cli-metrics-dir");
    // a and x, then a corrupt file, then x again plus n, then a and x only.
    std::fs::write(input.path().join("metrics.a"), sample_archive()).unwrap();
    std::fs::write(input.path().join("metrics.b"), [1u8, 2]).unwrap();
    std::fs::write(
        input.path().join("metrics.c"),
        common::metric_chunk(&bson::doc! { "n": 1i64, "x": 2i32 }, 2, 0, &[]),
    )
    .unwrap();
    std::fs::write(input.path().join("metrics.d"), sample_archive()).unwrap();

    let result = run(&[os("-p"), os(input.path()), os("--metrics")]);
    assert!(!result.status.success());
    assert_eq!(stdout(&result), "a\nx\nn\n");
    assert!(stderr(&result).contains("metrics.b"), "{}", stderr(&result));

    let result = run(&[os("-p"), os(input.path()), os("--metrics"), os("-f"), os("^[nx]$")]);
    assert_eq!(stdout(&result), "x\nn\n");
}

#[test]
fn metrics_and_metadata_conflict() {
    let input = TempDir::new("cli-metrics-conflict");
    let file = input.path().join("metrics.interim");
    std::fs::write(&file, sample_archive()).unwrap();
    let result = run(&[os("-p"), os(&file), os("--metrics"), os("--metadata")]);
    assert!(!result.status.success());
    assert!(stderr(&result).contains("cannot be used with"), "{}", stderr(&result));
}
