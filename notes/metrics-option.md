--metrics is added. It prints each file's metric names to stdout, one per line, in the order the Parquet columns would have, and writes no files.

$ ftdc-rs -p test_data/diagnostic.data.9.0.4/metrics.interim --metrics | head -3
start
serverStatus.start
serverStatus.pid

- Filtering: --filter applies to the names printed.
- Several inputs: each file's list starts with a ==> <path> <== line.
- Clean stdout: --info writes to stderr in this mode, so stdout holds only names. Piping into | head exits quietly.
- Errors: a file that can't be decoded is logged and skipped, and the run exits with a failure status, the same as the Parquet path.
- Restrictions: it has no short flag, because -m is already --metadata. Using it together with --metadata is rejected.

The whole file is still decoded, so a broken archive fails here as it would in a normal export. Only the names are kept, not the samples, so memory stays low.

Changes are in src/main.rs and README.md, plus 4 new tests in tests/cli.rs covering:
- names printed with nothing written
- order across chunks, with and without a filter
- the per-file header, and a bad file in a directory
- the --metadata conflict


--- Changed:
with a directory, --metrics now prints each metric name only once across all files.

- Order: the first file's names come first, in Parquet column order, followed by any names a later file adds.
- Headers: the ==> <path> <== lines are gone, since a file that adds no new names would show an empty section.
- Output timing: each file's new names are still printed as soon as that file is decoded.

On test_data/diagnostic.data.9.0.4 the output is 8,293 lines with no duplicates. The binary and CLI tests pass (2 and 13), and clippy is clean for src/main.rs and tests/cli.rs.

I also updated the --metrics help text, README.md, and the directory test in tests/cli.rs. That test now checks that each name prints once, with and without --filter.