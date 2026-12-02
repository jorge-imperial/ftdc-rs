
Tests now cover every archive under test_data/, and the new diagnostic.data.9.0.4 directory surfaced a second decoder bug where one metric changes from int to double between chunks. I'm checking whether the server treats that type change as a schema change. · summary

  Ran 3 shell commands, wrote 1 memory

The real-data tests in tests/real_data.rs now search every directory under test_data/ recursively and run all 4 tests on every metrics.* file. Before, two of the tests only used the first file. If test_data/ exists but holds no archives, the tests fail instead of passing silently.

All 4 tests fail, on a new directory, test_data/diagnostic.data.9.0.4. The decoder raises an error the server says should never happen:

metric 'connPoolStats.replicaSetPingTimesMillis.rs0.mongo0.local:27017' is int in an earlier chunk and double in this chunk

The server allows this on purpose. In util.cpp:220-226, a change between numeric types (int, long, double, decimal) does not count as a schema change. Its comment says "some metrics use varying numeric types". So one field can be stored as int in one chunk's reference document and as double in the next, and every numeric value is stored as an int64 either way. A change to a non-numeric type (bool, date, timestamp) is a schema change: the server closes the chunk, and the next chunk can legally use the new type under the same name. That means the "kind changed between chunks" error in append_chunk rejects valid archives in both cases.

The suite also got slower: about 2.5 minutes in a debug build, because every archive is now decoded about 5 times.

How should a column's kind work when it changes between chunks? I recommend:
- Numbers mixed together (int/double/decimal): add a MetricKind::Number variant, written as "number" in the sidecar. This adds a variant to a public enum.
- Any other change: keep the first chunk's kind and log a warning instead of failing.

