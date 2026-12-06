# Iceberg ADD FILES verification inputs

The Spark helper uses the selected Iceberg compatibility fixture to author source
files and inspect published snapshots through Iceberg's table and file APIs. Each
SQL case owns its namespace and the fixture's allocated object-store prefix.

`metrics.parquet.b64` decodes to the exact RWM-17c P01 Parquet input. PyArrow
23.0.1 wrote two row groups of two rows each. The author removed only the
`null_count` fields for the second row group's `id` and `details.flag` footer
statistics. A read of the final input returned the same four independently
specified rows. The decoded file's SHA-256 is
`b90e7a6aafaeb38254b6a0b450f0b1b9775142ef85137f4af19f7414e3813de7`.

The connector's `matches_p01_footer_references` test compares the retained
Parquet input with the Iceberg Java 1.12.0 `ParquetUtil.fileMetrics` reference
(`212aa894e919ff9fdf89160da4aadcbe6858ac01`) using the default `truncate(16)`.
It interprets the physical INT32 bounds for `id` in the target LONG encoding.

`trc6c-wide-zoned-micros.parquet.b64` contains one raw INT64 value,
`2251799813685248000`. PyArrow 23.0.1 wrote it as an optional UTC-adjusted
microsecond timestamp with field ID 1 using Parquet 2.6, without compression,
dictionary encoding, optional statistics or an embedded Arrow schema.
Reading the file as INT64 reproduces the original value. Its decoded
SHA-256 is `7b2862f55a4fed09a4cd6b809d242009ba051fce99474258936b7be8d5604e1f`.
