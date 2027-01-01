# Iceberg ADD FILES verification inputs

`fixture.scala` registers the two layouts that only another writer publishes, for the
explicit case `connector_data_mutation_add_files_legacy_layouts`. The other cases copy
files that NovaRocks wrote, or place the checked-in files below, with
`tests/sql/fixtures/object_store.py`. Each SQL case owns its namespace and the fixture's
allocated object-store prefix.

`no-field-id.parquet.b64` holds the row `(33, 'gamma')` in the optional columns
`id: INT64` and `note: STRING` without field IDs. `mixed-field-id.parquet.b64` holds
`(1, 'mixed')` in the same columns, and only `id` has a field ID, which is 1. PyArrow
23.0.1 wrote both without compression, dictionary encoding or an embedded Arrow schema.
The decoded SHA-256 values are
`6f7e3f582511ecb82645aea16751c80106c1293d92faa8e4811fada081e94872` and
`1f9c9dc03d446175404ed57432b1b9f4314e4089f176d66b42dadbb0ef663ab6`.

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

## Name mapping inputs

PyArrow 23.0.1 wrote these Parquet files with optional INT64 leaves and no
field IDs. Each input uses a single row group. The nested field is an optional
struct. Generate the bytes with
`pq.write_table(table, stream, compression=None, use_dictionary=False, store_schema=False)`
and base64 encode the stream. The checksums refer to the decoded bytes.

| File | Physical data | SHA-256 |
| --- | --- | --- |
| names-lower.parquet.b64 | a = 7 | 3c2cfd45f172d53f2db68cb3db89e890c03dd2db6e360605865ea6ff7b184410 |
| names-upper.parquet.b64 | A = 7 | 107a0d9a13beb3ea0b6df6e4a0c5e22b83ff556d35c1beb7c7f33c67dcda3961 |
| names-renamed.parquet.b64 | b = 8 | 5dc3d896abd9c3ebe7e7e5a9313a48623d35b53ba3e205a00596a1346c508bf0 |
| names-nested.parquet.b64 | INFO.City = 7 followed by a null INFO struct | 7a9b918bb50a9709f96de07f83bda97ec2a6336f5947593ac6f250c18923927d |
| names-dotted.parquet.b64 | A single top-level column named INFO.City with value 42 | 2c578511dd099f1d49c603f7171c70918f972644857685b32a0f692e49076b36 |
