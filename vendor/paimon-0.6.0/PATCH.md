# Apache Paimon Rust 0.6.0

NovaRocks pins the [Apache 0.6.0 RC2 source](https://dist.apache.org/repos/dist/dev/paimon/paimon-rust-0.6.0-rc2/paimon-rust-0.6.0.tar.gz)
at [4d3cabb89e9c1a2c67ead080b6ba1c1e708d5c6b](https://github.com/apache/paimon-rust/tree/4d3cabb89e9c1a2c67ead080b6ba1c1e708d5c6b).
The package version in the candidate is 0.6.0. Its release status is **candidate**.
The SHA-512 of the original tarball is
`72b2b5a9d4ec68847cb935e444054cc7f9eef9f69f24b5bbfb1ff33ef4707ece36c6bc7d4f8affdc6e734d927af54e7f57b28bfa6f5097dbe7872fa9b19a8b5f`.

## Reconstruct the baseline

Start in a clean checkout of the upstream repository. The archive can be reconstructed
from the pinned commit using the same prefix and format as upstream scripts/release.sh.

```sh
git archive --format=tar.gz --prefix=paimon-rust-0.6.0/ \
  4d3cabb89e9c1a2c67ead080b6ba1c1e708d5c6b > paimon-rust-0.6.0.tar.gz
shasum -a 512 paimon-rust-0.6.0.tar.gz
```

Match the digest above before extraction. Compare the extracted
`paimon-rust-0.6.0/crates/paimon` with this directory using `diff -ru`.
Keep the entire package including its build script, LICENSE (Apache-2.0), NOTICE,
dependency inventory, tests and inputs. Only this note, Cargo.toml and the nine
source files below should differ. The source inventory describes the upstream
package. The NovaRocks root lock records actual dependencies.

## Package and dependency changes

* Expand the six inherited package fields from the root workspace package.
  Expand tokio-util 0.7 and paimon-ftindex-core 0.3.0, preserving the feature lists.
  The full-text and vector index dependencies retain registry sources.
  Full-text 0.3.0 requires serde_json 1.0.157 and icu_segmenter ~2.2.0.
  Align the host's ICU properties, normalization and case mapping with the
  required icu_collections 2.2 line. Keep the existing Unicode age filter.
  Tantivy also brings LZ4 0.13 and enables the zstd 0.13 default and
  experimental features. The lock uses zstd 0.13.5 and zstd-safe 7.4.1
  for these consumers and keeps a single zstd-sys 2.1.2. See the patched
  lines in [RustSec 0391](https://rustsec.org/advisories/RUSTSEC-2026-0391.html)
  and [RustSec 0395](https://rustsec.org/advisories/RUSTSEC-2026-0395.html).
* Align inherited Arrow crates, directly declared IPC and JSON, and Parquet to 60.2.0.
  Keep arrow-array ffi and Parquet async, zstd, lz4 and snap. Keep lz4_flex 0.14.
  Select direct zstd 0.14.3 without defaults. Avro can still pull transitive zstd 0.13.
* Require roaring 0.11.5 for the SDK's RoaringTreemap optimize and
  range_cardinality operations and RoaringBitmap Eq. The original 0.11
  constraint also accepts 0.11.3, which lacks them. Keep the host's
  separate roaring 0.10 dependency.
* Pin orc-rust to 0.9.0 with its existing async feature and Mosaic to 0.3.0.
  Only the root selects path overrides. Do not pull a second ORC implementation.
  The connector disables the SDK's default storage features. Unchanged upstream
  test fixtures may require those features when tested separately.
* Keep the upstream HTTP stack. The host pins its own TLS and byte handling
  because reqwest features are unified in the server graph.

## Arrow and Parquet source changes

| Relative to src | Adaptation |
| --- | --- |
| arrow/mod.rs, arrow/format/parquet/variant_schema.rs | Pass field IDs and extension metadata to generic insert without ambiguous conversions, including the corresponding assertions' setup. |
| table/kv_file_reader.rs, table/sort_merge.rs, table/row_sidecar.rs | Pass the original changelog and blob metadata keys and values directly. |
| arrow/shredding/map.rs | Convert field metadata to the map accepted by the existing storage-layout decoder. |
| table/update_input.rs | Read the last offset directly from the nonempty Arrow OffsetBuffer. |
| arrow/format/parquet.rs | Obtain column and offset indexes per row group and leaf from PageIndexProvider. A missing column index is now None. Keep whole groups on absent or unusable indexes and retain page-boundary checks. Adapt page-index assertions to the new API. |
| table/table_write.rs | Adapt the existing sizing test to inspect every row group and leaf through the provider. |

## Maintenance and exit

The connector maintainers own these changes. Check registry advisories against the
original name and version and separately compare affected commits with RC2.
A version-only advisory lookup cannot establish coverage of an unreleased candidate.
Compare any final 0.6.0 archive with RC2 before replacing the baseline.
Remove this directory and its root override once a released crate accepts the host
Arrow, compression, ORC and Mosaic graph, provides the required authorized I/O
boundary, and preserves all enabled reads. Recheck field IDs, nulls, nested
metadata, page selections including missing indexes, raw object ranges, TLS,
cancellation and the shared consumers on the replacement. Track Mosaic separately.
Keep the connector suspended until its actual read path is qualified.
