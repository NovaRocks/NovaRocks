# Apache Paimon Mosaic 0.3.0

The Paimon connector owns this temporary copy of the [published crate](https://static.crates.io/crates/paimon-mosaic-core/paimon-mosaic-core-0.3.0.crate).
The SHA-256 of the original archive is
`6127799590f9e9d6c552d73690b79e60b43bba5a72a949c9cd44e2064ec6d245`.
The package records [core at e4f4930f1c22dd4021092bf0ea9e7e00e67dbd79](https://github.com/apache/paimon-mosaic/tree/e4f4930f1c22dd4021092bf0ea9e7e00e67dbd79/core).
LICENSE (Apache-2.0), NOTICE, Cargo.toml.orig, the published lock and the VCS record are unchanged.

Verify the SHA-256, untar into a clean directory and compare the extracted directory with this one using `diff -ru`.
Only this file and the following two changes are expected.

* In the normalized Cargo.toml, change arrow-array, arrow-buffer and arrow-schema from 59 to 60.2.0 and zstd from 0.13 to 0.14.3. Keep zstd default features off. NovaRocks resolves these dependencies in its root lock.
* In tests/array_type_test.rs, explicitly pass entries/keys/values to the six builders whose fixture schemas use those names. Arrow 60 changed the default child field names. The schemas and expected results stay unchanged.

The library source is unchanged. The SDK consumes this crate transitively. This patch grants no product-level format support.
Recheck the registry package for advisories alongside the local patch at every upgrade.
Drop this directory and the root patch when the selected Paimon release can use a published Mosaic with the shared Arrow and compression versions.
Verify the actual server and test graphs, compression, nested arrays, offsets, nulls and enabled Paimon reads before removal.
