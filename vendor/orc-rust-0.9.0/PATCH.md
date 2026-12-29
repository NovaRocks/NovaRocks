# ORC reader provenance

The source is the [Apache-2.0 crate](https://static.crates.io/crates/orc-rust/orc-rust-0.9.0.crate)
published from [d21a6e4](https://github.com/datafusion-contrib/orc-rust/tree/d21a6e4d2f8b5f4465fa5c0cad046c7ec2284307).
The archive SHA-256 is `e54c163f843c4f0fcfca65b9b73ca6f93c37c8e86736d5a1e578c6e843eed0a0`.
Unpack it into an empty directory and compare recursively. Only this note and
the following lines in the normalized Cargo.toml differ. Keep the original
manifest, library sources and published lock intact. The workspace lock
selects the runtime dependencies.

* [Upstream #91](https://github.com/datafusion-contrib/orc-rust/commit/ba7af4c5fc87b6235d0001928a87104ddb06b699)
  aligns arrow 59.0 and development arrow-ipc and arrow-json 58.0 to 60.0.
* [Upstream #92](https://github.com/datafusion-contrib/orc-rust/commit/0a92773316081a27754b9cfeaee980e19037eee5)
  moves lz4_flex from 0.11 to 0.14.
* The local zstd requirement moves from 0.13 to 0.14.3 with default features
  disabled to share the workspace codec configuration.

The FS dependency selects only async. Check the registry name and version
against RustSec separately because the root lock identifies a path package.
Check the normal and test graphs for Arrow, LZ4 and Zstandard convergence.
Neither the embedded lock nor a successful build proves those properties.
On 2026-12-29 the separate name check at RustSec advisory-db commit
`ee00bf4f125d04e496d730bba9d98594d89493b9` found no direct orc-rust entry.
Repeat this check whenever evaluating a new release. Transitive dependencies
remain subject to the workspace advisory review.

The FS maintainer removes this directory and the root patch together once
a compatible registry release passes the active reader and connector
checks in [ADR-0443](../../docs/adr/ADR-0443-align-orc-reader-dependencies.md).
