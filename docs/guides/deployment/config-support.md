# Deployment configuration support

| Key | File | Roles | Status | Impact | Component | Recovery or description |
|---|---|---|---|---|---|---|
| `bootstrap.quiet` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `connector.name` | `catalog/*.properties` | FE, BE | required |  | novarocks-iceberg | Literal Iceberg provider name |
| `fs.alluxio.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `fs.azure.enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Provide a supported Azure filesystem binding |
| `fs.cache.enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Provide an equivalent catalog filesystem cache |
| `fs.gcs.enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Provide a supported GCS filesystem binding |
| `fs.hadoop.enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Provide a supported Hadoop filesystem binding |
| `fs.local.enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Provide an equivalent Trino local filesystem binding |
| `fs.native-azure.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fs.native-gcs.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fs.native-local.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fs.native-s3.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fs.s3.enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Enable the S3 filesystem |
| `fs.tracking.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.delete-schema-locations-fallback` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-cache-maximum-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-cache-ttl` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-cache.cache-missing` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-cache.cache-missing-partitions` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-cache.cache-missing-stats` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-cache.cache-partitions` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-refresh-interval` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-refresh-max-threads` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-stats-cache-ttl` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.authentication.type` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Hive Metastore authentication mode supports NONE |
| `hive.metastore.impersonation-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.assume-canonical-partition-keys` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.batch-fetch.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.metastore.thrift.catalog-name` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.backoff-scale-factor` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.connect-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.max-backoff-delay` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.max-retries` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.max-retry-time` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.min-backoff-delay` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.read-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.socks-proxy` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.ssl.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.ssl.key` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.ssl.key-password` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.ssl.trust-certificate` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.client.ssl.trust-certificate-password` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.delegation-token.cache-maximum-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.delegation-token.cache-ttl` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.delete-files-on-drop` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.impersonation.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.txn-lock-max-wait` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.use-spark-table-statistics-fallback` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.thrift.write-statistics-threads` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.metastore.uri` | `catalog/*.properties` | FE | required |  | novarocks-iceberg | Hive Metastore Thrift endpoint |
| `hive.metastore.username` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.bloom-filters.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.default-bloom-filter-fpp` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.lazy-read-small-ranges` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.max-buffer-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.max-merge-distance` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.max-read-block-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.nested-lazy` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.optimized-writer.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.orc.read-legacy-short-zone-id` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.stream-buffer-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.tiny-stripe-threshold` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.use-column-names` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.dictionary-max-memory` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.max-compression-buffer-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.row-group-max-rows` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.string-statistics-limit` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.stripe-max-rows` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.stripe-max-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.stripe-min-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.use-legacy-version-number` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.orc.writer.validation-mode` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.validation-percentage` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.orc.writer.writer-identification` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.parquet.fail-on-corrupted-statistics` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.parquet.max-read-block-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.parquet.optimized-writer.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.parquet.writer.block-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.parquet.writer.page-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `hive.target-max-file-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.user-metastore-cache-maximum-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `hive.user-metastore-cache-ttl` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.add-files-procedure.enabled` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Enable the add_files procedure |
| `iceberg.add_files-procedure.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.allow-legacy-snapshot-syntax` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `iceberg.allowed-extra-properties` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.bucket-execution` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.catalog.type` | `catalog/*.properties` | FE, BE | required |  | novarocks-iceberg | Explicit writable REST or read-only Hive Metastore catalog |
| `iceberg.compression-codec` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.delete-after-commit-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.delete-schema-locations-fallback` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.domain-compaction-threshold` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.dynamic-filtering.wait-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.encryption.kms-type` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.encryption.plaintext-files-allowed-for-encrypted-tables` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.equality-deletes-blocks-hash-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `iceberg.experimental.extended-statistics.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `iceberg.expire-snapshots.min-retention` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Minimum snapshot expiration retention |
| `iceberg.expire_snapshots.min-retention` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.extended-statistics.collect-on-write` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.extended-statistics.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `iceberg.file-based-conflict-detection` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `iceberg.file-delete-threads` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.file-format` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.format-version` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.hive-catalog-name` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.hive-catalog.locking-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.idle-writer-min-file-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.incremental-refresh-enabled` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Enable incremental materialized-view refresh |
| `iceberg.materialized-views.hide-storage-table` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.materialized-views.refresh-max-snapshots-to-expire` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.materialized-views.refresh-snapshot-retention-period` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.materialized-views.storage-schema` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.max-commit-retry` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.max-open-sort-files` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.max-partitions-per-writer` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Maximum partitions per Iceberg writer |
| `iceberg.max-previous-versions` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.max-split-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.metadata-cache.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.metadata.parallelism` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.metadata.virtual-threads-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.minimum-assigned-split-weight` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.object-store-layout.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.parquet-footer-cache.memory.max-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.parquet-footer-cache.type` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.planning-threads` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.projection-pushdown-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.query-partition-filter-required` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.query-partition-filter-required-schemas` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.register-table-procedure.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.remove-orphan-files.min-retention` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Minimum orphan file retention |
| `iceberg.remove_orphan_files.min-retention` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.rest-catalog.case-insensitive-name-matching` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.case-insensitive-name-matching.cache-max-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.case-insensitive-name-matching.cache-ttl` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.max-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.connection-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.http-headers` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Initial REST request headers |
| `iceberg.rest-catalog.max-retries` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.metrics-reporting-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.nested-namespace-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.oauth2.credential` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Role-local REST OAuth2 client credential |
| `iceberg.rest-catalog.oauth2.scope` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Role-local REST OAuth2 scope |
| `iceberg.rest-catalog.oauth2.server-uri` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | REST OAuth2 token endpoint |
| `iceberg.rest-catalog.oauth2.token` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Role-local REST OAuth2 token |
| `iceberg.rest-catalog.oauth2.token-exchange-enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Exchange the role-local REST OAuth2 token |
| `iceberg.rest-catalog.oauth2.token-refresh-enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Refresh the role-local REST OAuth2 token |
| `iceberg.rest-catalog.parent-namespace` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `iceberg.rest-catalog.prefix` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Initial REST catalog prefix |
| `iceberg.rest-catalog.security` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Select the role-local REST authentication scheme |
| `iceberg.rest-catalog.server-assigned-table-location-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.session` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | REST session mode supports NONE |
| `iceberg.rest-catalog.session-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.sigv4-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `iceberg.rest-catalog.snapshot-loading-mode` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.socket-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `iceberg.rest-catalog.uri` | `catalog/*.properties` | FE, BE | required |  | novarocks-iceberg | REST endpoint for catalog control or credential vending |
| `iceberg.rest-catalog.vended-credentials-enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Acquire short-lived storage credentials from the REST catalog |
| `iceberg.rest-catalog.view-endpoints-enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Default REST view endpoint capability |
| `iceberg.rest-catalog.warehouse` | `catalog/*.properties` | FE | mapped |  | novarocks-iceberg | Initial REST warehouse |
| `iceberg.security` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Catalog security mode supports ALLOW_ALL |
| `iceberg.sorted-writing-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.sorted-writing.local-staging-path` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.split-manager-threads` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.table-statistics-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.target-max-file-size` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Target size of Iceberg data files |
| `iceberg.unique-table-location` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.use-file-size-from-metadata` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `iceberg.writer-sort-buffer-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `jmx.base-name` | `catalog/*.properties` | FE, BE | accepted-no-effect | observability | novarocks-server-application | Trino instrumentation |
| `parquet.experimental-optimized-writer.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `parquet.experimental.vectorized-decoding.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.fail-on-corrupted-statistics` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `parquet.footer-read-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.ignore-statistics` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.max-buffer-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.max-footer-read-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.max-merge-distance` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.max-page-read-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.max-read-block-row-count` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Maximum rows in a Parquet read block |
| `parquet.max-read-block-size` | `catalog/*.properties` | FE | supported |  | novarocks-iceberg | Maximum size of a Parquet read block |
| `parquet.optimized-nested-reader.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `parquet.optimized-reader.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `parquet.optimized-writer.enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `parquet.optimized-writer.validation-percentage` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `parquet.selected-positions-pushdown-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.small-file-threshold` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.use-bloom-filter` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.use-column-index` | `catalog/*.properties` | BE | supported |  | novarocks-iceberg | Use Parquet page indexes on execution nodes |
| `parquet.writer.batch-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.writer.block-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.writer.delta-length-byte-array-encoding-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.writer.page-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.writer.page-value-count` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.writer.row-group-max-row-count` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.writer.row-group-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `parquet.writer.validation-percentage` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `s3.application-id` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.auth-type` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.aws-access-key` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Role-local S3 access key |
| `s3.aws-secret-key` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Role-local S3 secret key |
| `s3.canned-acl` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.checksum-algorithm` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.chunked-encoding-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.connection-max-idle-time` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.connection-ttl` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.cross-region-access` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.endpoint` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | S3 service endpoint |
| `s3.exclusive-create` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `s3.expect-continue-enabled` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.external-id` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.http-proxy` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.http-proxy.non-proxy-hosts` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.http-proxy.password` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.http-proxy.preemptive-basic-auth` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.http-proxy.secure` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.http-proxy.username` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.iam-role` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.max-connections` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.max-error-retries` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.path-style-access` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Use path-style S3 requests |
| `s3.region` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | S3 region |
| `s3.requester-pays` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.retry-mode` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.role-session-name` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.security-mapping.enabled` | `catalog/*.properties` | FE, BE | supported |  | novarocks-iceberg | Provide an equivalent role-local S3 security mapping |
| `s3.signer-type` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.socket-connect-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.socket-read-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.socket-timeout` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.sse.customer-key` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.sse.kms-key-id` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.sse.type` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.storage-class` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.streaming.part-size` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.sts.endpoint` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.sts.region` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.tcp-keep-alive` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `s3.use-web-identity-token-credentials-provider` | `catalog/*.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `access-control.config-files` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Selects access control files |
| `adaptive-partial-aggregation.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `adaptive-partial-aggregation.min-rows` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `adaptive-partial-aggregation.unique-rows-ratio-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `aggregation-operator-unspill-memory-limit` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `analyzer.experimental-syntax-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `analyzer.max-grouping-sets` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `announcer.http-client.authentication.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.authentication.krb5.name-type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.authentication.krb5.principal` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.authentication.krb5.remote-service-name` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.authentication.krb5.service-principal-pattern` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.buffer-pool-type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.connect-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.destination-idle-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http-proxy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http-proxy.password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http-proxy.secure` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http-proxy.user` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http2.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http2.input-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http2.session-receive-window-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.http2.stream-receive-window-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.https.automatic-shared-secret` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.https.excluded-cipher` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.https.hostname-verification` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.https.included-cipher` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.idle-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.keep-alive-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.key-store-password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.key-store-path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.compression.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.flush-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.max-history` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.max-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.log.queue-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-connections` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http-client.max-connections-per-server` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-content-length` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-direct-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-heap-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-request-header-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-requests-queued-per-destination` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-response-content-length` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-response-header-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.max-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.min-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.read-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.record-request-complete` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.request-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.request-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.response-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.secure-random-algorithm` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.selector-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.socks-proxy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.strict-event-ordering` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.tcp-keep-alive-idle-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.timeout-concurrency` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.timeout-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.track-memory-allocations` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.trust-store-password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.trust-store-path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.use-blocking-connect` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http-client.use-virtual-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `announcer.http.authentication.krb5.config` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http.authentication.krb5.credential-cache` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http.authentication.krb5.keytab` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `announcer.http.authentication.krb5.use-canonical-hostname` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `arrayagg.implementation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `bootstrap.quiet` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `cache-manager.config-files` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Selects cache-manager files |
| `catalog-prune.http-client.authentication.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.authentication.krb5.name-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.authentication.krb5.principal` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.authentication.krb5.remote-service-name` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.authentication.krb5.service-principal-pattern` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.buffer-pool-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.connect-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.destination-idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http-proxy.password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http-proxy.secure` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http-proxy.user` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http2.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http2.input-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http2.session-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.http2.stream-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.https.automatic-shared-secret` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.https.excluded-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.https.hostname-verification` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.https.included-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.keep-alive-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.key-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.key-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.compression.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.flush-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.max-history` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.max-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.log.queue-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-connections` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http-client.max-connections-per-server` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-direct-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-heap-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-request-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-requests-queued-per-destination` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-response-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-response-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.max-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.min-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.read-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.record-request-complete` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.request-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.request-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.response-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.secure-random-algorithm` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.selector-count` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.socks-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.strict-event-ordering` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.tcp-keep-alive-idle-time` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.timeout-concurrency` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.timeout-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.track-memory-allocations` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.trust-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.trust-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.use-blocking-connect` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http-client.use-virtual-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog-prune.http.authentication.krb5.config` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http.authentication.krb5.credential-cache` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http.authentication.krb5.keytab` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog-prune.http.authentication.krb5.use-canonical-hostname` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `catalog.config-dir` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Directory of public static catalog definitions |
| `catalog.disabled-catalogs` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Public catalog names omitted from the static batch |
| `catalog.management` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Role catalog management source |
| `catalog.prune.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog.prune.update-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `catalog.store` | `config.properties` | FE | supported |  | novarocks-server-application | Dynamic catalog store used by the development frontend |
| `collect-plan-statistics-for-all-queries` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `colocated-joins-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `compiler.expression-cache-size` | `config.properties` | FE, BE | accepted-no-effect | performance | novarocks-server-application | Trino runtime compilation tuning |
| `compiler.interpreter-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `compiler.specialized-aggregation-loops` | `config.properties` | FE, BE | accepted-no-effect | performance | novarocks-server-application | Trino runtime compilation tuning |
| `coordinator` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Trino role checked against the selected NovaRocks role |
| `cpu-cost-weight` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `deprecated.disable-set-properties-security-check-for-create-ddl` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.group-by-uses-equal` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-arithmetic-decimal-operators` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `deprecated.legacy-catalog-roles` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `deprecated.legacy-char-to-varchar-coercion` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-join-using` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-map-subscript` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-order-by` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-row-field-ordinal-access` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-row-to-json-cast` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-system-pool-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-timestamp` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-unnest-array-rows` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-update-delete-implementation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.legacy-varchar-to-char-coercion` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `deprecated.omit-datetime-type-precision` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `deprecated.regex-library` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `direct-trino-client.fault-tolerant-execution-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `discovery.type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `discovery.uri` | `config.properties` | FE, BE | supported |  | novarocks-server-application | HTTP(S) discovery URI list; required for workers, optional on the coordinator |
| `dispatcher.forwarded-header` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `distributed-sort` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `driver.max-page-partitioning-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `driver.page-partitioning-buffer-pool-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering-max-per-driver-row-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering-max-per-driver-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering-range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.large-broadcast.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.large-broadcast.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.large-broadcast.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.large-broadcast.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.large-partitioned.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large-partitioned.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large-partitioned.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large-partitioned.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large.max-size-per-filter` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.large.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.max-size-per-filter` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.partitioned.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.partitioned.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.partitioned.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.partitioned.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `dynamic-filtering.service-thread-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-broadcast.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-broadcast.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-broadcast.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-broadcast.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-partitioned.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-partitioned.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-partitioned.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small-partitioned.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small.max-distinct-values-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small.max-size-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small.max-size-per-filter` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small.max-size-per-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-filtering.small.range-row-limit-per-driver` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `dynamic-row-filtering.selectivity-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `enable-coordinator-dynamic-filters-distribution` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `enable-dynamic-filtering` | `config.properties` | FE | supported |  | novarocks-server-application | Allow placement of dynamic filters in eligible queries |
| `enable-dynamic-row-filtering` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `enable-forced-exchange-below-group-id` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `enable-large-dynamic-filters` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `enable-stats-calculator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `event-listener.config-files` | `config.properties` | FE | supported |  | novarocks-server-application | Selects event listener files |
| `event.max-output-stage-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange-manager.config-file` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Selects the exchange manager file |
| `exchange.acknowledge-pages` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.client-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.compression-codec` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `exchange.compression-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.concurrent-request-multiplier` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.data-integrity-verification` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `exchange.deduplication-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.experimental.vectorized-serde.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `exchange.http-client.authentication.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.authentication.krb5.name-type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.authentication.krb5.principal` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.authentication.krb5.remote-service-name` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.authentication.krb5.service-principal-pattern` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.buffer-pool-type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.connect-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.destination-idle-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http-proxy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http-proxy.password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http-proxy.secure` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http-proxy.user` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http2.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http2.input-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http2.session-receive-window-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.http2.stream-receive-window-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.https.automatic-shared-secret` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.https.excluded-cipher` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.https.hostname-verification` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.https.included-cipher` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.idle-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.keep-alive-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.key-store-password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.key-store-path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.compression.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.flush-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.max-history` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.max-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.log.queue-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-connections` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http-client.max-connections-per-server` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-content-length` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-direct-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-heap-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-request-header-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-requests-queued-per-destination` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-response-content-length` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-response-header-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.max-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.min-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.read-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.record-request-complete` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.request-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.request-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.response-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.secure-random-algorithm` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.selector-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.socks-proxy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.strict-event-ordering` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.tcp-keep-alive-idle-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.timeout-concurrency` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.timeout-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.track-memory-allocations` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.trust-store-password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.trust-store-path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.use-blocking-connect` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http-client.use-virtual-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.http.authentication.krb5.config` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http.authentication.krb5.credential-cache` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http.authentication.krb5.keytab` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.http.authentication.krb5.use-canonical-hostname` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.max-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.max-error-duration` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.max-response-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `exchange.min-error-duration` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `exchange.page-buffer-client.max-callback-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `experimental-syntax-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.adaptive-filter-reordering.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `experimental.aggregation-operator-unspill-memory-limit` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.big-query-initial-hash-partitions` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.big-query-max-task-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.cluster-memory-manager-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.columnar-filter-evaluation.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `experimental.concurrent-startup` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `experimental.dynamic-filtering-max-per-driver-row-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.dynamic-filtering-max-per-driver-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.dynamic-filtering-refresh-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.enable-dynamic-filtering` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.enable-stats-calculator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `experimental.fault-tolerant-execution-force-preferred-write-partitioning-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.filter-and-project-min-output-page-row-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.filter-and-project-min-output-page-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.iterative-optimizer-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `experimental.late-materialization.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.max-concurrent-big-queries` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.max-queued-big-queries` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.max-spill-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `experimental.memory-revoking-target` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.memory-revoking-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.query-max-spill-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `experimental.reserved-pool-disabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.reserved-pool-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.resource-groups-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.spill-compression-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.spill-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.spill-encryption-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `experimental.spill-order-by` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.spill-window-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.spiller-max-used-space-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.spiller-spill-path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.spiller-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `experimental.thread-per-driver-scheduler-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `external-exchange-encryption-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `fast-inequality-joins` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `fault-tolerant-execution-adaptive-join-reordering-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-adaptive-join-reordering-min-size-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-adaptive-join-reordering-size-difference-ratio` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-adaptive-query-planning-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-growth-factor` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-growth-period` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-max` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-min` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-write-task-target-size-growth-factor` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-write-task-target-size-growth-period` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-write-task-target-size-max` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-arbitrary-distribution-write-task-target-size-min` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-coordinator-task-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution-eager-speculative-tasks-node-memory-overcommit` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution-eager-speculative-tasks-node_memory-overcommit` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution-exchange-encryption-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `fault-tolerant-execution-hash-distribution-compute-task-target-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-hash-distribution-compute-task-to-node-min-ratio` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-hash-distribution-write-task-target-max-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-hash-distribution-write-task-target-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-hash-distribution-write-task-to-node-min-ratio` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-max-partition-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-max-task-split-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-memory-requirement-increase-on-worker-crash-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution-min-partition-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-min-partition-count-for-write` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-min-source-stage-progress` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-partition-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-runtime-adaptive-partitioning-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-runtime-adaptive-partitioning-max-task-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-runtime-adaptive-partitioning-partition-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-small-stage-estimation-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-small-stage-estimation-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-small-stage-require-no-more-partitions` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-small-stage-source-size-multiplier` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-stage-estimation-for-eager-parent-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-standard-split-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-target-task-input-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `fault-tolerant-execution-target-task-split-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `fault-tolerant-execution-task-descriptor-storage-high-water-mark` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-task-descriptor-storage-low-water-mark` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-task-descriptor-storage-max-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `fault-tolerant-execution-task-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution-task-memory-estimation-quantile` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution-task-memory-growth-factor` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution-task-runtime-memory-estimation-overhead` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `fault-tolerant-execution.exchange-encryption-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `fault-tolerant-execution.memory-requirement-increase-on-worker-crash-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `filter-and-project-min-output-page-row-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `filter-and-project-min-output-page-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `force-spilling-join-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `hide-inaccessible-columns` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `histogram.implementation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.accept-queue-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.admin.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.admin.port` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.admin.threads.max` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.admin.threads.min` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.auth.users-file` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.authentication.allow-forwarded-https` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.authentication.allow-insecure-over-http` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Whether HTTP self-identification is permitted |
| `http-server.authentication.insecure.user-mapping.file` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.authentication.insecure.user-mapping.pattern` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.authentication.password.user-mapping.file` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Authentication, authorization, or internal trust |
| `http-server.authentication.password.user-mapping.pattern` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Authentication, authorization, or internal trust |
| `http-server.authentication.type` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Explicit HTTP authentication policy |
| `http-server.buffer-pool-type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.compression.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http.accept-queue-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http.acceptor-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http.enabled` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Required HTTP listener |
| `http-server.http.port` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Role HTTP port, with zero selecting an ephemeral port |
| `http-server.http.selector-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http2.input-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http2.max-concurrent-streams` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http2.session-receive-window-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http2.stream-idle-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.http2.stream-receive-window-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.https.enabled` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Whether public HTTPS was requested |
| `http-server.https.keystore.password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.ip` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.log.compression.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.log.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.log.immediate-flush` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.log.max-history` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.log.max-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.log.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.log.queue-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.log.retention-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `http-server.max-direct-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.max-heap-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.max-request-header-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.max-response-header-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.net.max-idle-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.notify-remote-async-errors` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.output-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.process-forwarded` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Policy for forwarded request headers |
| `http-server.show-stack-trace` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.stop-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.threads.max` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.threads.max-idle-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.threads.min` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http-server.track-memory-allocations` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http.include-exception-in-response` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `http.server.authentication.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `incremental-hash-array-load-factor.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `internal-communication.http2.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Authentication, authorization, or internal trust |
| `internal-communication.https.keystore.key` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Support TLS on the public HTTP endpoint |
| `internal-communication.https.keystore.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Support TLS on the public HTTP endpoint |
| `internal-communication.https.required` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Whether public HTTPS is required for internal communication |
| `internal-communication.https.truststore.key` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Support TLS on the public HTTP endpoint |
| `internal-communication.https.truststore.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Support TLS on the public HTTP endpoint |
| `internal-communication.jwt.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `internal-communication.kerberos.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `internal-communication.kerberos.use-canonical-hostname` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `internal-communication.shared-secret` | `config.properties` | FE, BE | required |  | novarocks-server-application | Role-local deployment trust input for RPC and worker announcements |
| `iterative-optimizer-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `jetty.auth.users-file` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.http.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.http.port` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.https.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.https.keystore.password` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.https.keystore.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.https.port` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.ip` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.log.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.log.retain-days` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.net.max-idle-time-ms` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.threads.max` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.threads.max-idle-time-ms` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.threads.min` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jmx.base-name` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `jmx.rmiregistry.port` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `jmx.rmiserver.hostname` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jmx.rmiserver.port` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `join-distribution-type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `join-max-broadcast-table-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `legacy.allow-set-view-authorization` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `legacy.materialized-view-grace-period` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `log.annotation-file` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `log.compression` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `log.console-format` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `log.enable-console` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Console log output |
| `log.format` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `log.legacy-implementation.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `log.levels-file` | `config.properties` | FE, BE | supported |  | novarocks-server-application | File specifying levels of individual loggers |
| `log.max-history` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `log.max-size` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Maximum active log file size |
| `log.max-size-in-bytes` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `log.max-total-size` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Total log size including retained files |
| `log.output-file` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `log.path` | `config.properties` | FE, BE | supported |  | novarocks-server-application | Console or rolling log destination |
| `management.user` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Support authenticated management impersonation |
| `management.user.https-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Support authenticated management impersonation |
| `max-memory-per-partition-writer` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `max-recursion-depth` | `config.properties` | FE | supported |  | novarocks-server-application | Maximum permitted recursive query depth |
| `max-spill-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `max-tasks-waiting-for-execution-per-query` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `max-tasks-waiting-for-node-per-query` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `max-tasks-waiting-for-node-per-stage` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-cost-weight` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `memory-manager.http-client.authentication.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.authentication.krb5.name-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.authentication.krb5.principal` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.authentication.krb5.remote-service-name` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.authentication.krb5.service-principal-pattern` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.buffer-pool-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.connect-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.destination-idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http-proxy.password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http-proxy.secure` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http-proxy.user` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http2.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http2.input-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http2.session-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.http2.stream-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.https.automatic-shared-secret` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.https.excluded-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.https.hostname-verification` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.https.included-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.keep-alive-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.key-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.key-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.compression.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.flush-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.max-history` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.max-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.log.queue-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-connections` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http-client.max-connections-per-server` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-direct-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-heap-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-request-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-requests-queued-per-destination` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-response-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-response-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.max-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.min-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.read-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.record-request-complete` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.request-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.request-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.response-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.secure-random-algorithm` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.selector-count` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.socks-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.strict-event-ordering` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.tcp-keep-alive-idle-time` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.timeout-concurrency` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.timeout-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.track-memory-allocations` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.trust-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.trust-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.use-blocking-connect` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http-client.use-virtual-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `memory-manager.http.authentication.krb5.config` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http.authentication.krb5.credential-cache` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http.authentication.krb5.keytab` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-manager.http.authentication.krb5.use-canonical-hostname` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `memory-revoking-target` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `memory-revoking-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `memory.heap-headroom-per-node` | `config.properties` | FE, BE | resource-protection (delete if unavailable) | resource-protection | novarocks-server-application | Reserve process headroom outside governed capacity |
| `metrics.jmx-object-names` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `multimapagg.implementation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `network-cost-weight` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `node-manager.http-client.authentication.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.authentication.krb5.name-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.authentication.krb5.principal` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.authentication.krb5.remote-service-name` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.authentication.krb5.service-principal-pattern` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.buffer-pool-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.connect-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.destination-idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http-proxy.password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http-proxy.secure` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http-proxy.user` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http2.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http2.input-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http2.session-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.http2.stream-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.https.automatic-shared-secret` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.https.excluded-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.https.hostname-verification` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.https.included-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.keep-alive-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.key-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.key-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.compression.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.flush-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.max-history` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.max-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.log.queue-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-connections` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http-client.max-connections-per-server` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-direct-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-heap-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-request-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-requests-queued-per-destination` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-response-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-response-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.max-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.min-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.read-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.record-request-complete` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.request-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.request-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.response-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.secure-random-algorithm` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.selector-count` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.socks-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.strict-event-ordering` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.tcp-keep-alive-idle-time` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.timeout-concurrency` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.timeout-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.track-memory-allocations` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.trust-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.trust-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.use-blocking-connect` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http-client.use-virtual-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-manager.http.authentication.krb5.config` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http.authentication.krb5.credential-cache` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http.authentication.krb5.keytab` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-manager.http.authentication.krb5.use-canonical-hostname` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-scheduler.allocator-type` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-scheduler.allowed-no-matching-node-period` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.cache-preferred-hosts-count` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.exhausted-node-wait-period` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.include-coordinator` | `config.properties` | FE | accepted-no-effect | performance | novarocks-server-application | Trino coordinator scheduling preference |
| `node-scheduler.location-aware-scheduling-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-scheduler.max-absolute-full-nodes-per-query` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-scheduler.max-adjusted-pending-splits-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.max-fraction-full-nodes-per-query` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-scheduler.max-pending-splits-per-node-per-stage` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.max-pending-splits-per-node-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.max-pending-splits-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.max-splits-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.max-unacknowledged-splits-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.min-candidates` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.min-pending-splits-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.multiple-tasks-per-node-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node-scheduler.network-topology` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.optimized-local-scheduling` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.policy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node-scheduler.splits-balancing-policy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.annotation-file` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.annotations` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.binary-spec` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.bind-ip` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.config-spec` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.environment` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.external-address` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.id` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.internal-address` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.internal-address-source` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.ip` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.location` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.pool` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.prefer-ipv6-address` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `openmetrics.jmx-object-names` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `optimizer.allow-unsafe-pushdown` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.complex-expression-pushdown.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.default-filter-factor-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.dictionary-aggregation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.distinct-aggregations-strategy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.enable-intermediate-aggregations` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.experimental-max-prefetched-information-schema-prefixes` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.filter-conjunction-independence-factor` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.force-single-node-output` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.ignore-downstream-preferences` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.ignore-stats-calculator-failures` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.iterative-rule-based-column-pruning` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `optimizer.join-multi-clause-independence-factor` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.join-partitioned-build-min-row-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.join-reordering-strategy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.mark-distinct-strategy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `optimizer.max-reordered-joins` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.merge-project-with-values` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.min-input-rows-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.min-input-size-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.non-estimatable-predicate-approximation.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.optimize-duplicate-insensitive-joins` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.optimize-hash-generation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `optimizer.optimize-metadata-queries` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.optimize-mixed-distinct-aggregations` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `optimizer.optimize-top-n-ranking` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.optimize-top-n-row-number` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.plan-with-table-node-partitioning` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.pre-aggregate-case-aggregations.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.predicate-pushdown-use-table-properties` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.prefer-partial-aggregation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.processing-optimization` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `optimizer.push-aggregation-through-join` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.push-aggregation-through-outer-join` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.push-filter-into-values-max-row-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.push-partial-aggregation-through-join` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.push-table-write-through-union` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.rewrite-filtering-semi-join-to-inner-join` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.skip-redundant-sort` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.table-scan-node-partitioning-min-bucket-to-task-ratio` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.use-cost-based-partitioning` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.use-exact-partitioning` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.use-legacy-window-filter-pushdown` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `optimizer.use-mark-distinct` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `optimizer.use-table-scan-node-partitioning` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `otel.tracing.baggage.allowed-keys` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `otel.tracing.baggage.max-value-length` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `otel.tracing.max-attribute-value-length` | `config.properties` | FE, BE | accepted-no-effect | observability | novarocks-server-application | Trino instrumentation |
| `otel.tracing.sampling-ratio` | `config.properties` | FE, BE | accepted-no-effect | observability | novarocks-server-application | Trino instrumentation |
| `pages-index.eager-compaction-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `parse-decimal-literals-as-double` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `password-authenticator.config-files` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Support Trino-compatible password authentication |
| `plugin.config-dir` | `config.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Catalog or object-store configuration |
| `plugin.dir` | `config.properties` | FE, BE | unsupported (delete explicit key) | security | novarocks-server-application | Use the providers registered by NovaRocks |
| `preferred-write-partitioning-min-number-of-partitions` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `protocol.spooling.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.spooling.encoding.compression.threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.spooling.encoding.json+lz4.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.spooling.encoding.json+zstd.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.spooling.encoding.json.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.spooling.unsupported-warning.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.v1.alternate-header-name` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.v1.prepared-statement-compression.length-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `protocol.v1.prepared-statement-compression.min-gain` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query-manager.initialization-required-workers` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query-manager.initialization-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query-manager.required-workers` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query-manager.required-workers-max-wait` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query-max-spill-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query-results.compression-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query-retry-attempts` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.client.timeout` | `config.properties` | FE | supported |  | novarocks-server-application | Idle Trino statement client timeout |
| `query.determine-partition-count-for-write-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.dispatcher-query-pool-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.execution-policy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.executor-pool-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.hash-partition-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.info-url-template` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.initial-hash-partitions` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.low-memory-killer.delay` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.low-memory-killer.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.low-memory-killer.policy` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `query.manager-executor-pool-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-age` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.max-concurrent-queries` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-cpu-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-execution-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-hash-partition-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-history` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-length` | `config.properties` | FE | supported |  | novarocks-server-application | Maximum SQL text length in UTF-16 code units |
| `query.max-memory` | `config.properties` | FE | resource-protection (delete if unavailable) | resource-protection | novarocks-server-application | Enforce query memory across execution processes |
| `query.max-memory-per-node` | `config.properties` | FE, BE | resource-protection (delete if unavailable) | resource-protection | novarocks-server-application | Provide a process-local query memory ledger for this role |
| `query.max-memory-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.max-output-data-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-pending-splits-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.max-planning-time` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-queued-queries` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-run-time` | `config.properties` | FE | supported |  | novarocks-server-application | Total time of a query after its effective session is fixed |
| `query.max-scan-physical-bytes` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-split-manager-callback-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-stage-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-state-machine-callback-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-total-memory` | `config.properties` | FE | resource-protection (delete if unavailable) | resource-protection | novarocks-server-application | Enforce combined query and revocable memory across execution processes |
| `query.max-total-memory-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.max-write-physical-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.max-writer-task-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.min-expire-age` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.min-hash-partition-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.min-hash-partition-count-for-write` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.min-schedule-split-batch-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.queue-config-file` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.remote-task.enable-adaptive-request-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.remote-task.guaranteed-splits-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.remote-task.max-callback-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.remote-task.max-consecutive-error-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.remote-task.max-error-duration` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.remote-task.max-request-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.remote-task.min-error-duration` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `query.remote-task.request-size-headroom` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.reported-rule-stats-limit` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.schedule-split-batch-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `query.stage-count-warning-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `re2j.dfa-retries` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `re2j.dfa-states-limit` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `redistribute-writes` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `regex-library` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `resource-group-manager` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `resources.reserved-system-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `retry-attempts` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `retry-delay-scale-factor` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `retry-initial-delay` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `retry-max-delay` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `retry-policy` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `retry-policy.allowed` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scale-writers` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `scheduler.http-client.authentication.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.authentication.krb5.name-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.authentication.krb5.principal` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.authentication.krb5.remote-service-name` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.authentication.krb5.service-principal-pattern` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.buffer-pool-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.connect-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.destination-idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http-proxy.password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http-proxy.secure` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http-proxy.user` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http2.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http2.input-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http2.session-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.http2.stream-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.https.automatic-shared-secret` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.https.excluded-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.https.hostname-verification` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.https.included-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.keep-alive-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.key-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.key-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.compression.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.flush-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.max-history` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.max-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.log.queue-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-connections` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http-client.max-connections-per-server` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-direct-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-heap-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-request-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-requests-queued-per-destination` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-response-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-response-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.max-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.min-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.read-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.record-request-complete` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.request-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.request-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.response-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.secure-random-algorithm` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.selector-count` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.socks-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.strict-event-ordering` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.tcp-keep-alive-idle-time` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.timeout-concurrency` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.timeout-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.track-memory-allocations` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.trust-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.trust-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.use-blocking-connect` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http-client.use-virtual-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `scheduler.http.authentication.krb5.config` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http.authentication.krb5.credential-cache` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http.authentication.krb5.keytab` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `scheduler.http.authentication.krb5.use-canonical-hostname` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `shutdown.grace-period` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `sink.max-broadcast-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `sink.max-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `sink.new-implementation` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `source-pages-validation-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `spatial-joins-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `spill-compression-codec` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `spill-compression-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `spill-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `spill-encryption-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `spill-order-by` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `spill-window-operator` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `spiller-max-used-space-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `spiller-spill-path` | `config.properties` | FE, BE | unsupported (delete explicit key) | persistence | novarocks-server-application | Spill storage location |
| `spiller-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `sql.default-catalog` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `sql.default-function-catalog` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `sql.default-function-schema` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `sql.default-schema` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `sql.forced-session-time-zone` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `sql.path` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `statistics-precalculation-for-pushdown.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `task-retry-attempts-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.client.timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.concurrency` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.cpu-timer-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.driver-timeout-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.http-notification-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.http-response-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.http-timeout-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.info-refresh-max-wait` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.info-update-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.info.max-age` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.initial-splits-per-node` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.interrupt-stuck-split-tasks-detection-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.interrupt-stuck-split-tasks-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.interrupt-stuck-split-tasks-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.interrupt-stuck-split-tasks-warning-threshold` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.legacy-scheduling-behavior` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.level-absolute-priority` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.level-time-multiplier` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.low-memory-killer.policy` | `config.properties` | FE, BE | unsupported (delete explicit key) | resource-protection | novarocks-server-application | Resource limits or memory accounting |
| `task.max-drivers-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.max-index-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.max-local-exchange-buffer-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.max-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.max-partial-aggregation-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.max-partial-top-n-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.max-worker-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.max-writer-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.min-drivers` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.min-drivers-per-task` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.min-writer-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.operator-pre-allocated-memory` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.partitioned-writer-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.per-operator-cpu-timer-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.scale-writers.enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.scale-writers.max-writer-count` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.scale-writers.max-writer-memory-percentage` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.shard.max-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.share-index-loading` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.split-concurrency-adjustment-interval` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.statistics-cpu-timer-enabled` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `task.status-refresh-max-wait` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.task-notification-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.task-yield-threads` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.termination-timeout` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `task.verbose-stats` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `tracing.enabled` | `config.properties` | FE, BE | accepted-no-effect | observability | novarocks-server-application | Trino instrumentation |
| `tracing.sampling-ratio` | `config.properties` | FE, BE | accepted-no-effect | observability | novarocks-server-application | Trino instrumentation |
| `transaction.idle-check-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `transaction.idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `transaction.max-finishing-concurrency` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `use-preferred-write-partitioning` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Optimizer property requires a per-key impact decision |
| `warning-collector.max-warnings` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `web-ui.authentication.type` | `config.properties` | FE | unsupported (delete explicit key) | security | novarocks-server-application | Authentication or TLS configuration |
| `web-ui.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `web-ui.legacy.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `web-ui.preview.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `web-ui.session-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `web-ui.shared-secret` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.authentication.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.authentication.krb5.name-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.authentication.krb5.principal` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.authentication.krb5.remote-service-name` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.authentication.krb5.service-principal-pattern` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.buffer-pool-type` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.connect-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.destination-idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http-proxy.password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http-proxy.secure` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http-proxy.user` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http2.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http2.input-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http2.session-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.http2.stream-receive-window-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.https.automatic-shared-secret` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.https.excluded-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.https.hostname-verification` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.https.included-cipher` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.idle-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.keep-alive-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.key-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.key-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.compression.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.enabled` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.flush-interval` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.max-history` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.max-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.log.queue-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-connections` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http-client.max-connections-per-server` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-direct-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-heap-memory` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-request-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-requests-queued-per-destination` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-response-content-length` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-response-header-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.max-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.min-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.read-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.record-request-complete` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.request-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.request-timeout` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.response-buffer-size` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.secure-random-algorithm` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.selector-count` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.socks-proxy` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.strict-event-ordering` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.tcp-keep-alive-idle-time` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.timeout-concurrency` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.timeout-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.track-memory-allocations` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.trust-store-password` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.trust-store-path` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.use-blocking-connect` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http-client.use-virtual-threads` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `worker-info.http.authentication.krb5.config` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http.authentication.krb5.credential-cache` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http.authentication.krb5.keytab` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `worker-info.http.authentication.krb5.use-canonical-hostname` | `config.properties` | FE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `writer-min-size` | `config.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `writer-scaling-min-data-processed` | `config.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Query or SQL behavior |
| `http-server.ip` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `jetty.ip` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | Retired key or legacy setter without an exact mapping |
| `node.annotation-file` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.annotations` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.binary-spec` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.bind-ip` | `node.properties` | FE, BE | supported |  | novarocks-server-application | Address for role listeners |
| `node.config-spec` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.data-dir` | `node.properties` | FE, BE | supported |  | novarocks-server-application | Launcher data directory |
| `node.environment` | `node.properties` | FE, BE | required |  | novarocks-server-application | Deployment environment |
| `node.external-address` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.id` | `node.properties` | FE, BE | supported |  | novarocks-server-application | Deployment node identity |
| `node.internal-address` | `node.properties` | FE, BE | supported |  | novarocks-server-application | Address advertised by the role |
| `node.internal-address-source` | `node.properties` | FE, BE | supported |  | novarocks-server-application | Automatic node address source |
| `node.ip` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.location` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.pool` | `node.properties` | FE, BE | unsupported (delete explicit key) | unclassified | novarocks-server-application | This Trino setting has no declaration |
| `node.prefer-ipv6-address` | `node.properties` | FE, BE | supported |  | novarocks-server-application | Preferred address family |
| `novarocks.application.state-store-policy.max-attempts` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Attempts |
| `novarocks.application.state-store-policy.operation-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.catalog.skip-catalogs` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Literal catalog names skipped by NovaRocks |
| `novarocks.cluster.backend-announce-initial-backoff-ms` | `novarocks.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Remove this key; worker announcements use a fixed 5-second cadence and coordinators retain registrations for 30 seconds |
| `novarocks.cluster.backend-announce-interval-ms` | `novarocks.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Remove this key; worker announcements use a fixed 5-second cadence and coordinators retain registrations for 30 seconds |
| `novarocks.cluster.backend-announce-lease-ttl-ms` | `novarocks.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Remove this key; worker announcements use a fixed 5-second cadence and coordinators retain registrations for 30 seconds |
| `novarocks.cluster.backend-announce-max-backoff-ms` | `novarocks.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Remove this key; worker announcements use a fixed 5-second cadence and coordinators retain registrations for 30 seconds |
| `novarocks.cluster.heartbeat-interval-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.cluster.heartbeat-timeout-retries` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.internal-communication.advertise-control-port` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Advertised BE RPC control port |
| `novarocks.internal-communication.advertise-port` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Advertised RPC port |
| `novarocks.internal-communication.bind-ip` | `novarocks.properties` | BE | supported |  | novarocks-server-application | RPC bind address |
| `novarocks.internal-communication.control-port` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Worker RPC Control listen port, default 9081 |
| `novarocks.internal-communication.frontend-endpoint` | `novarocks.properties` | FE, BE | unsupported (delete explicit key) | result-semantics | novarocks-server-application | Remove this key and set discovery.uri in the worker config.properties to the coordinator's primary HTTP(S) endpoint |
| `novarocks.internal-communication.port` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Worker RPC Data listen port, default 9080 |
| `novarocks.internal-communication.tls.certificate-chain-path` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Worker RPC listener certificate chain path, required in PEM mode |
| `novarocks.internal-communication.tls.private-key-path` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Worker RPC listener private key path, required in PEM mode |
| `novarocks.internal-communication.tls.trust-roots-path` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | RPC client trust roots path, required in PEM mode |
| `novarocks.internal-communication.transport` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | RPC transport |
| `novarocks.local-client.default-time-zone` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Default SQL time zone |
| `novarocks.local-client.port` | `novarocks.properties` | FE | required |  | novarocks-server-application | Loopback SQL port |
| `novarocks.local-client.user` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Loopback SQL user |
| `novarocks.public-source.http-server.http.port` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.node.bind-ip` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.node.environment` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.node.id` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.node.internal-address` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.novarocks.internal-communication.bind-ip` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.novarocks.internal-communication.control-port` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.novarocks.internal-communication.port` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.public-source.novarocks.local-client.port` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Authorize an exact whole-value reference for a published field |
| `novarocks.runtime.cache.page-cache-capacity` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.cache.page-cache-enable` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Boolean |
| `novarocks.runtime.cache.page-cache-evict-probability` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Percentage |
| `novarocks.runtime.cache.parquet-meta-cache-enable` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Boolean |
| `novarocks.runtime.cache.parquet-meta-cache-ttl-seconds` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Seconds |
| `novarocks.runtime.cache.parquet-page-cache-enable` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Boolean |
| `novarocks.runtime.catalog-bind-failed-retention-ms` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.catalog-bind-max-failed` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.catalog-bind-provider-max-concurrent` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.catalog-bind-provider-min-interval-ms` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.catalog-bind-transient-retry-cooldown-ms` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.catalog-materialization-attempt-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.catalog-materialization-max-inflight` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.catalog-materialization-retry-initial-backoff-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.catalog-materialization-retry-max-backoff-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.catalog-prune-interval-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.catalog-prune-max-inflight` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.catalog-prune-rpc-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.connector-split-initial-dynamic-filter-wait-cap-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.data-runtime-max-blocking-threads` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.data-runtime-worker-threads` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.exchange-floating-slots` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.exchange-instance-floor-slots` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.exchange-instance-max-slots` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.exchange-io-max-inflight-bytes` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.exchange-max-transmit-batched-bytes` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.exchange-stream-window` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.exchange-transport-timeout-ms` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.execution-services.sink-io-max-blocking-threads` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.execution-services.sink-io-worker-threads` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.capacity-wait-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.frontend-workload.client-result-all-objects-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.frontend-workload.concurrency-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.control-inflight-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.control-ready-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.internal-result-all-objects-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.frontend-workload.internal-result-positions` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.joint-progress-turn-budget` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.logical-participation-admission-issue-capacity` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.logical-participation-establish-capacity` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.logical-remote-cleanup-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.frontend-workload.logical-replacement-reservation-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.frontend-workload.logical-rows-delivery-capacity` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.obligation-records-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.old-attempts-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.old-attempts-per-work` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.planning-idle-keepalive-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.frontend-workload.query-history.max-age-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds of client query history |
| `novarocks.runtime.frontend-workload.query-history.max-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes of client query history |
| `novarocks.runtime.frontend-workload.restarts-per-work` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.retired-backing-recheck-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.frontend-workload.scope-records-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.unknown-creates-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.frontend-workload.waiting-limit` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.internal-communication-ingress.control-request-max-bytes` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.internal-communication-ingress.control-response-max-bytes` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.internal-communication-ingress.control-running` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.internal-communication-ingress.control-waiting` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.internal-communication-ingress.control-worker-threads` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.internal-communication-ingress.max-blocking-threads` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.internal-communication-ingress.ordinary-running` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.internal-communication-ingress.ordinary-waiting` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.internal-communication-ingress.worker-threads` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.io-coalesce-read-enable` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Boolean |
| `novarocks.runtime.io-coalesce-read-max-buffer-size` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.io-coalesce-read-max-distance-size` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.local-exchange-buffer-mem-limit-per-driver` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.local-exchange-max-buffered-rows` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.mem-limit` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Process memory bound |
| `novarocks.runtime.memory.capacity-bytes` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.memory.control-bytes` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.operator-buffer-chunks` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.optimizer-query-mem-limit-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.participation-lease-max-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.participation-lease-min-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.pipeline-exec-thread-pool-thread-num` | `novarocks.properties` | FE, BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.prefetch-input-bytes-per-stream` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.prefetch-max-candidates` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.prefetch-pause-release-ms` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.prefetch-progress-bucket-ms` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.prefetch-rearm-ms` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.query-blocking-queue-capacity` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.query-blocking-worker-threads` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.query-control-pre-start-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.query-control-task-update-retry-error-duration-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.query-control-task-update-retry-initial-backoff-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.query-control-task-update-retry-max-backoff-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.query-control-task-update-rpc-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.result-retained-bytes-per-process` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.result-retained-bytes-per-root` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.root-result-producer-positions` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.root-result-producer-stack-bytes` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.root-result-producer-threads` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.runtime-filter-scan-wait-time-ms-override` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.runtime-filter-wait-timeout-ms-override` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.scan-io-max-blocking-threads` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.scan-io-worker-threads` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.scan-range-process-window` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.scan-range-queue-capacity` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.scan-range-source-window` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-backend-max-queued-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.task-backend-max-queued-operations` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-dispatch-control-permits` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-dispatch-create-permits` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-dispatch-lifecycle-permits` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-dispatch-update-permits` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-max-active-tasks-per-backend` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-max-tasks-per-participation` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-operation-batch-target-encoded-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.task-operation-create-wait-cap-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.task-operation-max-batch-items` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-operation-queue-residence-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.task-operation-update-wait-cap-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.runtime.task-preparation-max-bytes` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.task-preparation-max-tasks` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-preparation-max-tasks-per-participation` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-preparation-max-workers` | `novarocks.properties` | BE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-query-backend-max-queued-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.runtime.task-query-backend-max-queued-operations` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.runtime.task-status-subscription-error-budget` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Count |
| `novarocks.server.frontend-cleanup-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.server.frontend-drain-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.state-store.cluster-id` | `novarocks.properties` | FE | supported |  | novarocks-server-application | SQLite cluster ID |
| `novarocks.state-store.limits.max-key-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.state-store.limits.max-page-size` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Items |
| `novarocks.state-store.limits.max-transaction-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.state-store.limits.max-transaction-operations` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Operations |
| `novarocks.state-store.limits.max-value-bytes` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Bytes |
| `novarocks.state-store.limits.transaction-timeout-ms` | `novarocks.properties` | FE | supported |  | novarocks-server-application | Milliseconds |
| `novarocks.state-store.path` | `novarocks.properties` | FE | supported |  | novarocks-server-application | SQLite database file |
| `hms.warehouse` | `novarocks/catalog-extensions/*.properties` | FE | required |  | novarocks-iceberg | Hive warehouse |
| `iceberg.rest.allowed-credential-origins` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | Additional literal origins that may receive role-local REST credentials |
| `iceberg.rest.server-routing-headers` | `novarocks/catalog-extensions/*.properties` | FE | supported |  | novarocks-iceberg | Permitted server-supplied REST routing header names |
| `iceberg.rest.view-storage-table.enabled` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | REST view storage table capability |
| `novarocks.publication.evidence-timeout-ms` | `novarocks/catalog-extensions/*.properties` | FE | supported |  | novarocks-iceberg | REST publication evidence timeout in milliseconds |
| `s3.credential-source` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | Select the role-local ECS RAM credential source |
| `s3.data.scope-prefixes-file` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | Literal scope file for Iceberg data access |
| `s3.metadata.scope-prefixes-file` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | Literal scope file for Iceberg metadata access |
| `s3.role-name` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | ECS RAM role name |
| `s3.session-token` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | Role-local S3 session token |
| `s3.storage-protocol` | `novarocks/catalog-extensions/*.properties` | FE, BE | supported |  | novarocks-iceberg | Literal S3 or native OSS storage protocol shared by all roles |
| `paimon.catalog.type` | `novarocks/catalog/*.properties` | FE, BE | required |  | novarocks-paimon | Resume Paimon reads when paimon-rust and its readers support Arrow 60 and zstd 0.14 (ADR-0204) |
| `warehouse` | `novarocks/catalog/*.properties` | FE, BE | required |  | novarocks-paimon | Resume Paimon reads when paimon-rust and its readers support Arrow 60 and zstd 0.14 (ADR-0204) |
