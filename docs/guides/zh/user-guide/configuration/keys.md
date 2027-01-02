# 按键查部署配置

[配置文件](README.md) · [完整支持矩阵](config-support.md) · [怎样判断生效条件](lookup.md)

声明角色列只列出程序声明。显式设置前先查生效条件，例如 [`query.max-memory-per-node`](lookup.md#声明角色和允许设置的角色) 只允许在 BE 配置。部分键只接受关闭状态。明确拒绝或接受后无效果的键请查完整矩阵。本页由文档工具生成。

## `catalog/*.properties`

| 键 | 声明角色 | 状态 |
|---|---|---|
| [`connector.name`](connector-keys.md#connectorname) | coordinator, worker | required |
| [`fs.azure.enabled`](../storage/properties.md#fsazureenabled) | coordinator, worker | supported |
| [`fs.cache.enabled`](../storage/properties.md#fscacheenabled) | coordinator, worker | supported |
| [`fs.gcs.enabled`](../storage/properties.md#fsgcsenabled) | coordinator, worker | supported |
| [`fs.hadoop.enabled`](../storage/properties.md#fshadoopenabled) | coordinator, worker | supported |
| [`fs.local.enabled`](../storage/properties.md#fslocalenabled) | coordinator, worker | supported |
| [`fs.native-s3.enabled`](../storage/properties.md#fsnative-s3enabled) | coordinator, worker | mapped |
| [`fs.s3.enabled`](../storage/properties.md#fss3enabled) | coordinator, worker | supported |
| [`fs.s3.enabled`](../storage/properties.md#fss3enabled) | coordinator, worker | supported |
| [`hive.domain-compaction-threshold`](connector-keys.md#hivedomain-compaction-threshold) | coordinator, worker | supported |
| [`hive.dynamic-filtering-probe-blocking-timeout`](connector-keys.md#hivedynamic-filtering-probe-blocking-timeout) | coordinator, worker | mapped |
| [`hive.dynamic-filtering.wait-timeout`](connector-keys.md#hivedynamic-filteringwait-timeout) | coordinator, worker | supported |
| [`hive.file-status-cache-expire-time`](connector-keys.md#hivefile-status-cache-expire-time) | coordinator, worker | supported |
| [`hive.file-status-cache-size`](connector-keys.md#hivefile-status-cache-size) | coordinator, worker | mapped |
| [`hive.file-status-cache-tables`](connector-keys.md#hivefile-status-cache-tables) | coordinator, worker | supported |
| [`hive.file-status-cache.excluded-tables`](connector-keys.md#hivefile-status-cacheexcluded-tables) | coordinator, worker | supported |
| [`hive.file-status-cache.max-retained-size`](connector-keys.md#hivefile-status-cachemax-retained-size) | coordinator, worker | supported |
| [`hive.iceberg-catalog-name`](connector-keys.md#hiveiceberg-catalog-name) | coordinator, worker | supported |
| [`hive.ignore-absent-partitions`](connector-keys.md#hiveignore-absent-partitions) | coordinator, worker | supported |
| [`hive.ignore-corrupted-statistics`](connector-keys.md#hiveignore-corrupted-statistics) | coordinator, worker | supported |
| [`hive.max-outstanding-splits`](connector-keys.md#hivemax-outstanding-splits) | coordinator, worker | supported |
| [`hive.max-outstanding-splits-size`](connector-keys.md#hivemax-outstanding-splits-size) | coordinator, worker | supported |
| [`hive.max-partitions-for-eager-load`](connector-keys.md#hivemax-partitions-for-eager-load) | coordinator, worker | supported |
| [`hive.max-partitions-per-scan`](connector-keys.md#hivemax-partitions-per-scan) | coordinator, worker | supported |
| [`hive.max-split-iterator-threads`](connector-keys.md#hivemax-split-iterator-threads) | coordinator, worker | supported |
| [`hive.max-split-size`](connector-keys.md#hivemax-split-size) | coordinator, worker | supported |
| [`hive.max-splits-per-second`](connector-keys.md#hivemax-splits-per-second) | coordinator, worker | supported |
| [`hive.metastore`](connector-keys.md#hivemetastore) | coordinator, worker | supported |
| [`hive.metastore-cache-maximum-size`](connector-keys.md#hivemetastore-cache-maximum-size) | coordinator, worker | supported |
| [`hive.metastore-cache-ttl`](connector-keys.md#hivemetastore-cache-ttl) | coordinator, worker | supported |
| [`hive.metastore-cache.cache-missing`](connector-keys.md#hivemetastore-cachecache-missing) | coordinator, worker | supported |
| [`hive.metastore-cache.cache-missing-partitions`](connector-keys.md#hivemetastore-cachecache-missing-partitions) | coordinator, worker | supported |
| [`hive.metastore-cache.cache-missing-stats`](connector-keys.md#hivemetastore-cachecache-missing-stats) | coordinator, worker | supported |
| [`hive.metastore-cache.cache-partitions`](connector-keys.md#hivemetastore-cachecache-partitions) | coordinator, worker | supported |
| [`hive.metastore-refresh-interval`](connector-keys.md#hivemetastore-refresh-interval) | coordinator, worker | supported |
| [`hive.metastore-refresh-max-threads`](connector-keys.md#hivemetastore-refresh-max-threads) | coordinator, worker | supported |
| [`hive.metastore-stats-cache-ttl`](connector-keys.md#hivemetastore-stats-cache-ttl) | coordinator, worker | supported |
| [`hive.metastore-timeout`](connector-keys.md#hivemetastore-timeout) | coordinator, worker | mapped |
| [`hive.metastore.authentication.type`](connector-keys.md#hivemetastoreauthenticationtype) | coordinator, worker | supported |
| [`hive.metastore.authentication.type`](connector-keys.md#hivemetastoreauthenticationtype) | coordinator | supported |
| [`hive.metastore.glue.aws-access-key`](connector-keys.md#hivemetastoreglueaws-access-key) | coordinator | supported |
| [`hive.metastore.glue.aws-secret-key`](connector-keys.md#hivemetastoreglueaws-secret-key) | coordinator | supported |
| [`hive.metastore.glue.catalogid`](connector-keys.md#hivemetastoregluecatalogid) | coordinator | supported |
| [`hive.metastore.glue.default-warehouse-dir`](connector-keys.md#hivemetastoregluedefault-warehouse-dir) | coordinator | supported |
| [`hive.metastore.glue.endpoint-url`](connector-keys.md#hivemetastoreglueendpoint-url) | coordinator | supported |
| [`hive.metastore.glue.external-id`](connector-keys.md#hivemetastoreglueexternal-id) | coordinator | supported |
| [`hive.metastore.glue.iam-role`](connector-keys.md#hivemetastoreglueiam-role) | coordinator | supported |
| [`hive.metastore.glue.max-connections`](connector-keys.md#hivemetastoregluemax-connections) | coordinator | supported |
| [`hive.metastore.glue.max-error-retries`](connector-keys.md#hivemetastoregluemax-error-retries) | coordinator | supported |
| [`hive.metastore.glue.pin-client-to-current-region`](connector-keys.md#hivemetastoregluepin-client-to-current-region) | coordinator | supported |
| [`hive.metastore.glue.region`](connector-keys.md#hivemetastoreglueregion) | coordinator | supported |
| [`hive.metastore.glue.skip-archive`](connector-keys.md#hivemetastoreglueskip-archive) | coordinator | supported |
| [`hive.metastore.glue.sts.endpoint`](connector-keys.md#hivemetastoregluestsendpoint) | coordinator | supported |
| [`hive.metastore.glue.sts.region`](connector-keys.md#hivemetastoregluestsregion) | coordinator | supported |
| [`hive.metastore.glue.use-web-identity-token-credentials-provider`](connector-keys.md#hivemetastoreglueuse-web-identity-token-credentials-provider) | coordinator | supported |
| [`hive.metastore.impersonation-enabled`](connector-keys.md#hivemetastoreimpersonation-enabled) | coordinator, worker | mapped |
| [`hive.metastore.partition-batch-size.max`](connector-keys.md#hivemetastorepartition-batch-sizemax) | coordinator, worker | supported |
| [`hive.metastore.partition-batch-size.min`](connector-keys.md#hivemetastorepartition-batch-sizemin) | coordinator, worker | supported |
| [`hive.metastore.thrift.assume-canonical-partition-keys`](connector-keys.md#hivemetastorethriftassume-canonical-partition-keys) | coordinator, worker | supported |
| [`hive.metastore.thrift.catalog-name`](connector-keys.md#hivemetastorethriftcatalog-name) | coordinator, worker | supported |
| [`hive.metastore.thrift.catalog-name`](connector-keys.md#hivemetastorethriftcatalog-name) | coordinator | supported |
| [`hive.metastore.thrift.client.backoff-scale-factor`](connector-keys.md#hivemetastorethriftclientbackoff-scale-factor) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.backoff-scale-factor`](connector-keys.md#hivemetastorethriftclientbackoff-scale-factor) | coordinator | supported |
| [`hive.metastore.thrift.client.connect-timeout`](connector-keys.md#hivemetastorethriftclientconnect-timeout) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.connect-timeout`](connector-keys.md#hivemetastorethriftclientconnect-timeout) | coordinator | supported |
| [`hive.metastore.thrift.client.max-backoff-delay`](connector-keys.md#hivemetastorethriftclientmax-backoff-delay) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.max-backoff-delay`](connector-keys.md#hivemetastorethriftclientmax-backoff-delay) | coordinator | supported |
| [`hive.metastore.thrift.client.max-retries`](connector-keys.md#hivemetastorethriftclientmax-retries) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.max-retries`](connector-keys.md#hivemetastorethriftclientmax-retries) | coordinator | supported |
| [`hive.metastore.thrift.client.max-retry-time`](connector-keys.md#hivemetastorethriftclientmax-retry-time) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.max-retry-time`](connector-keys.md#hivemetastorethriftclientmax-retry-time) | coordinator | supported |
| [`hive.metastore.thrift.client.min-backoff-delay`](connector-keys.md#hivemetastorethriftclientmin-backoff-delay) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.min-backoff-delay`](connector-keys.md#hivemetastorethriftclientmin-backoff-delay) | coordinator | supported |
| [`hive.metastore.thrift.client.read-timeout`](connector-keys.md#hivemetastorethriftclientread-timeout) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.read-timeout`](connector-keys.md#hivemetastorethriftclientread-timeout) | coordinator | supported |
| [`hive.metastore.thrift.client.ssl.enabled`](connector-keys.md#hivemetastorethriftclientsslenabled) | coordinator, worker | supported |
| [`hive.metastore.thrift.client.ssl.enabled`](connector-keys.md#hivemetastorethriftclientsslenabled) | coordinator | supported |
| [`hive.metastore.thrift.client.ssl.key`](connector-keys.md#hivemetastorethriftclientsslkey) | coordinator | supported |
| [`hive.metastore.thrift.client.ssl.key`](connector-keys.md#hivemetastorethriftclientsslkey) | coordinator | supported |
| [`hive.metastore.thrift.client.ssl.key-password`](connector-keys.md#hivemetastorethriftclientsslkey-password) | coordinator | supported |
| [`hive.metastore.thrift.client.ssl.key-password`](connector-keys.md#hivemetastorethriftclientsslkey-password) | coordinator | supported |
| [`hive.metastore.thrift.client.ssl.trust-certificate`](connector-keys.md#hivemetastorethriftclientssltrust-certificate) | coordinator | supported |
| [`hive.metastore.thrift.client.ssl.trust-certificate`](connector-keys.md#hivemetastorethriftclientssltrust-certificate) | coordinator | supported |
| [`hive.metastore.thrift.impersonation.enabled`](connector-keys.md#hivemetastorethriftimpersonationenabled) | coordinator, worker | supported |
| [`hive.metastore.thrift.use-spark-table-statistics-fallback`](connector-keys.md#hivemetastorethriftuse-spark-table-statistics-fallback) | coordinator, worker | supported |
| [`hive.metastore.uri`](connector-keys.md#hivemetastoreuri) | coordinator, worker | required |
| [`hive.metastore.uri`](connector-keys.md#hivemetastoreuri) | coordinator | required |
| [`hive.metastore.username`](connector-keys.md#hivemetastoreusername) | coordinator | supported |
| [`hive.metastore.username`](connector-keys.md#hivemetastoreusername) | coordinator | supported |
| [`hive.minimum-assigned-split-weight`](connector-keys.md#hiveminimum-assigned-split-weight) | coordinator, worker | supported |
| [`hive.parquet.max-split-size`](connector-keys.md#hiveparquetmax-split-size) | coordinator, worker | supported |
| [`hive.parquet.time-zone`](connector-keys.md#hiveparquettime-zone) | coordinator, worker | supported |
| [`hive.parquet.use-column-names`](connector-keys.md#hiveparquetuse-column-names) | coordinator, worker | supported |
| [`hive.partition-projection-enabled`](connector-keys.md#hivepartition-projection-enabled) | coordinator, worker | supported |
| [`hive.partition-statistics-sample-size`](connector-keys.md#hivepartition-statistics-sample-size) | coordinator, worker | supported |
| [`hive.per-transaction-file-status-cache-maximum-size`](connector-keys.md#hiveper-transaction-file-status-cache-maximum-size) | coordinator, worker | mapped |
| [`hive.per-transaction-file-status-cache.max-retained-size`](connector-keys.md#hiveper-transaction-file-status-cachemax-retained-size) | coordinator, worker | supported |
| [`hive.per-transaction-metastore-cache-maximum-size`](connector-keys.md#hiveper-transaction-metastore-cache-maximum-size) | coordinator, worker | supported |
| [`hive.projection-pushdown-enabled`](connector-keys.md#hiveprojection-pushdown-enabled) | coordinator, worker | supported |
| [`hive.query-partition-filter-required`](connector-keys.md#hivequery-partition-filter-required) | coordinator, worker | supported |
| [`hive.query-partition-filter-required-schemas`](connector-keys.md#hivequery-partition-filter-required-schemas) | coordinator, worker | supported |
| [`hive.recursive-directories`](connector-keys.md#hiverecursive-directories) | coordinator, worker | supported |
| [`hive.s3-glacier-filter`](connector-keys.md#hives3-glacier-filter) | coordinator, worker | supported |
| [`hive.s3.storage-class-filter`](connector-keys.md#hives3storage-class-filter) | coordinator, worker | mapped |
| [`hive.security`](connector-keys.md#hivesecurity) | coordinator, worker | supported |
| [`hive.size-based-split-weights-enabled`](connector-keys.md#hivesize-based-split-weights-enabled) | coordinator, worker | supported |
| [`hive.split-loader-concurrency`](connector-keys.md#hivesplit-loader-concurrency) | coordinator, worker | supported |
| [`hive.table-statistics-enabled`](connector-keys.md#hivetable-statistics-enabled) | coordinator, worker | supported |
| [`hive.timestamp-precision`](connector-keys.md#hivetimestamp-precision) | coordinator, worker | supported |
| [`iceberg.add-files-procedure.enabled`](connector-keys.md#icebergadd-files-procedureenabled) | coordinator | supported |
| [`iceberg.catalog.type`](connector-keys.md#icebergcatalogtype) | coordinator, worker | required |
| [`iceberg.compression-codec`](connector-keys.md#icebergcompression-codec) | coordinator | supported |
| [`iceberg.delete-after-commit-enabled`](connector-keys.md#icebergdelete-after-commit-enabled) | coordinator | supported |
| [`iceberg.dynamic-filtering.wait-timeout`](connector-keys.md#icebergdynamic-filteringwait-timeout) | coordinator | supported |
| [`iceberg.expire-snapshots.min-retention`](connector-keys.md#icebergexpire-snapshotsmin-retention) | coordinator | supported |
| [`iceberg.extended-statistics.collect-on-write`](connector-keys.md#icebergextended-statisticscollect-on-write) | coordinator | supported |
| [`iceberg.glue.cache-table-metadata`](connector-keys.md#iceberggluecache-table-metadata) | coordinator | supported |
| [`iceberg.hive-catalog-name`](connector-keys.md#iceberghive-catalog-name) | coordinator | supported |
| [`iceberg.incremental-refresh-enabled`](connector-keys.md#icebergincremental-refresh-enabled) | coordinator | supported |
| [`iceberg.materialized-views.refresh-max-snapshots-to-expire`](connector-keys.md#icebergmaterialized-viewsrefresh-max-snapshots-to-expire) | coordinator | supported |
| [`iceberg.materialized-views.refresh-snapshot-retention-period`](connector-keys.md#icebergmaterialized-viewsrefresh-snapshot-retention-period) | coordinator | supported |
| [`iceberg.max-commit-retry`](connector-keys.md#icebergmax-commit-retry) | coordinator | supported |
| [`iceberg.max-partitions-per-writer`](connector-keys.md#icebergmax-partitions-per-writer) | coordinator | supported |
| [`iceberg.max-previous-versions`](connector-keys.md#icebergmax-previous-versions) | coordinator | supported |
| [`iceberg.metadata-cache.enabled`](../storage/properties.md#icebergmetadata-cacheenabled) | coordinator, worker | supported |
| [`iceberg.metadata.parallelism`](connector-keys.md#icebergmetadataparallelism) | coordinator | supported |
| [`iceberg.object-store-layout.enabled`](connector-keys.md#icebergobject-store-layoutenabled) | coordinator | supported |
| [`iceberg.planning-threads`](connector-keys.md#icebergplanning-threads) | coordinator | supported |
| [`iceberg.query-partition-filter-required`](connector-keys.md#icebergquery-partition-filter-required) | coordinator | supported |
| [`iceberg.query-partition-filter-required-schemas`](connector-keys.md#icebergquery-partition-filter-required-schemas) | coordinator | supported |
| [`iceberg.register-table-procedure.enabled`](catalogs.md#icebergregister-table-procedureenabled) | coordinator | supported |
| [`iceberg.remove-orphan-files.min-retention`](connector-keys.md#icebergremove-orphan-filesmin-retention) | coordinator | supported |
| [`iceberg.rest-catalog.case-insensitive-name-matching`](connector-keys.md#icebergrest-catalogcase-insensitive-name-matching) | coordinator | supported |
| [`iceberg.rest-catalog.case-insensitive-name-matching.cache-max-size`](connector-keys.md#icebergrest-catalogcase-insensitive-name-matchingcache-max-size) | coordinator | supported |
| [`iceberg.rest-catalog.case-insensitive-name-matching.cache-ttl`](connector-keys.md#icebergrest-catalogcase-insensitive-name-matchingcache-ttl) | coordinator | supported |
| [`iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled`](connector-keys.md#icebergrest-catalogcase-insensitive-name-matchingnamespace-cacheenabled) | coordinator | supported |
| [`iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.max-size`](connector-keys.md#icebergrest-catalogcase-insensitive-name-matchingnamespace-cachemax-size) | coordinator | supported |
| [`iceberg.rest-catalog.connection-timeout`](connector-keys.md#icebergrest-catalogconnection-timeout) | coordinator, worker | supported |
| [`iceberg.rest-catalog.http-headers`](connector-keys.md#icebergrest-cataloghttp-headers) | coordinator | supported |
| [`iceberg.rest-catalog.max-retries`](connector-keys.md#icebergrest-catalogmax-retries) | coordinator, worker | supported |
| [`iceberg.rest-catalog.nested-namespace-enabled`](connector-keys.md#icebergrest-catalognested-namespace-enabled) | coordinator | supported |
| [`iceberg.rest-catalog.oauth2.credential`](connector-keys.md#icebergrest-catalogoauth2credential) | coordinator, worker | supported |
| [`iceberg.rest-catalog.oauth2.scope`](connector-keys.md#icebergrest-catalogoauth2scope) | coordinator, worker | supported |
| [`iceberg.rest-catalog.oauth2.server-uri`](connector-keys.md#icebergrest-catalogoauth2server-uri) | coordinator, worker | supported |
| [`iceberg.rest-catalog.oauth2.token`](connector-keys.md#icebergrest-catalogoauth2token) | coordinator, worker | supported |
| [`iceberg.rest-catalog.oauth2.token-exchange-enabled`](connector-keys.md#icebergrest-catalogoauth2token-exchange-enabled) | coordinator, worker | supported |
| [`iceberg.rest-catalog.oauth2.token-refresh-enabled`](connector-keys.md#icebergrest-catalogoauth2token-refresh-enabled) | coordinator, worker | supported |
| [`iceberg.rest-catalog.prefix`](connector-keys.md#icebergrest-catalogprefix) | coordinator | supported |
| [`iceberg.rest-catalog.security`](connector-keys.md#icebergrest-catalogsecurity) | coordinator, worker | supported |
| [`iceberg.rest-catalog.server-assigned-table-location-enabled`](connector-keys.md#icebergrest-catalogserver-assigned-table-location-enabled) | coordinator | supported |
| [`iceberg.rest-catalog.session`](connector-keys.md#icebergrest-catalogsession) | coordinator, worker | supported |
| [`iceberg.rest-catalog.session-timeout`](connector-keys.md#icebergrest-catalogsession-timeout) | coordinator, worker | supported |
| [`iceberg.rest-catalog.signing-name`](connector-keys.md#icebergrest-catalogsigning-name) | coordinator, worker | supported |
| [`iceberg.rest-catalog.socket-timeout`](connector-keys.md#icebergrest-catalogsocket-timeout) | coordinator, worker | supported |
| [`iceberg.rest-catalog.uri`](connector-keys.md#icebergrest-cataloguri) | coordinator, worker | required |
| [`iceberg.rest-catalog.vended-credentials-enabled`](connector-keys.md#icebergrest-catalogvended-credentials-enabled) | coordinator, worker | supported |
| [`iceberg.rest-catalog.view-endpoints-enabled`](connector-keys.md#icebergrest-catalogview-endpoints-enabled) | coordinator, worker | supported |
| [`iceberg.rest-catalog.warehouse`](connector-keys.md#icebergrest-catalogwarehouse) | coordinator | mapped |
| [`iceberg.security`](connector-keys.md#icebergsecurity) | coordinator, worker | supported |
| [`iceberg.sorted-writing-enabled`](connector-keys.md#icebergsorted-writing-enabled) | coordinator | supported |
| [`iceberg.split-manager-threads`](connector-keys.md#icebergsplit-manager-threads) | coordinator | supported |
| [`iceberg.table-statistics-enabled`](connector-keys.md#icebergtable-statistics-enabled) | coordinator | supported |
| [`iceberg.target-max-file-size`](connector-keys.md#icebergtarget-max-file-size) | coordinator | supported |
| [`iceberg.unique-table-location`](connector-keys.md#icebergunique-table-location) | coordinator | supported |
| [`parquet.footer-read-size`](connector-keys.md#parquetfooter-read-size) | coordinator, worker | supported |
| [`parquet.ignore-statistics`](connector-keys.md#parquetignore-statistics) | coordinator, worker | supported |
| [`parquet.max-buffer-size`](connector-keys.md#parquetmax-buffer-size) | coordinator, worker | supported |
| [`parquet.max-footer-read-size`](connector-keys.md#parquetmax-footer-read-size) | coordinator, worker | supported |
| [`parquet.max-merge-distance`](connector-keys.md#parquetmax-merge-distance) | coordinator, worker | supported |
| [`parquet.max-page-read-size`](connector-keys.md#parquetmax-page-read-size) | coordinator, worker | supported |
| [`parquet.max-read-block-row-count`](connector-keys.md#parquetmax-read-block-row-count) | coordinator, worker | supported |
| [`parquet.max-read-block-row-count`](connector-keys.md#parquetmax-read-block-row-count) | coordinator | supported |
| [`parquet.max-read-block-size`](connector-keys.md#parquetmax-read-block-size) | coordinator, worker | supported |
| [`parquet.max-read-block-size`](connector-keys.md#parquetmax-read-block-size) | coordinator | supported |
| [`parquet.small-file-threshold`](connector-keys.md#parquetsmall-file-threshold) | coordinator, worker | supported |
| [`parquet.use-bloom-filter`](connector-keys.md#parquetuse-bloom-filter) | coordinator, worker | supported |
| [`parquet.use-column-index`](connector-keys.md#parquetuse-column-index) | coordinator, worker | supported |
| [`parquet.use-column-index`](connector-keys.md#parquetuse-column-index) | worker | supported |
| [`s3.auth-type`](../storage/properties.md#s3auth-type) | coordinator, worker | supported |
| [`s3.auth-type`](../storage/properties.md#s3auth-type) | coordinator, worker | supported |
| [`s3.aws-access-key`](../storage/properties.md#s3aws-access-key) | coordinator, worker | supported |
| [`s3.aws-access-key`](../storage/properties.md#s3aws-access-key) | coordinator, worker | supported |
| [`s3.aws-secret-key`](../storage/properties.md#s3aws-secret-key) | coordinator, worker | supported |
| [`s3.aws-secret-key`](../storage/properties.md#s3aws-secret-key) | coordinator, worker | supported |
| [`s3.cross-region-access`](../storage/properties.md#s3cross-region-access) | coordinator, worker | supported |
| [`s3.endpoint`](../storage/properties.md#s3endpoint) | coordinator, worker | supported |
| [`s3.endpoint`](../storage/properties.md#s3endpoint) | coordinator, worker | supported |
| [`s3.external-id`](../storage/properties.md#s3external-id) | coordinator, worker | supported |
| [`s3.external-id`](../storage/properties.md#s3external-id) | coordinator, worker | supported |
| [`s3.iam-role`](../storage/properties.md#s3iam-role) | coordinator, worker | supported |
| [`s3.iam-role`](../storage/properties.md#s3iam-role) | coordinator, worker | supported |
| [`s3.path-style-access`](../storage/properties.md#s3path-style-access) | coordinator, worker | supported |
| [`s3.path-style-access`](../storage/properties.md#s3path-style-access) | coordinator, worker | supported |
| [`s3.region`](../storage/properties.md#s3region) | coordinator, worker | supported |
| [`s3.region`](../storage/properties.md#s3region) | coordinator, worker | supported |
| [`s3.role-session-name`](../storage/properties.md#s3role-session-name) | coordinator, worker | supported |
| [`s3.role-session-name`](../storage/properties.md#s3role-session-name) | coordinator, worker | supported |
| [`s3.security-mapping.enabled`](../storage/properties.md#s3security-mappingenabled) | coordinator, worker | supported |
| [`s3.sts.endpoint`](../storage/properties.md#s3stsendpoint) | coordinator, worker | supported |
| [`s3.sts.endpoint`](../storage/properties.md#s3stsendpoint) | coordinator, worker | supported |
| [`s3.sts.region`](../storage/properties.md#s3stsregion) | coordinator, worker | supported |
| [`s3.sts.region`](../storage/properties.md#s3stsregion) | coordinator, worker | supported |
| [`security.config-file`](connector-keys.md#securityconfig-file) | coordinator, worker | supported |
| [`security.config-file`](connector-keys.md#securityconfig-file) | coordinator | required |
| [`security.json-pointer`](connector-keys.md#securityjson-pointer) | coordinator, worker | supported |
| [`security.json-pointer`](connector-keys.md#securityjson-pointer) | coordinator | supported |
| [`security.refresh-period`](connector-keys.md#securityrefresh-period) | coordinator, worker | supported |
| [`security.refresh-period`](connector-keys.md#securityrefresh-period) | coordinator | supported |

## `config.properties`

| 键 | 声明角色 | 状态 |
|---|---|---|
| [`access-control.config-files`](http-keys.md#access-controlconfig-files) | coordinator, worker | supported |
| [`cache-manager.config-files`](http-keys.md#cache-managerconfig-files) | coordinator, worker | supported |
| [`catalog.config-dir`](node-keys.md#catalogconfig-dir) | coordinator, worker | supported |
| [`catalog.disabled-catalogs`](node-keys.md#catalogdisabled-catalogs) | coordinator, worker | supported |
| [`catalog.management`](node-keys.md#catalogmanagement) | coordinator, worker | supported |
| [`catalog.store`](node-keys.md#catalogstore) | coordinator | supported |
| [`coordinator`](node-keys.md#coordinator) | coordinator, worker | supported |
| [`discovery.uri`](node-keys.md#discoveryuri) | coordinator, worker | supported |
| [`distributed-sort`](query-keys.md#distributed-sort) | coordinator, worker | supported |
| [`driver.max-page-partitioning-buffer-size`](query-keys.md#drivermax-page-partitioning-buffer-size) | worker | supported |
| [`enable-dynamic-filtering`](query-keys.md#enable-dynamic-filtering) | coordinator | supported |
| [`event-listener.config-files`](http-keys.md#event-listenerconfig-files) | coordinator | supported |
| [`exchange-manager.config-file`](http-keys.md#exchange-managerconfig-file) | coordinator, worker | supported |
| [`exchange.http-client.max-content-length`](query-keys.md#exchangehttp-clientmax-content-length) | worker | supported |
| [`exchange.http-client.max-response-content-length`](query-keys.md#exchangehttp-clientmax-response-content-length) | worker | supported |
| [`exchange.max-buffer-size`](query-keys.md#exchangemax-buffer-size) | worker | supported |
| [`exchange.max-response-size`](query-keys.md#exchangemax-response-size) | worker | supported |
| [`hide-inaccessible-columns`](session-usage.md#hide-inaccessible-columns) | coordinator | supported |
| [`http-server.authentication.allow-insecure-over-http`](http-keys.md#http-serverauthenticationallow-insecure-over-http) | coordinator, worker | supported |
| [`http-server.authentication.insecure.user-mapping.file`](http-keys.md#http-serverauthenticationinsecureuser-mappingfile) | coordinator, worker | supported |
| [`http-server.authentication.insecure.user-mapping.pattern`](http-keys.md#http-serverauthenticationinsecureuser-mappingpattern) | coordinator, worker | supported |
| [`http-server.authentication.jwt.key-file`](http-keys.md#http-serverauthenticationjwtkey-file) | coordinator, worker | supported |
| [`http-server.authentication.jwt.principal-field`](http-keys.md#http-serverauthenticationjwtprincipal-field) | coordinator, worker | supported |
| [`http-server.authentication.jwt.required-audience`](http-keys.md#http-serverauthenticationjwtrequired-audience) | coordinator, worker | supported |
| [`http-server.authentication.jwt.required-issuer`](http-keys.md#http-serverauthenticationjwtrequired-issuer) | coordinator, worker | supported |
| [`http-server.authentication.jwt.user-mapping.file`](http-keys.md#http-serverauthenticationjwtuser-mappingfile) | coordinator, worker | supported |
| [`http-server.authentication.jwt.user-mapping.pattern`](http-keys.md#http-serverauthenticationjwtuser-mappingpattern) | coordinator, worker | supported |
| [`http-server.authentication.oauth2.access-token-issuer`](http-keys.md#http-serverauthenticationoauth2access-token-issuer) | coordinator | supported |
| [`http-server.authentication.oauth2.additional-audiences`](http-keys.md#http-serverauthenticationoauth2additional-audiences) | coordinator | supported |
| [`http-server.authentication.oauth2.audience`](http-keys.md#http-serverauthenticationoauth2audience) | coordinator | supported |
| [`http-server.authentication.oauth2.auth-url`](http-keys.md#http-serverauthenticationoauth2auth-url) | coordinator | supported |
| [`http-server.authentication.oauth2.challenge-timeout`](http-keys.md#http-serverauthenticationoauth2challenge-timeout) | coordinator | supported |
| [`http-server.authentication.oauth2.client-id`](http-keys.md#http-serverauthenticationoauth2client-id) | coordinator | required |
| [`http-server.authentication.oauth2.client-secret`](http-keys.md#http-serverauthenticationoauth2client-secret) | coordinator | required |
| [`http-server.authentication.oauth2.domain-hint`](http-keys.md#http-serverauthenticationoauth2domain-hint) | coordinator | supported |
| [`http-server.authentication.oauth2.end-session-url`](http-keys.md#http-serverauthenticationoauth2end-session-url) | coordinator | supported |
| [`http-server.authentication.oauth2.issuer`](http-keys.md#http-serverauthenticationoauth2issuer) | coordinator | required |
| [`http-server.authentication.oauth2.jwks-url`](http-keys.md#http-serverauthenticationoauth2jwks-url) | coordinator | supported |
| [`http-server.authentication.oauth2.jwt-type`](http-keys.md#http-serverauthenticationoauth2jwt-type) | coordinator | supported |
| [`http-server.authentication.oauth2.max-clock-skew`](http-keys.md#http-serverauthenticationoauth2max-clock-skew) | coordinator | supported |
| [`http-server.authentication.oauth2.oidc.discovery`](http-keys.md#http-serverauthenticationoauth2oidcdiscovery) | coordinator | supported |
| [`http-server.authentication.oauth2.oidc.discovery.timeout`](http-keys.md#http-serverauthenticationoauth2oidcdiscoverytimeout) | coordinator | supported |
| [`http-server.authentication.oauth2.oidc.use-userinfo-endpoint`](http-keys.md#http-serverauthenticationoauth2oidcuse-userinfo-endpoint) | coordinator | supported |
| [`http-server.authentication.oauth2.principal-field`](http-keys.md#http-serverauthenticationoauth2principal-field) | coordinator | supported |
| [`http-server.authentication.oauth2.refresh-tokens`](http-keys.md#http-serverauthenticationoauth2refresh-tokens) | coordinator | supported |
| [`http-server.authentication.oauth2.refresh-tokens.issued-token.audience`](http-keys.md#http-serverauthenticationoauth2refresh-tokensissued-tokenaudience) | coordinator | supported |
| [`http-server.authentication.oauth2.refresh-tokens.issued-token.issuer`](http-keys.md#http-serverauthenticationoauth2refresh-tokensissued-tokenissuer) | coordinator | supported |
| [`http-server.authentication.oauth2.refresh-tokens.issued-token.timeout`](http-keys.md#http-serverauthenticationoauth2refresh-tokensissued-tokentimeout) | coordinator | supported |
| [`http-server.authentication.oauth2.refresh-tokens.secret-key`](http-keys.md#http-serverauthenticationoauth2refresh-tokenssecret-key) | coordinator | supported |
| [`http-server.authentication.oauth2.scopes`](http-keys.md#http-serverauthenticationoauth2scopes) | coordinator | supported |
| [`http-server.authentication.oauth2.state-key`](http-keys.md#http-serverauthenticationoauth2state-key) | coordinator | supported |
| [`http-server.authentication.oauth2.token-url`](http-keys.md#http-serverauthenticationoauth2token-url) | coordinator | supported |
| [`http-server.authentication.oauth2.user-mapping.file`](http-keys.md#http-serverauthenticationoauth2user-mappingfile) | coordinator | supported |
| [`http-server.authentication.oauth2.user-mapping.pattern`](http-keys.md#http-serverauthenticationoauth2user-mappingpattern) | coordinator | supported |
| [`http-server.authentication.oauth2.userinfo-url`](http-keys.md#http-serverauthenticationoauth2userinfo-url) | coordinator | supported |
| [`http-server.authentication.password.user-mapping.file`](http-keys.md#http-serverauthenticationpassworduser-mappingfile) | coordinator, worker | supported |
| [`http-server.authentication.password.user-mapping.pattern`](http-keys.md#http-serverauthenticationpassworduser-mappingpattern) | coordinator, worker | supported |
| [`http-server.authentication.type`](http-keys.md#http-serverauthenticationtype) | coordinator, worker | supported |
| [`http-server.http.enabled`](http-keys.md#http-serverhttpenabled) | coordinator, worker | supported |
| [`http-server.http.port`](http-keys.md#http-serverhttpport) | coordinator, worker | supported |
| [`http-server.https.enabled`](http-keys.md#http-serverhttpsenabled) | coordinator, worker | supported |
| [`http-server.https.keystore.path`](http-keys.md#http-serverhttpskeystorepath) | coordinator, worker | supported |
| [`http-server.https.port`](http-keys.md#http-serverhttpsport) | coordinator, worker | supported |
| [`http-server.https.ssl-context.refresh-time`](http-keys.md#http-serverhttpsssl-contextrefresh-time) | coordinator, worker | supported |
| [`http-server.net.max-idle-time`](http-keys.md#http-servernetmax-idle-time) | coordinator, worker | supported |
| [`http-server.process-forwarded`](http-keys.md#http-serverprocess-forwarded) | coordinator, worker | supported |
| [`http.authentication.jwt.key-file`](http-keys.md#httpauthenticationjwtkey-file) | coordinator, worker | supported |
| [`http.authentication.jwt.required-audience`](http-keys.md#httpauthenticationjwtrequired-audience) | coordinator, worker | supported |
| [`http.authentication.jwt.required-issuer`](http-keys.md#httpauthenticationjwtrequired-issuer) | coordinator, worker | supported |
| [`internal-communication.https.required`](node-keys.md#internal-communicationhttpsrequired) | coordinator, worker | supported |
| [`internal-communication.shared-secret`](node-keys.md#internal-communicationshared-secret) | coordinator, worker | required |
| [`join-distribution-type`](session-usage.md#join-distribution-type) | coordinator | supported |
| [`join-max-broadcast-table-size`](session-usage.md#join-max-broadcast-table-size) | coordinator | supported |
| [`log.enable-console`](http-keys.md#logenable-console) | coordinator, worker | supported |
| [`log.levels-file`](http-keys.md#loglevels-file) | coordinator, worker | supported |
| [`log.max-size`](http-keys.md#logmax-size) | coordinator, worker | supported |
| [`log.max-total-size`](http-keys.md#logmax-total-size) | coordinator, worker | supported |
| [`log.output-file`](http-keys.md#logoutput-file) | coordinator, worker | supported |
| [`log.path`](http-keys.md#logpath) | coordinator, worker | supported |
| [`management.user`](http-keys.md#managementuser) | coordinator, worker | supported |
| [`management.user.https-enabled`](http-keys.md#managementuserhttps-enabled) | coordinator, worker | supported |
| [`max-recursion-depth`](query-keys.md#max-recursion-depth) | coordinator | supported |
| [`memory.heap-headroom-per-node`](query-keys.md#memoryheap-headroom-per-node) | worker | resource-protection (delete if unavailable) |
| [`node-scheduler.cache-preferred-hosts-count`](query-keys.md#node-schedulercache-preferred-hosts-count) | coordinator | supported |
| [`node-scheduler.optimized-local-scheduling`](query-keys.md#node-scheduleroptimized-local-scheduling) | coordinator, worker | supported |
| [`node.ip`](node-keys.md#nodeip) | coordinator, worker | supported |
| [`optimizer.join-reordering-strategy`](session-usage.md#optimizerjoin-reordering-strategy) | coordinator | supported |
| [`optimizer.max-reordered-joins`](session-usage.md#optimizermax-reordered-joins) | coordinator | supported |
| [`optimizer.optimize-metadata-queries`](session-usage.md#optimizeroptimize-metadata-queries) | coordinator, worker | supported |
| [`optimizer.optimize-top-n-ranking`](session-usage.md#optimizeroptimize-top-n-ranking) | coordinator, worker | supported |
| [`optimizer.optimize-top-n-row-number`](session-usage.md#optimizeroptimize-top-n-row-number) | coordinator, worker | supported |
| [`optimizer.rewrite-filtering-semi-join-to-inner-join`](session-usage.md#optimizerrewrite-filtering-semi-join-to-inner-join) | coordinator | supported |
| [`optimizer.skip-redundant-sort`](query-keys.md#optimizerskip-redundant-sort) | coordinator, worker | supported |
| [`password-authenticator.config-files`](http-keys.md#password-authenticatorconfig-files) | coordinator, worker | supported |
| [`plugin.config-dir`](node-keys.md#pluginconfig-dir) | coordinator, worker | supported |
| [`query-manager.required-workers`](query-keys.md#query-managerrequired-workers) | coordinator | supported |
| [`query-manager.required-workers-max-wait`](query-keys.md#query-managerrequired-workers-max-wait) | coordinator | supported |
| [`query.client.timeout`](query-keys.md#queryclienttimeout) | coordinator | supported |
| [`query.execution-policy`](query-keys.md#queryexecution-policy) | coordinator | supported |
| [`query.low-memory-killer.policy`](query-keys.md#querylow-memory-killerpolicy) | coordinator | supported |
| [`query.max-concurrent-queries`](query-keys.md#querymax-concurrent-queries) | coordinator | supported |
| [`query.max-history`](query-keys.md#querymax-history) | coordinator | supported |
| [`query.max-length`](query-keys.md#querymax-length) | coordinator | supported |
| [`query.max-memory`](query-keys.md#querymax-memory) | coordinator | resource-protection (delete if unavailable) |
| [`query.max-memory-per-node`](query-keys.md#querymax-memory-per-node) | coordinator, worker | resource-protection (delete if unavailable) |
| [`query.max-planning-time`](query-keys.md#querymax-planning-time) | coordinator | supported |
| [`query.max-queued-queries`](query-keys.md#querymax-queued-queries) | coordinator | supported |
| [`query.max-run-time`](query-keys.md#querymax-run-time) | coordinator | supported |
| [`query.max-total-memory`](query-keys.md#querymax-total-memory) | coordinator | resource-protection (delete if unavailable) |
| [`query.min-expire-age`](query-keys.md#querymin-expire-age) | coordinator | supported |
| [`query.remote-task.max-error-duration`](query-keys.md#queryremote-taskmax-error-duration) | coordinator | supported |
| [`query.reported-rule-stats-limit`](query-keys.md#queryreported-rule-stats-limit) | coordinator | supported |
| [`retry-policy`](query-keys.md#retry-policy) | coordinator | supported |
| [`shutdown.grace-period`](query-keys.md#shutdowngrace-period) | coordinator, worker | supported |
| [`sink.max-buffer-size`](query-keys.md#sinkmax-buffer-size) | worker | supported |
| [`sql.forced-session-time-zone`](query-keys.md#sqlforced-session-time-zone) | coordinator | supported |
| [`task.client.timeout`](query-keys.md#taskclienttimeout) | worker | supported |
| [`task.concurrency`](runtime-keys.md#taskconcurrency) | coordinator, worker | supported |
| [`task.cpu-timer-enabled`](query-keys.md#taskcpu-timer-enabled) | worker | supported |
| [`task.info-update-interval`](query-keys.md#taskinfo-update-interval) | coordinator | supported |
| [`task.info.max-age`](query-keys.md#taskinfomax-age) | worker | supported |
| [`task.max-drivers-per-task`](runtime-keys.md#taskmax-drivers-per-task) | coordinator, worker | supported |
| [`task.max-local-exchange-buffer-size`](query-keys.md#taskmax-local-exchange-buffer-size) | worker | supported |
| [`task.max-worker-threads`](runtime-keys.md#taskmax-worker-threads) | coordinator, worker | supported |
| [`task.per-operator-cpu-timer-enabled`](query-keys.md#taskper-operator-cpu-timer-enabled) | worker | supported |
| [`task.termination-timeout`](query-keys.md#tasktermination-timeout) | coordinator, worker | supported |
| [`web-ui.authentication.type`](http-keys.md#web-uiauthenticationtype) | coordinator | supported |
| [`web-ui.enabled`](http-keys.md#web-uienabled) | coordinator | supported |
| [`web-ui.session-timeout`](http-keys.md#web-uisession-timeout) | coordinator | supported |
| [`web-ui.shared-secret`](http-keys.md#web-uishared-secret) | coordinator | supported |
| [`web-ui.user`](http-keys.md#web-uiuser) | coordinator | supported |

## `node.properties`

| 键 | 声明角色 | 状态 |
|---|---|---|
| [`node.bind-ip`](node-keys.md#nodebind-ip) | coordinator, worker | supported |
| [`node.data-dir`](node-keys.md#nodedata-dir) | coordinator, worker | supported |
| [`node.environment`](node-keys.md#nodeenvironment) | coordinator, worker | required |
| [`node.id`](lookup.md#nodeid) | coordinator, worker | supported |
| [`node.internal-address`](node-keys.md#nodeinternal-address) | coordinator, worker | supported |
| [`node.internal-address-source`](node-keys.md#nodeinternal-address-source) | coordinator, worker | supported |
| [`node.ip`](node-keys.md#nodeip) | coordinator, worker | supported |
| [`node.prefer-ipv6-address`](node-keys.md#nodeprefer-ipv6-address) | coordinator, worker | supported |

## `novarocks.properties`

| 键 | 声明角色 | 状态 |
|---|---|---|
| [`novarocks.catalog.skip-catalogs`](node-keys.md#novarockscatalogskip-catalogs) | coordinator, worker | supported |
| [`novarocks.cluster.heartbeat-interval-ms`](node-keys.md#novarocksclusterheartbeat-interval-ms) | coordinator | supported |
| [`novarocks.cluster.heartbeat-timeout-retries`](node-keys.md#novarocksclusterheartbeat-timeout-retries) | coordinator | supported |
| [`novarocks.internal-communication.advertise-control-port`](node-keys.md#novarocksinternal-communicationadvertise-control-port) | worker | supported |
| [`novarocks.internal-communication.advertise-port`](node-keys.md#novarocksinternal-communicationadvertise-port) | worker | supported |
| [`novarocks.internal-communication.bind-ip`](node-keys.md#novarocksinternal-communicationbind-ip) | worker | supported |
| [`novarocks.internal-communication.control-port`](node-keys.md#novarocksinternal-communicationcontrol-port) | worker | supported |
| [`novarocks.internal-communication.port`](node-keys.md#novarocksinternal-communicationport) | worker | supported |
| [`novarocks.internal-communication.tls.certificate-chain-path`](node-keys.md#novarocksinternal-communicationtlscertificate-chain-path) | worker | supported |
| [`novarocks.internal-communication.tls.private-key-path`](node-keys.md#novarocksinternal-communicationtlsprivate-key-path) | worker | supported |
| [`novarocks.internal-communication.tls.trust-roots-path`](node-keys.md#novarocksinternal-communicationtlstrust-roots-path) | coordinator, worker | supported |
| [`novarocks.internal-communication.transport`](node-keys.md#novarocksinternal-communicationtransport) | coordinator, worker | supported |
| [`novarocks.public-source.http-server.http.port`](node-keys.md#novarockspublic-sourcehttp-serverhttpport) | coordinator, worker | supported |
| [`novarocks.public-source.http-server.https.port`](node-keys.md#novarockspublic-sourcehttp-serverhttpsport) | coordinator, worker | supported |
| [`novarocks.public-source.node.bind-ip`](node-keys.md#novarockspublic-sourcenodebind-ip) | coordinator, worker | supported |
| [`novarocks.public-source.node.environment`](node-keys.md#novarockspublic-sourcenodeenvironment) | coordinator, worker | supported |
| [`novarocks.public-source.node.id`](node-keys.md#novarockspublic-sourcenodeid) | coordinator, worker | supported |
| [`novarocks.public-source.node.internal-address`](node-keys.md#novarockspublic-sourcenodeinternal-address) | coordinator, worker | supported |
| [`novarocks.public-source.novarocks.internal-communication.bind-ip`](node-keys.md#novarockspublic-sourcenovarocksinternal-communicationbind-ip) | worker | supported |
| [`novarocks.public-source.novarocks.internal-communication.control-port`](node-keys.md#novarockspublic-sourcenovarocksinternal-communicationcontrol-port) | worker | supported |
| [`novarocks.public-source.novarocks.internal-communication.port`](node-keys.md#novarockspublic-sourcenovarocksinternal-communicationport) | worker | supported |
| [`novarocks.runtime.catalog-bind-failed-retention-ms`](runtime-keys.md#novarocksruntimecatalog-bind-failed-retention-ms) | worker | supported |
| [`novarocks.runtime.catalog-bind-max-failed`](runtime-keys.md#novarocksruntimecatalog-bind-max-failed) | worker | supported |
| [`novarocks.runtime.catalog-bind-provider-max-concurrent`](runtime-keys.md#novarocksruntimecatalog-bind-provider-max-concurrent) | worker | supported |
| [`novarocks.runtime.catalog-bind-provider-min-interval-ms`](runtime-keys.md#novarocksruntimecatalog-bind-provider-min-interval-ms) | worker | supported |
| [`novarocks.runtime.catalog-bind-transient-retry-cooldown-ms`](runtime-keys.md#novarocksruntimecatalog-bind-transient-retry-cooldown-ms) | worker | supported |
| [`novarocks.runtime.catalog-materialization-attempt-timeout-ms`](runtime-keys.md#novarocksruntimecatalog-materialization-attempt-timeout-ms) | coordinator | supported |
| [`novarocks.runtime.catalog-materialization-max-inflight`](runtime-keys.md#novarocksruntimecatalog-materialization-max-inflight) | coordinator | supported |
| [`novarocks.runtime.catalog-materialization-retry-initial-backoff-ms`](runtime-keys.md#novarocksruntimecatalog-materialization-retry-initial-backoff-ms) | coordinator | supported |
| [`novarocks.runtime.catalog-materialization-retry-max-backoff-ms`](runtime-keys.md#novarocksruntimecatalog-materialization-retry-max-backoff-ms) | coordinator | supported |
| [`novarocks.runtime.catalog-prune-interval-ms`](runtime-keys.md#novarocksruntimecatalog-prune-interval-ms) | coordinator | supported |
| [`novarocks.runtime.catalog-prune-max-inflight`](runtime-keys.md#novarocksruntimecatalog-prune-max-inflight) | coordinator | supported |
| [`novarocks.runtime.catalog-prune-rpc-timeout-ms`](runtime-keys.md#novarocksruntimecatalog-prune-rpc-timeout-ms) | coordinator | supported |
| [`novarocks.runtime.coordination-runtime-worker-threads`](runtime-keys.md#novarocksruntimecoordination-runtime-worker-threads) | coordinator, worker | supported |
| [`novarocks.runtime.coordinator-workload.logical-rows-delivery-capacity`](runtime-keys.md#novarocksruntimecoordinator-workloadlogical-rows-delivery-capacity) | coordinator | supported |
| [`novarocks.runtime.data-runtime-max-blocking-threads`](runtime-keys.md#novarocksruntimedata-runtime-max-blocking-threads) | coordinator, worker | supported |
| [`novarocks.runtime.data-runtime-worker-threads`](runtime-keys.md#novarocksruntimedata-runtime-worker-threads) | coordinator, worker | supported |
| [`novarocks.runtime.exchange-transport-timeout-ms`](runtime-keys.md#novarocksruntimeexchange-transport-timeout-ms) | worker | supported |
| [`novarocks.runtime.execution-services.sink-io-max-blocking-threads`](runtime-keys.md#novarocksruntimeexecution-servicessink-io-max-blocking-threads) | worker | supported |
| [`novarocks.runtime.execution-services.sink-io-worker-threads`](runtime-keys.md#novarocksruntimeexecution-servicessink-io-worker-threads) | worker | supported |
| [`novarocks.runtime.internal-communication-ingress.control-request-max-bytes`](runtime-keys.md#novarocksruntimeinternal-communication-ingresscontrol-request-max-bytes) | coordinator, worker | supported |
| [`novarocks.runtime.internal-communication-ingress.control-response-max-bytes`](runtime-keys.md#novarocksruntimeinternal-communication-ingresscontrol-response-max-bytes) | coordinator, worker | supported |
| [`novarocks.runtime.internal-communication-ingress.control-worker-threads`](runtime-keys.md#novarocksruntimeinternal-communication-ingresscontrol-worker-threads) | worker | supported |
| [`novarocks.runtime.internal-communication-ingress.max-blocking-threads`](runtime-keys.md#novarocksruntimeinternal-communication-ingressmax-blocking-threads) | coordinator, worker | supported |
| [`novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes`](runtime-keys.md#novarocksruntimeinternal-communication-ingressordinary-request-max-bytes) | coordinator, worker | supported |
| [`novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes`](runtime-keys.md#novarocksruntimeinternal-communication-ingressordinary-response-max-bytes) | coordinator, worker | supported |
| [`novarocks.runtime.internal-communication-ingress.worker-threads`](runtime-keys.md#novarocksruntimeinternal-communication-ingressworker-threads) | coordinator, worker | supported |
| [`novarocks.runtime.io-coalesce-read-enable`](runtime-keys.md#novarocksruntimeio-coalesce-read-enable) | coordinator, worker | supported |
| [`novarocks.runtime.io-coalesce-read-max-buffer-size`](runtime-keys.md#novarocksruntimeio-coalesce-read-max-buffer-size) | coordinator, worker | supported |
| [`novarocks.runtime.io-coalesce-read-max-distance-size`](runtime-keys.md#novarocksruntimeio-coalesce-read-max-distance-size) | coordinator, worker | supported |
| [`novarocks.runtime.mem-limit`](query-keys.md#novarocksruntimemem-limit) | coordinator, worker | supported |
| [`novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms`](runtime-keys.md#novarocksruntimemv-rewrite-index-reconciliation-interval-ms) | coordinator | supported |
| [`novarocks.runtime.optimizer-query-mem-limit-bytes`](query-keys.md#novarocksruntimeoptimizer-query-mem-limit-bytes) | coordinator | supported |
| [`novarocks.runtime.pipeline-exec-thread-pool-thread-num`](runtime-keys.md#novarocksruntimepipeline-exec-thread-pool-thread-num) | coordinator | supported |
| [`novarocks.runtime.prefetch-input-bytes-per-stream`](runtime-keys.md#novarocksruntimeprefetch-input-bytes-per-stream) | worker | supported |
| [`novarocks.runtime.prefetch-max-candidates`](runtime-keys.md#novarocksruntimeprefetch-max-candidates) | worker | supported |
| [`novarocks.runtime.prefetch-pause-release-ms`](runtime-keys.md#novarocksruntimeprefetch-pause-release-ms) | worker | supported |
| [`novarocks.runtime.prefetch-progress-bucket-ms`](runtime-keys.md#novarocksruntimeprefetch-progress-bucket-ms) | worker | supported |
| [`novarocks.runtime.prefetch-rearm-ms`](runtime-keys.md#novarocksruntimeprefetch-rearm-ms) | worker | supported |
| [`novarocks.runtime.query-control-pre-start-timeout-ms`](runtime-keys.md#novarocksruntimequery-control-pre-start-timeout-ms) | coordinator | supported |
| [`novarocks.runtime.query-control-task-update-retry-initial-backoff-ms`](runtime-keys.md#novarocksruntimequery-control-task-update-retry-initial-backoff-ms) | coordinator | supported |
| [`novarocks.runtime.query-control-task-update-retry-max-backoff-ms`](runtime-keys.md#novarocksruntimequery-control-task-update-retry-max-backoff-ms) | coordinator | supported |
| [`novarocks.runtime.query-control-task-update-rpc-timeout-ms`](runtime-keys.md#novarocksruntimequery-control-task-update-rpc-timeout-ms) | coordinator | supported |
| [`novarocks.runtime.scan-io-max-blocking-threads`](runtime-keys.md#novarocksruntimescan-io-max-blocking-threads) | worker | supported |
| [`novarocks.runtime.scan-io-worker-threads`](runtime-keys.md#novarocksruntimescan-io-worker-threads) | worker | supported |
| [`novarocks.runtime.scan-range-process-window`](runtime-keys.md#novarocksruntimescan-range-process-window) | worker | supported |
| [`novarocks.runtime.scan-range-queue-capacity`](runtime-keys.md#novarocksruntimescan-range-queue-capacity) | worker | supported |
| [`novarocks.runtime.scan-range-source-window`](runtime-keys.md#novarocksruntimescan-range-source-window) | worker | supported |
| [`novarocks.runtime.task-operation-create-wait-cap-ms`](runtime-keys.md#novarocksruntimetask-operation-create-wait-cap-ms) | coordinator | supported |
| [`novarocks.runtime.task-operation-update-wait-cap-ms`](runtime-keys.md#novarocksruntimetask-operation-update-wait-cap-ms) | coordinator | supported |
| [`novarocks.runtime.task-preparation-max-workers`](runtime-keys.md#novarocksruntimetask-preparation-max-workers) | worker | supported |
| [`novarocks.server.coordinator-cleanup-timeout-ms`](runtime-keys.md#novarocksservercoordinator-cleanup-timeout-ms) | coordinator | supported |
| [`novarocks.server.coordinator-drain-timeout-ms`](runtime-keys.md#novarocksservercoordinator-drain-timeout-ms) | coordinator | supported |

## `novarocks/catalog-extensions/*.properties`

| 键 | 声明角色 | 状态 |
|---|---|---|
| [`hms.warehouse`](connector-keys.md#hmswarehouse) | coordinator | required |
| [`iceberg.rest.allowed-credential-origins`](connector-keys.md#icebergrestallowed-credential-origins) | coordinator, worker | supported |
| [`iceberg.rest.server-routing-headers`](connector-keys.md#icebergrestserver-routing-headers) | coordinator | supported |
| [`iceberg.rest.view-storage-table.enabled`](connector-keys.md#icebergrestview-storage-tableenabled) | coordinator, worker | supported |
| [`novarocks.publication.evidence-timeout-ms`](connector-keys.md#novarockspublicationevidence-timeout-ms) | coordinator | supported |
| [`s3.credential-source`](../storage/properties.md#s3credential-source) | coordinator, worker | supported |
| [`s3.credential-source`](../storage/properties.md#s3credential-source) | coordinator, worker | supported |
| [`s3.data.scope-prefixes-file`](../storage/properties.md#s3datascope-prefixes-file) | coordinator, worker | supported |
| [`s3.data.scope-prefixes-file`](../storage/properties.md#s3datascope-prefixes-file) | coordinator, worker | supported |
| [`s3.metadata.scope-prefixes-file`](../storage/properties.md#s3metadatascope-prefixes-file) | coordinator, worker | supported |
| [`s3.metadata.scope-prefixes-file`](../storage/properties.md#s3metadatascope-prefixes-file) | coordinator, worker | supported |
| [`s3.role-name`](../storage/properties.md#s3role-name) | coordinator, worker | supported |
| [`s3.role-name`](../storage/properties.md#s3role-name) | coordinator, worker | supported |
| [`s3.session-token`](../storage/properties.md#s3session-token) | coordinator, worker | supported |
| [`s3.storage-protocol`](../storage/properties.md#s3storage-protocol) | coordinator, worker | supported |
| [`s3.storage-protocol`](../storage/properties.md#s3storage-protocol) | coordinator, worker | supported |

## `novarocks/catalog/*.properties`

| 键 | 声明角色 | 状态 |
|---|---|---|
| [`aggregation-pushdown.enabled`](connector-keys.md#aggregation-pushdownenabled) | coordinator, worker | supported |
| [`case-insensitive-name-matching`](connector-keys.md#case-insensitive-name-matching) | coordinator, worker | supported |
| [`case-insensitive-name-matching.cache-ttl`](connector-keys.md#case-insensitive-name-matchingcache-ttl) | coordinator, worker | supported |
| [`case-insensitive-name-matching.config-file`](connector-keys.md#case-insensitive-name-matchingconfig-file) | coordinator, worker | supported |
| [`case-insensitive-name-matching.config-file.refresh-period`](connector-keys.md#case-insensitive-name-matchingconfig-filerefresh-period) | coordinator, worker | supported |
| [`complex-expression-pushdown.enabled`](connector-keys.md#complex-expression-pushdownenabled) | coordinator, worker | supported |
| [`connection-credential-file`](connector-keys.md#connection-credential-file) | coordinator, worker | supported |
| [`connection-password`](connector-keys.md#connection-password) | coordinator, worker | supported |
| [`connection-url`](connector-keys.md#connection-url) | coordinator, worker | required |
| [`connection-user`](connector-keys.md#connection-user) | coordinator, worker | supported |
| [`credential-provider.type`](connector-keys.md#credential-providertype) | coordinator, worker | supported |
| [`decimal-default-scale`](connector-keys.md#decimal-default-scale) | coordinator, worker | supported |
| [`decimal-mapping`](connector-keys.md#decimal-mapping) | coordinator, worker | supported |
| [`decimal-rounding-mode`](connector-keys.md#decimal-rounding-mode) | coordinator, worker | supported |
| [`domain-compaction-threshold`](connector-keys.md#domain-compaction-threshold) | coordinator, worker | supported |
| [`dynamic-filtering.enabled`](connector-keys.md#dynamic-filteringenabled) | coordinator, worker | supported |
| [`dynamic-filtering.wait-timeout`](connector-keys.md#dynamic-filteringwait-timeout) | coordinator, worker | supported |
| [`experimental.join-pushdown.automatic.max-join-to-tables-ratio`](connector-keys.md#experimentaljoin-pushdownautomaticmax-join-to-tables-ratio) | coordinator, worker | supported |
| [`experimental.join-pushdown.automatic.max-table-size`](connector-keys.md#experimentaljoin-pushdownautomaticmax-table-size) | coordinator, worker | supported |
| [`fs.cache.enabled`](connector-keys.md#paimon-的-fscacheenabled) | coordinator, worker | supported |
| [`fs.s3.enabled`](connector-keys.md#paimon-的-fss3enabled) | coordinator, worker | supported |
| [`hive.metastore.thrift.catalog-name`](connector-keys.md#paimon-的-hivemetastorethriftcatalog-name) | coordinator, worker | supported |
| [`hive.metastore.uri`](connector-keys.md#paimon-的-hivemetastoreuri) | coordinator, worker | supported |
| [`hive.metastore.username`](connector-keys.md#paimon-的-hivemetastoreusername) | coordinator, worker | supported |
| [`insert.non-transactional-insert.enabled`](connector-keys.md#insertnon-transactional-insertenabled) | coordinator, worker | supported |
| [`jdbc-types-mapped-to-varchar`](connector-keys.md#jdbc-types-mapped-to-varchar) | coordinator, worker | supported |
| [`join-pushdown.enabled`](connector-keys.md#join-pushdownenabled) | coordinator, worker | supported |
| [`join-pushdown.strategy`](connector-keys.md#join-pushdownstrategy) | coordinator, worker | supported |
| [`merge.non-transactional-merge.enabled`](connector-keys.md#mergenon-transactional-mergeenabled) | coordinator, worker | supported |
| [`metadata.cache-maximum-size`](connector-keys.md#metadatacache-maximum-size) | coordinator, worker | supported |
| [`metadata.cache-missing`](connector-keys.md#metadatacache-missing) | coordinator, worker | supported |
| [`metadata.cache-ttl`](connector-keys.md#metadatacache-ttl) | coordinator, worker | supported |
| [`metadata.schemas.cache-ttl`](connector-keys.md#metadataschemascache-ttl) | coordinator, worker | supported |
| [`metadata.tables.cache-ttl`](connector-keys.md#metadatatablescache-ttl) | coordinator, worker | supported |
| [`mysql.auto-reconnect`](connector-keys.md#mysqlauto-reconnect) | coordinator, worker | supported |
| [`mysql.connection-timeout`](connector-keys.md#mysqlconnection-timeout) | coordinator, worker | supported |
| [`mysql.jdbc.use-information-schema`](connector-keys.md#mysqljdbcuse-information-schema) | coordinator, worker | supported |
| [`paimon.catalog.type`](connector-keys.md#paimoncatalogtype) | coordinator, worker | required |
| [`password-credential-name`](connector-keys.md#password-credential-name) | coordinator, worker | supported |
| [`query.comment-format`](connector-keys.md#querycomment-format) | coordinator, worker | supported |
| [`s3.aws-access-key`](connector-keys.md#paimon-的-s3aws-access-key) | coordinator, worker | supported |
| [`s3.aws-secret-key`](connector-keys.md#paimon-的-s3aws-secret-key) | coordinator, worker | supported |
| [`s3.endpoint`](connector-keys.md#paimon-的-s3endpoint) | coordinator, worker | supported |
| [`s3.path-style-access`](connector-keys.md#paimon-的-s3path-style-access) | coordinator, worker | supported |
| [`s3.region`](connector-keys.md#paimon-的-s3region) | coordinator, worker | supported |
| [`statistics.enabled`](connector-keys.md#statisticsenabled) | coordinator, worker | supported |
| [`topn-pushdown.enabled`](connector-keys.md#topn-pushdownenabled) | coordinator, worker | supported |
| [`unsupported-type-handling`](connector-keys.md#unsupported-type-handling) | coordinator, worker | supported |
| [`user-credential-name`](connector-keys.md#user-credential-name) | coordinator, worker | supported |
| [`warehouse`](connector-keys.md#warehouse) | coordinator, worker | required |
| [`write.batch-size`](connector-keys.md#writebatch-size) | coordinator, worker | supported |
| [`write.parallelism`](connector-keys.md#writeparallelism) | coordinator, worker | supported |

## `plugin properties`

| 键 | 声明角色 | 状态 |
|---|---|---|
| [`access-control.name`](http-keys.md#access-controlname) | coordinator, worker | required |
| [`cache-manager.name`](http-keys.md#cache-managername) | coordinator, worker | required |
| [`file.auth-token-cache.max-size`](http-keys.md#fileauth-token-cachemax-size) | coordinator, worker | supported |
| [`file.group-file`](http-keys.md#filegroup-file) | coordinator, worker | required |
| [`file.password-file`](http-keys.md#filepassword-file) | coordinator, worker | required |
| [`file.refresh-period`](http-keys.md#filerefresh-period) | coordinator, worker | supported |
| [`fs.cache.directories`](http-keys.md#fscachedirectories) | coordinator, worker | required |
| [`fs.cache.max-disk-usage-percentages`](http-keys.md#fscachemax-disk-usage-percentages) | coordinator, worker | supported |
| [`fs.cache.max-sizes`](http-keys.md#fscachemax-sizes) | coordinator, worker | supported |
| [`fs.cache.page-size`](http-keys.md#fscachepage-size) | coordinator, worker | supported |
| [`fs.cache.ttl`](http-keys.md#fscachettl) | coordinator, worker | supported |
| [`fs.memory-cache.max-content-length`](http-keys.md#fsmemory-cachemax-content-length) | coordinator, worker | supported |
| [`fs.memory-cache.max-size`](http-keys.md#fsmemory-cachemax-size) | coordinator, worker | supported |
| [`fs.memory-cache.ttl`](http-keys.md#fsmemory-cachettl) | coordinator, worker | supported |
| [`group-provider.group-case`](http-keys.md#group-providergroup-case) | coordinator, worker | supported |
| [`group-provider.name`](http-keys.md#group-providername) | coordinator, worker | required |
| [`ldap.admin-password`](http-keys.md#ldapadmin-password) | coordinator, worker | required |
| [`ldap.admin-user`](http-keys.md#ldapadmin-user) | coordinator, worker | required |
| [`ldap.allow-insecure`](http-keys.md#ldapallow-insecure) | coordinator, worker | supported |
| [`ldap.bind-dn`](http-keys.md#ldapbind-dn) | coordinator, worker | supported |
| [`ldap.bind-password`](http-keys.md#ldapbind-password) | coordinator, worker | supported |
| [`ldap.cache-ttl`](http-keys.md#ldapcache-ttl) | coordinator, worker | supported |
| [`ldap.group-auth-pattern`](http-keys.md#ldapgroup-auth-pattern) | coordinator, worker | supported |
| [`ldap.group-base-dn`](http-keys.md#ldapgroup-base-dn) | coordinator, worker | supported |
| [`ldap.group-name-attribute`](http-keys.md#ldapgroup-name-attribute) | coordinator, worker | supported |
| [`ldap.group-search-filter`](http-keys.md#ldapgroup-search-filter) | coordinator, worker | supported |
| [`ldap.group-search-member-attribute`](http-keys.md#ldapgroup-search-member-attribute) | coordinator, worker | supported |
| [`ldap.ignore-referrals`](http-keys.md#ldapignore-referrals) | coordinator, worker | supported |
| [`ldap.ssl.keystore.password`](http-keys.md#ldapsslkeystorepassword) | coordinator, worker | supported |
| [`ldap.ssl.keystore.path`](http-keys.md#ldapsslkeystorepath) | coordinator, worker | supported |
| [`ldap.ssl.truststore.password`](http-keys.md#ldapssltruststorepassword) | coordinator, worker | supported |
| [`ldap.ssl.truststore.path`](http-keys.md#ldapssltruststorepath) | coordinator, worker | supported |
| [`ldap.timeout.connect`](http-keys.md#ldaptimeoutconnect) | coordinator, worker | supported |
| [`ldap.timeout.read`](http-keys.md#ldaptimeoutread) | coordinator, worker | supported |
| [`ldap.url`](http-keys.md#ldapurl) | coordinator, worker | required |
| [`ldap.use-group-filter`](http-keys.md#ldapuse-group-filter) | coordinator, worker | supported |
| [`ldap.user-base-dn`](http-keys.md#ldapuser-base-dn) | coordinator, worker | supported |
| [`ldap.user-bind-pattern`](http-keys.md#ldapuser-bind-pattern) | coordinator, worker | supported |
| [`ldap.user-member-of-attribute`](http-keys.md#ldapuser-member-of-attribute) | coordinator, worker | supported |
| [`ldap.user-search-filter`](http-keys.md#ldapuser-search-filter) | coordinator, worker | supported |
| [`password-authenticator.name`](http-keys.md#password-authenticatorname) | coordinator, worker | required |
| [`security.config-file`](http-keys.md#securityconfig-file) | coordinator, worker | required |
| [`security.json-pointer`](http-keys.md#securityjson-pointer) | coordinator, worker | supported |
| [`security.refresh-period`](http-keys.md#securityrefresh-period) | coordinator, worker | supported |
