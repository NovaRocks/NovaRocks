# 按键查部署配置

[配置文件](README.md) · [完整支持矩阵](config-support.md) · [怎样判断生效条件](lookup.md)

按文件和角色选择同名键。部分键只接受关闭状态。明确拒绝或接受后无效果的键请查完整矩阵。本页由文档工具生成。

## `catalog/*.properties`

| 键 | 角色 | 状态 |
|---|---|---|
| `connector.name` | coordinator, worker | required |
| [`fs.azure.enabled`](../storage/properties.md#fsazureenabled) | coordinator, worker | supported |
| [`fs.cache.enabled`](../storage/properties.md#fscacheenabled) | coordinator, worker | supported |
| [`fs.gcs.enabled`](../storage/properties.md#fsgcsenabled) | coordinator, worker | supported |
| [`fs.hadoop.enabled`](../storage/properties.md#fshadoopenabled) | coordinator, worker | supported |
| [`fs.local.enabled`](../storage/properties.md#fslocalenabled) | coordinator, worker | supported |
| [`fs.s3.enabled`](../storage/properties.md#fss3enabled) | coordinator, worker | supported |
| `hive.metastore.authentication.type` | coordinator | supported |
| `hive.metastore.uri` | coordinator | required |
| `iceberg.add-files-procedure.enabled` | coordinator | supported |
| `iceberg.catalog.type` | coordinator, worker | required |
| `iceberg.expire-snapshots.min-retention` | coordinator | supported |
| `iceberg.incremental-refresh-enabled` | coordinator | supported |
| `iceberg.max-partitions-per-writer` | coordinator | supported |
| `iceberg.remove-orphan-files.min-retention` | coordinator | supported |
| `iceberg.rest-catalog.http-headers` | coordinator | supported |
| `iceberg.rest-catalog.oauth2.credential` | coordinator, worker | supported |
| `iceberg.rest-catalog.oauth2.scope` | coordinator, worker | supported |
| `iceberg.rest-catalog.oauth2.server-uri` | coordinator, worker | supported |
| `iceberg.rest-catalog.oauth2.token` | coordinator, worker | supported |
| `iceberg.rest-catalog.oauth2.token-exchange-enabled` | coordinator, worker | supported |
| `iceberg.rest-catalog.oauth2.token-refresh-enabled` | coordinator, worker | supported |
| `iceberg.rest-catalog.prefix` | coordinator | supported |
| `iceberg.rest-catalog.security` | coordinator, worker | supported |
| `iceberg.rest-catalog.session` | coordinator, worker | supported |
| `iceberg.rest-catalog.uri` | coordinator, worker | required |
| `iceberg.rest-catalog.vended-credentials-enabled` | coordinator, worker | supported |
| `iceberg.rest-catalog.view-endpoints-enabled` | coordinator, worker | supported |
| `iceberg.rest-catalog.warehouse` | coordinator | mapped |
| `iceberg.security` | coordinator, worker | supported |
| `iceberg.target-max-file-size` | coordinator | supported |
| `parquet.max-read-block-row-count` | coordinator | supported |
| `parquet.max-read-block-size` | coordinator | supported |
| `parquet.use-column-index` | worker | supported |
| [`s3.aws-access-key`](../storage/properties.md#s3aws-access-key) | coordinator, worker | supported |
| [`s3.aws-secret-key`](../storage/properties.md#s3aws-secret-key) | coordinator, worker | supported |
| [`s3.endpoint`](../storage/properties.md#s3endpoint) | coordinator, worker | supported |
| [`s3.path-style-access`](../storage/properties.md#s3path-style-access) | coordinator, worker | supported |
| [`s3.region`](../storage/properties.md#s3region) | coordinator, worker | supported |
| [`s3.security-mapping.enabled`](../storage/properties.md#s3security-mappingenabled) | coordinator, worker | supported |

## `config.properties`

| 键 | 角色 | 状态 |
|---|---|---|
| `access-control.config-files` | coordinator, worker | supported |
| `cache-manager.config-files` | coordinator, worker | supported |
| `catalog.config-dir` | coordinator, worker | supported |
| `catalog.disabled-catalogs` | coordinator, worker | supported |
| `catalog.management` | coordinator, worker | supported |
| `catalog.store` | coordinator | supported |
| `coordinator` | coordinator, worker | supported |
| `discovery.uri` | coordinator, worker | supported |
| `driver.max-page-partitioning-buffer-size` | worker | supported |
| `enable-dynamic-filtering` | coordinator | supported |
| `event-listener.config-files` | coordinator | supported |
| `exchange-manager.config-file` | coordinator, worker | supported |
| `exchange.max-buffer-size` | worker | supported |
| `http-server.authentication.allow-insecure-over-http` | coordinator, worker | supported |
| `http-server.authentication.insecure.user-mapping.file` | coordinator, worker | supported |
| `http-server.authentication.insecure.user-mapping.pattern` | coordinator, worker | supported |
| `http-server.authentication.password.user-mapping.file` | coordinator, worker | supported |
| `http-server.authentication.password.user-mapping.pattern` | coordinator, worker | supported |
| `http-server.authentication.type` | coordinator, worker | supported |
| `http-server.http.enabled` | coordinator, worker | supported |
| `http-server.http.port` | coordinator, worker | supported |
| `http-server.https.enabled` | coordinator, worker | supported |
| `http-server.https.keystore.path` | coordinator, worker | supported |
| `http-server.https.port` | coordinator, worker | supported |
| `http-server.https.ssl-context.refresh-time` | coordinator, worker | supported |
| `http-server.net.max-idle-time` | coordinator, worker | supported |
| `http-server.process-forwarded` | coordinator, worker | supported |
| `internal-communication.https.required` | coordinator, worker | supported |
| `internal-communication.shared-secret` | coordinator, worker | required |
| `log.enable-console` | coordinator, worker | supported |
| `log.levels-file` | coordinator, worker | supported |
| `log.max-size` | coordinator, worker | supported |
| `log.max-total-size` | coordinator, worker | supported |
| `log.path` | coordinator, worker | supported |
| `management.user` | coordinator, worker | supported |
| `management.user.https-enabled` | coordinator, worker | supported |
| `max-recursion-depth` | coordinator | supported |
| `memory.heap-headroom-per-node` | worker | resource-protection (delete if unavailable) |
| `password-authenticator.config-files` | coordinator, worker | supported |
| `query.client.timeout` | coordinator | supported |
| `query.low-memory-killer.policy` | coordinator | supported |
| `query.max-concurrent-queries` | coordinator | supported |
| `query.max-history` | coordinator | supported |
| `query.max-length` | coordinator | supported |
| `query.max-memory` | coordinator | resource-protection (delete if unavailable) |
| `query.max-memory-per-node` | coordinator, worker | resource-protection (delete if unavailable) |
| `query.max-queued-queries` | coordinator | supported |
| `query.max-run-time` | coordinator | supported |
| `query.max-total-memory` | coordinator | resource-protection (delete if unavailable) |
| `query.min-expire-age` | coordinator | supported |
| `query.remote-task.max-error-duration` | coordinator | supported |
| `sink.max-buffer-size` | worker | supported |
| `sql.forced-session-time-zone` | coordinator | supported |
| `task.client.timeout` | worker | supported |
| `task.info.max-age` | worker | supported |
| `task.termination-timeout` | coordinator, worker | supported |

## `node.properties`

| 键 | 角色 | 状态 |
|---|---|---|
| `node.bind-ip` | coordinator, worker | supported |
| `node.data-dir` | coordinator, worker | supported |
| `node.environment` | coordinator, worker | required |
| [`node.id`](lookup.md#nodeid) | coordinator, worker | supported |
| `node.internal-address` | coordinator, worker | supported |
| `node.internal-address-source` | coordinator, worker | supported |
| `node.prefer-ipv6-address` | coordinator, worker | supported |

## `novarocks.properties`

| 键 | 角色 | 状态 |
|---|---|---|
| `novarocks.catalog.skip-catalogs` | coordinator, worker | supported |
| `novarocks.cluster.heartbeat-interval-ms` | coordinator | supported |
| `novarocks.cluster.heartbeat-timeout-retries` | coordinator | supported |
| `novarocks.internal-communication.advertise-control-port` | worker | supported |
| `novarocks.internal-communication.advertise-port` | worker | supported |
| `novarocks.internal-communication.bind-ip` | worker | supported |
| `novarocks.internal-communication.control-port` | worker | supported |
| `novarocks.internal-communication.port` | worker | supported |
| `novarocks.internal-communication.tls.certificate-chain-path` | worker | supported |
| `novarocks.internal-communication.tls.private-key-path` | worker | supported |
| `novarocks.internal-communication.tls.trust-roots-path` | coordinator, worker | supported |
| `novarocks.internal-communication.transport` | coordinator, worker | supported |
| `novarocks.public-source.http-server.http.port` | coordinator, worker | supported |
| `novarocks.public-source.http-server.https.port` | coordinator, worker | supported |
| `novarocks.public-source.node.bind-ip` | coordinator, worker | supported |
| `novarocks.public-source.node.environment` | coordinator, worker | supported |
| `novarocks.public-source.node.id` | coordinator, worker | supported |
| `novarocks.public-source.node.internal-address` | coordinator, worker | supported |
| `novarocks.public-source.novarocks.internal-communication.bind-ip` | worker | supported |
| `novarocks.public-source.novarocks.internal-communication.control-port` | worker | supported |
| `novarocks.public-source.novarocks.internal-communication.port` | worker | supported |
| `novarocks.runtime.cache.page-cache-capacity` | worker | supported |
| `novarocks.runtime.catalog-bind-failed-retention-ms` | worker | supported |
| `novarocks.runtime.catalog-bind-max-failed` | worker | supported |
| `novarocks.runtime.catalog-bind-provider-max-concurrent` | worker | supported |
| `novarocks.runtime.catalog-bind-provider-min-interval-ms` | worker | supported |
| `novarocks.runtime.catalog-bind-transient-retry-cooldown-ms` | worker | supported |
| `novarocks.runtime.catalog-materialization-attempt-timeout-ms` | coordinator | supported |
| `novarocks.runtime.catalog-materialization-max-inflight` | coordinator | supported |
| `novarocks.runtime.catalog-materialization-retry-initial-backoff-ms` | coordinator | supported |
| `novarocks.runtime.catalog-materialization-retry-max-backoff-ms` | coordinator | supported |
| `novarocks.runtime.catalog-prune-interval-ms` | coordinator | supported |
| `novarocks.runtime.catalog-prune-max-inflight` | coordinator | supported |
| `novarocks.runtime.catalog-prune-rpc-timeout-ms` | coordinator | supported |
| `novarocks.runtime.connector-split-initial-dynamic-filter-wait-cap-ms` | coordinator | supported |
| `novarocks.runtime.coordinator-workload.logical-rows-delivery-capacity` | coordinator | supported |
| `novarocks.runtime.data-runtime-max-blocking-threads` | coordinator, worker | supported |
| `novarocks.runtime.data-runtime-worker-threads` | coordinator, worker | supported |
| `novarocks.runtime.exchange-transport-timeout-ms` | worker | supported |
| `novarocks.runtime.execution-services.sink-io-max-blocking-threads` | worker | supported |
| `novarocks.runtime.execution-services.sink-io-worker-threads` | worker | supported |
| `novarocks.runtime.internal-communication-ingress.control-request-max-bytes` | coordinator, worker | supported |
| `novarocks.runtime.internal-communication-ingress.control-response-max-bytes` | coordinator, worker | supported |
| `novarocks.runtime.internal-communication-ingress.control-worker-threads` | worker | supported |
| `novarocks.runtime.internal-communication-ingress.max-blocking-threads` | coordinator, worker | supported |
| `novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes` | coordinator, worker | supported |
| `novarocks.runtime.internal-communication-ingress.ordinary-response-max-bytes` | coordinator, worker | supported |
| `novarocks.runtime.internal-communication-ingress.ordinary-running` | coordinator, worker | supported |
| `novarocks.runtime.internal-communication-ingress.ordinary-waiting` | coordinator, worker | supported |
| `novarocks.runtime.internal-communication-ingress.worker-threads` | coordinator, worker | supported |
| `novarocks.runtime.io-coalesce-read-enable` | coordinator, worker | supported |
| `novarocks.runtime.io-coalesce-read-max-buffer-size` | coordinator, worker | supported |
| `novarocks.runtime.io-coalesce-read-max-distance-size` | coordinator, worker | supported |
| `novarocks.runtime.local-exchange-buffer-mem-limit-per-driver` | worker | supported |
| `novarocks.runtime.local-exchange-max-buffered-rows` | worker | supported |
| `novarocks.runtime.mem-limit` | coordinator, worker | supported |
| `novarocks.runtime.mv-rewrite-index-reconciliation-interval-ms` | coordinator | supported |
| `novarocks.runtime.operator-buffer-chunks` | worker | supported |
| `novarocks.runtime.optimizer-query-mem-limit-bytes` | coordinator | supported |
| `novarocks.runtime.pipeline-exec-thread-pool-thread-num` | coordinator, worker | supported |
| `novarocks.runtime.prefetch-input-bytes-per-stream` | worker | supported |
| `novarocks.runtime.prefetch-max-candidates` | worker | supported |
| `novarocks.runtime.prefetch-pause-release-ms` | worker | supported |
| `novarocks.runtime.prefetch-progress-bucket-ms` | worker | supported |
| `novarocks.runtime.prefetch-rearm-ms` | worker | supported |
| `novarocks.runtime.query-control-pre-start-timeout-ms` | coordinator | supported |
| `novarocks.runtime.query-control-task-update-retry-error-duration-ms` | coordinator | supported |
| `novarocks.runtime.query-control-task-update-retry-initial-backoff-ms` | coordinator | supported |
| `novarocks.runtime.query-control-task-update-retry-max-backoff-ms` | coordinator | supported |
| `novarocks.runtime.query-control-task-update-rpc-timeout-ms` | coordinator | supported |
| `novarocks.runtime.result-retained-bytes-per-process` | worker | supported |
| `novarocks.runtime.result-retained-bytes-per-root` | worker | supported |
| `novarocks.runtime.root-result-producer-positions` | worker | supported |
| `novarocks.runtime.root-result-producer-stack-bytes` | worker | supported |
| `novarocks.runtime.root-result-producer-threads` | worker | supported |
| `novarocks.runtime.runtime-filter-scan-wait-time-ms-override` | worker | supported |
| `novarocks.runtime.runtime-filter-wait-timeout-ms-override` | worker | supported |
| `novarocks.runtime.scan-io-max-blocking-threads` | worker | supported |
| `novarocks.runtime.scan-io-worker-threads` | worker | supported |
| `novarocks.runtime.scan-range-process-window` | worker | supported |
| `novarocks.runtime.scan-range-queue-capacity` | worker | supported |
| `novarocks.runtime.scan-range-source-window` | worker | supported |
| `novarocks.runtime.task-dispatch-control-permits` | coordinator | supported |
| `novarocks.runtime.task-operation-create-wait-cap-ms` | coordinator | supported |
| `novarocks.runtime.task-operation-update-wait-cap-ms` | coordinator | supported |
| `novarocks.runtime.task-preparation-max-workers` | worker | supported |
| `novarocks.runtime.task-status-subscription-error-budget` | coordinator | supported |
| `novarocks.server.coordinator-cleanup-timeout-ms` | coordinator | supported |
| `novarocks.server.coordinator-drain-timeout-ms` | coordinator | supported |

## `novarocks/catalog-extensions/*.properties`

| 键 | 角色 | 状态 |
|---|---|---|
| `hms.warehouse` | coordinator | required |
| `iceberg.rest.allowed-credential-origins` | coordinator, worker | supported |
| `iceberg.rest.server-routing-headers` | coordinator | supported |
| `iceberg.rest.view-storage-table.enabled` | coordinator, worker | supported |
| `novarocks.publication.evidence-timeout-ms` | coordinator | supported |
| [`s3.credential-source`](../storage/properties.md#s3credential-source) | coordinator, worker | supported |
| [`s3.data.scope-prefixes-file`](../storage/properties.md#s3datascope-prefixes-file) | coordinator, worker | supported |
| [`s3.metadata.scope-prefixes-file`](../storage/properties.md#s3metadatascope-prefixes-file) | coordinator, worker | supported |
| [`s3.role-name`](../storage/properties.md#s3role-name) | coordinator, worker | supported |
| [`s3.session-token`](../storage/properties.md#s3session-token) | coordinator, worker | supported |
| [`s3.storage-protocol`](../storage/properties.md#s3storage-protocol) | coordinator, worker | supported |

## `novarocks/catalog/*.properties`

| 键 | 角色 | 状态 |
|---|---|---|
| `paimon.catalog.type` | coordinator, worker | required |
| `warehouse` | coordinator, worker | required |

## `plugin properties`

| 键 | 角色 | 状态 |
|---|---|---|
| `file.auth-token-cache.max-size` | coordinator, worker | supported |
| `file.group-file` | coordinator, worker | required |
| `file.password-file` | coordinator, worker | required |
| `file.refresh-period` | coordinator, worker | supported |
| `group-provider.group-case` | coordinator, worker | supported |
| `group-provider.name` | coordinator, worker | required |
| `password-authenticator.name` | coordinator, worker | required |
