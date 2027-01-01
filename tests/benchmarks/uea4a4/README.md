# Catalog planning 功能fixture

本目录只准备五个显式目录规划与取消场景的独立输入。准备和验收使用独占发布目录。默认 CI 不创建 Spark 表。运行前核对两个 READY、元数据清单、外部答案、对象库存以及凭据代次。旧计时 workload、B0/candidate 比较器和短窗口协议已退出。

`iceberg_fixture.py`、`paimon_fixture.py`经已验证的本机fixture publication和真实Spark写入任务私有表。manifest绑定snapshot/schema、至少16真实datafiles、行数及独立oracle、objects.json hash和READY。Iceberg还记录REST URI；两者记录warehouse、S3 endpoint与credential身份，不保存密钥。不能从旧smoke绝对路径推定当前健康。

以下手工配方需要先加载已发布的环境文件。准备、复验和清理应使用同一环境与运行标识。

```bash
python3 tests/benchmarks/uea4a4/iceberg_fixture.py prepare \
  --run-id "$run_id" --output-dir "$attempt/iceberg-input" --env-file "$NOVA_ENV_REST_ENV_FILE"
python3 tests/benchmarks/uea4a4/iceberg_fixture.py verify \
  --output-dir "$attempt/iceberg-input" --env-file "$NOVA_ENV_REST_ENV_FILE"
python3 tests/benchmarks/uea4a4/paimon_fixture.py prepare \
  --run-id "$run_id" --output-dir "$attempt/paimon-input" --env-file "$NOVA_ENV_REST_ENV_FILE"
python3 tests/benchmarks/uea4a4/paimon_fixture.py verify \
  --output-dir "$attempt/paimon-input" --env-file "$NOVA_ENV_REST_ENV_FILE"
```

`attempt`为仓库外独占目录，`run_id`使用新的合法私有身份。prepare和verify是分开的输入owner动作；verify不补供给。cleanup要求与READY完全一致的run-id，只删除所属对象，失败保留原材料。`--dry-run`只渲染作用域，不算供给成功。

消费环境变量为 `NOVAROCKS_UEA4A4_ICEBERG_FIXTURE_MANIFEST`、`NOVAROCKS_UEA4A4_PAIMON_FIXTURE_MANIFEST`，以及既有 `NOVAROCKS_UEA4A4_S3_ACCESS_KEY_ID`/`NOVAROCKS_UEA4A4_S3_SECRET_ACCESS_KEY`。保留的 consumer 实现拒绝缺 READY/hash/对象/凭据，使用私有 proxy 明确区分 metadata 与 data 请求；当前 registry 在输入准备前拒绝启动它们，不读取旧 workload 时间窗或门限。

已关闭、仅保留实现的 selector：`catalog-planning/direct-and-proxied-connector-rows`、`catalog-planning/independent-progress-during-held-read`、`catalog-planning/worker-memory-refusal-and-recovery`、`query-cancel/held-iceberg-read`、`catalog/connector-read-queued-progress`。历史场景使用 clean `--launch-profile performance --cluster-size 3`，验证真实请求、provider进展、精确hold终态/取消与FE/BE owner收敛；profile名称不是性能实验。所有actor失败须cancel、release hold并实际join，原始错误与cleanup错误保留。

五个场景使用显式选择和 performance 启动配置。该配置只定义运行环境。性能和容量数据需要独立实测。命令和材料见 [System 指南](../../system-test-runner/README.md)。

Iceberg fixture 在共享模式使用原 run 的 scratch namespace/location 和累计预算。现有精确 READY 直接复核原 inventory，不因新 CLI 进程生成另一 location；显式 cleanup 恢复 manifest 保存的原 context，只能消费原 deadline 内的 cleanup reserve。过期不会创建新身份来重写或清理旧 scope。Paimon 使用与本轮对应的独立前缀。
