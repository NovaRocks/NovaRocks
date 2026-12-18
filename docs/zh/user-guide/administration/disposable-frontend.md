<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 可丢弃 FE 部署与 Drain

[集群运维](README.md) · [启停与升级](lifecycle.md)

每个 FE 从自己的部署文件重建静态 catalog。BE 通过认证宣告和精确心跳恢复成员资格，再由 FE 分页核对本机目录清单。FE 无需本地数据库。

## 重启后复核

1. 重新挂载同一发布版本的配置和各角色本地凭据。FE 启动后查 `/readyz`，再核对[本次进程和预期 BE](cluster.md#验证集群)。
2. 读原 Catalog 中的一张真实表。通过对象身份和快照核对切换前后的写入，结果未知时保留证据并避免盲目重放。
3. 对物化视图分别核对[按名称读、刷新和改写资格](mv-management-continuation.md)。新进程的改写索引从空开始。

这些步骤说明恢复时要检查的状态。实际故障恢复取决于外部服务和切换流程，见[升级集群](lifecycle.md#升级集群)。

## 静态起步配置

从 `novarocks-coordinator.example/` 与 `novarocks-worker.example/` 复制角色配置目录，
为参与同一 catalog 的角色安装声明模板到各自的 `catalog/`。公共配置中的
`catalog.management` 缺省为 `static`。FE 的关闭配置写入 `novarocks.properties`。

```properties
novarocks.server.coordinator-drain-timeout-ms=300000
novarocks.server.coordinator-cleanup-timeout-ms=30000
```

Kubernetes 可将目录作为只读 ConfigMap/Secret volume 挂载。新进程从角色属性重建 catalog，MV 改写索引从空开始。迁移现有 v3 快照时按[角色本地 catalog 部署](../../../guides/deployment/catalogs.md)转换目录和物理授权。

## Probes 与蓝绿 drain

在主 HTTP 监听访问健康探针。`GET /livez` 表示 process 可响应，`GET /readyz`
只有 catalog bootstrap 完成且 FE 接收新 workload 时才返回 200。每个 catalog 的局部不可用不必让
base readiness 失败，应从 state/metrics 另行观测。

用 `GET /cluster-readyz` 检查集群能否接受计算请求。FE 基础就绪且至少一个同发布版本的 BE 已可调度时返回 200。计划切换时还应核对预期 BE 数。

蓝绿部署使用独立的发现端点和部署共享秘密。等待 green 集群就绪后，在负载均衡器或 Trino Gateway 激活 green。确认 green 已健康且可路由后停用 blue 的新查询路由。已提交查询的后续请求按 query id 送回原 FE。等 blue 的排队和运行查询归零后，向 blue FE 发送 `SIGTERM`。SIGTERM 关闭该 FE 的新语句准入，已准入工作仍受原期限及排空截止点限制。

在 `config.properties` 设置的 [`task.termination-timeout`](resources.md#本地终止期限) 约束单句的终止等待。排空中取消只等待本地期限与排空剩余时间的较小值。提前排空就提前开始最终清理，排空到期则从原截止点起算。剩余语句的取消、监听关闭和多轮 Host 清理共享同一个清理窗口。新 FE 不接手旧 FE 已交接但尚未证实结果的写入，重新提交前先核对[分离日志与外部效果](metrics-migration.md#按查询定位)。

Kubernetes FE Pod 使用基础就绪探针。外部路由在升级时另查集群就绪。

```yaml
spec:
  terminationGracePeriodSeconds: 360
  containers:
    - name: novarocks-fe
      readinessProbe:
        httpGet:
          path: /readyz
          port: 8040
      livenessProbe:
        httpGet:
          path: /livez
          port: 8040
```

360 秒覆盖默认 300 秒 drain、30 秒 cleanup，另留 30 秒 orchestrator margin。不要添加一个会抢在
SIGTERM 前关闭 FE 的 `preStop` hook；external deactivate 属于平台路由层，SIGTERM 才是 FE 本地
不可逆 drain authority。
