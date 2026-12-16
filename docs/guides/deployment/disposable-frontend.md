# 可丢弃 FE 部署与 Drain

每个 FE 从自己的部署文件重建静态 catalog。BE 通过认证宣告和精确心跳恢复成员资格，再由 FE 分页核对本机目录清单。SQLite 和缓存可随 Pod 重建。

## 静态起步配置

从 `novarocks-coordinator.example/` 与 `novarocks-worker.example/` 复制角色配置目录，
为参与同一 catalog 的角色安装声明模板到各自的 `catalog/`。公共配置中的
`catalog.management` 缺省为 `static`。FE 的关闭配置写入 `novarocks.properties`。

```properties
novarocks.server.coordinator-drain-timeout-ms=300000
novarocks.server.coordinator-cleanup-timeout-ms=30000
```

Kubernetes 可将目录作为只读 ConfigMap/Secret volume 挂载。SQLite carrier 可放在 `emptyDir`，新进程从角色属性重建 catalog，FE 的其它本地 accelerator 状态按原 owner 重建。迁移现有 v3 快照时按[角色本地 catalog 部署](catalogs.md)转换目录和物理授权。

## Probes 与蓝绿 drain

在主 HTTP 监听访问健康探针。`GET /livez` 表示 process 可响应，`GET /readyz`
只有 catalog bootstrap 完成且 FE 接收新 workload 时才返回 200。每个 catalog 的局部不可用不必让
base readiness 失败，应从 state/metrics 另行观测。

用 `GET /cluster-readyz` 检查集群能否接受计算请求。FE 基础就绪且至少一个同发布版本的 BE 已可调度时返回 200。计划切换时还应核对预期 BE 数。

蓝绿部署使用独立的发现端点和部署共享秘密。等待 green 集群就绪后，在负载均衡器或 Trino Gateway 激活 green。确认 green 已健康且可路由后停用 blue 的新查询路由。已提交查询的后续请求按 query id 送回原 FE。等 blue 的排队和运行查询归零后，向 blue FE 发送 `SIGTERM`。SIGTERM 关闭该 FE 的新语句准入，已准入工作仍受原期限及排空截止点限制。

在 `config.properties` 设置的 [`task.termination-timeout`](distributed.md#本地终止期限) 约束单句的终止等待。排空中取消只等待本地期限与排空剩余时间的较小值。提前排空就提前开始最终清理，排空到期则从原截止点起算。剩余语句的取消、监听关闭和多轮 Host 清理共享同一个清理窗口。新 FE 不接手旧 FE 已交接但尚未证实结果的写入，重新提交前先核对[分离日志与外部效果](metrics-migration.md#按查询定位)。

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
