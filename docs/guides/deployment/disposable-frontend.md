# 可丢弃 FE 部署与 Drain

每个 FE 从自己的部署文件重建静态 catalog。BE 通过原生宣告和精确心跳恢复成员资格，再由 FE 分页核对本机目录清单。SQLite 和缓存可随 Pod 重建。

## 静态起步配置

从 `novarocks-fe.example/` 与 `novarocks-be.example/` 复制角色配置目录，
为参与同一 catalog 的角色安装声明模板到各自的 `catalog/`。公共配置中的
`catalog.management` 缺省为 `static`。FE 的关闭配置写入 `novarocks.properties`。

```properties
novarocks.server.frontend-drain-timeout-ms=300000
novarocks.server.frontend-cleanup-timeout-ms=30000
```

Kubernetes 可将目录作为只读 ConfigMap/Secret volume 挂载。SQLite carrier 可放在 `emptyDir`，新进程从角色属性重建 catalog，FE 的其它本地 accelerator 状态按原 owner 重建。迁移现有 v3 快照时按[角色本地 catalog 部署](catalogs.md)转换目录和物理授权。

## Probes 与蓝绿 drain

在主 HTTP 监听访问健康探针。`GET /livez` 表示 process 可响应，`GET /readyz`
只有 catalog bootstrap 完成且 FE 接收新 workload 时才返回 200。每个 catalog 的局部不可用不必让
base readiness 失败，应从 state/metrics 另行观测。

蓝绿切换顺序是：先等待 green `/readyz`，在 LB/Gateway external deactivate blue，再向 blue FE
发送 `SIGTERM`。旧 FE 的 Trino 入口在 drain 后拒绝新 statement；已准入 attempt 继续到
内部 deadline。不要依赖 LB 摘流本身实现这个线性化边界。

Kubernetes 示例：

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
