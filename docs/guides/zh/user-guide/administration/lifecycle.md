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

# 启停、排空与版本切换

[集群运维](README.md) · [安全配置](../security/README.md)

## 启停顺序

推荐启动顺序：

1. 启动对象存储和 Catalog 服务，逐项核对[数据路径](../storage/README.md)。
2. 启动 coordinator 节点，等待 `NOVAROCKS_READY role=coordinator ...`。
3. 启动所有 worker 节点，等待 `NOVAROCKS_READY role=worker` 及管理 API 中 `eligible=true`。
4. 访问 coordinator 管理 API `GET /novarocks/v1/workers`，核对全部预期 worker。
5. 执行最小查询和一条真实数据查询。

推荐停止顺序：

1. 在 LB/Gateway 中 external deactivate 旧 coordinator，先停止把新连接路由到它。
2. 用 coordinator 实例的 `bin/launcher stop --etc-dir DIR` 发送 SIGTERM 并等待退出。排空期间 `/livez` 仍为 200，`/readyz` 变为 503。Trino 拒绝新 `POST`，尚未执行的登记在首次 `GET` 时得到 `SERVER_SHUTTING_DOWN`。执行中的查询可继续取页、取消和心跳。写入期限到达时，仍在等待结果的 SQL `GET` 可在最终关闭前立即写出排空决定。写入阻塞即断开，响应后不再复用该连接。
3. coordinator 退出后再停止 worker。只缩减或更换个别 worker 时，coordinator 保持运行，改用[平滑下线](#平滑下线一台-worker)。为每个角色分别预留排空和最终清理的总时间，另加编排器余量。下表适用于正常停机。

| 角色 | 排空窗口 | 最终清理窗口 |
| --- | --- | --- |
| coordinator | 关闭新准入，默认最多 300 秒。提前排空就提前开始最终清理。对剩余语句的额外取消等待不超过本地期限与排空余量中的较小值 | 从排空结束起默认 30 秒。并发处理 HTTP 条目、关闭监听、产品服务和 Host 多轮清理共用同一截止点 |
| worker | 关闭新参与并中止未关闭参与，最多等待本角色的 `task.termination-timeout`，默认 1 分钟。只等尚未分离的本地活动，不等纯协议保留项 | 30 秒。RPC 监听关闭与入口确认、回放清退、节点及扫描 I/O 关闭共用同一截止点 |

coordinator 在 `novarocks.properties` 中分别使用 `novarocks.server.coordinator-drain-timeout-ms` 和 `novarocks.server.coordinator-cleanup-timeout-ms`。编排器的 `terminationGracePeriodSeconds: 360` 示例见[可丢弃 FE 部署](disposable-frontend.md)。worker 默认两段合计最多 90 秒，修改本地期限后应相应调整编排器预算。

最终清理由独立的进程监督线程限时，运行时关闭不会再获得一整段时间。到点仍未完成时，监督线程向标准错误输出 `NOVAROCKS_ROLE_FINAL_TIMEOUT` 和 `status` 并退出。此时退出码仍反映原停止原因，不能据正常退出码断定每个执行体都已返回。在关闭监听前保存各目标的分离指标和日志。

## 平滑下线一台 worker

缩容或更换节点时，让 worker 先跑完手上的工作再退出。直接发送 SIGTERM 会中止它正在参与的查询。

1. 确认其余 worker 都为 `eligible=true`，并且安装了业务使用的 catalog。否则新查询会[等待 worker](resources.md#等待-worker-上线)，超时返回 `GENERIC_INSUFFICIENT_RESOURCES`。剩下的 worker 缺少所需 catalog 时返回 `NO_NODES_AVAILABLE`。
2. 在这台 worker 的[系统规则](../security/access.md#查询和管理权限)中给下线用户授予 `system_information` 的 `write` 权限。默认策略拒绝这项操作。
3. 向这台 worker 自己的地址发送请求，不要发给负载均衡器。正文是带双引号的 JSON 字符串。返回 200 表示已开始下线，重复请求也返回 200。

```bash
WORKER=http://127.0.0.1:18041
curl --noproxy '*' -sS -o /dev/null -w '%{http_code}\n' -X PUT \
  -H 'Content-Type: application/json' -H 'X-Trino-User: ops' \
  -d '"SHUTTING_DOWN"' "$WORKER/v1/info/state"
curl --noproxy '*' -fsS "$WORKER/v1/info/state"
```

4. 等待进程以 0 退出。期间可用上面的第二条命令读到 `"SHUTTING_DOWN"`。

worker 收到请求后依次做以下几件事。

| 阶段 | 行为 |
|---|---|
| 公布下线 | `/v1/info/state` 立即变化。coordinator 下一次心跳后不再向它放置新查询 |
| 第一个宽限期 | 等待 [`shutdown.grace-period`](../configuration/query-keys.md#shutdowngrace-period)，默认 2 分钟。继续接收已经放置过来的任务 |
| 等待工作结束 | 等本机的查询执行全部退出，不设上限 |
| 第二个宽限期 | 再等同样长的时间，让 coordinator 读完最终状态 |
| 停机 | 与收到 SIGTERM 时的排空和清理相同，见上表 |

下线开始后不能撤回，请求 `ACTIVE` 返回 400。coordinator 不支持远程下线，返回 500，请用 SIGTERM。

平滑下线不能保证在途查询一定成功。其他节点故障、客户端取消和查询自身的期限仍然有效。下线途中收到 SIGTERM 时，worker 立即按 SIGTERM 停机，不再等待，在途查询随之失败。

编排器的终止期限按下式估算。

```text
终止期限 = 2 × shutdown.grace-period
         + 愿意等待在途工作的时间
         + task.termination-timeout（默认 1 分钟）
         + 最终清理 30 秒
         + 少量余量
```

例如使用默认配置并愿意等 10 分钟，合计 240 + 600 + 60 + 30 = 930 秒，再加余量。期限用完后编排器会强行终止进程，在途查询失败。

| 观察 | 能说明什么 |
|---|---|
| PUT 返回 200 | 下线已开始，不表示工作已结束 |
| worker 的 `/v1/info/state` 为 `"SHUTTING_DOWN"` | 正在平滑下线，或已进入停机 |
| FE 的 `GET /novarocks/v1/workers` 中这一行 `eligible=false` | 新查询不再使用它 |
| worker 日志中的 `graceful shutdown` 各行 | 当前处于哪个阶段，以及开始等待时的活动执行数 |
| 进程退出码为 0 | 停机流程正常完成，仍需检查有无 `NOVAROCKS_ROLE_FINAL_TIMEOUT` |

## 在加密部署中替换节点

以下操作会让一台 BE 退出。先在[四台主机](../deployment/linux-cluster.md#启动并逐台检查)逐台核对指标，`monitor` 读取应为 200，只有写权限的 `ops` 读取为 403。确认剩余两台仍合格、能访问所需 catalog 且满足查询所需节点数。需要观察在途工作时，先让目标实际承接一条长查询，记下查询 ID、当前进程 UUID 和直接管理地址。

在受保护的管理终端分别使用读、写账号。用当前 CA 和真实节点 DNS，先核对 `orders-be3` 对应的进程，再确认下线。`curl` 会提示输入对应用户的密码。

```bash
set -euo pipefail
CA="$PWD/ca.pem"
FE=https://orders-fe.example.org:8443
BE=https://orders-be3.example.org:8443
node_members() {
  curl --noproxy '*' -fsS --cacert "$CA" -u monitor "$FE/novarocks/v1/workers" |
    jq '.workers[] | {node_id,process_id,endpoint,control_endpoint,eligible}'
}
node_members
curl --noproxy '*' -fsS --cacert "$CA" "$BE/v1/info/state"
read -rp 'Verified target and process UUID. Type orders-be3 to stop: ' target
test "$target" = orders-be3
code=$(curl --noproxy '*' -sS --cacert "$CA" -u ops -o /dev/null -w '%{http_code}' \
  -X PUT -H 'Content-Type: application/json' --data '"SHUTTING_DOWN"' "$BE/v1/info/state")
printf 'PUT %s\n' "$code"
test "$code" = 200
curl --noproxy '*' -fsS --cacert "$CA" "$BE/v1/info/state"
curl --noproxy '*' -fsS --cacert "$CA" "$BE/v1/info" | jq .
node_members
```

**请求没有预期 UUID 参数。** 地址一旦被复用，请求会作用于收到它的新进程。操作前核实成员映射，操作后核对节点操作日志中的用户和进程 UUID。超时或连接中断时先复查进程和状态，切勿对已换进程的地址盲目重试。

| 观察 | 处理 |
|---|---|
| 401 或 403 | 核对该节点认证和 `system_information` 写授权。`monitor` 只读，默认策略也拒绝写。核对拒绝后状态未变 |
| 503 或 500 | 获授权但节点未就绪返回 503，先查启动。向 FE 请求下线返回 500，维护 FE 请按上文使用 SIGTERM |
| 200 | 两个公开 GET 应体现同一下线状态。重复下线也返回 200，不重置计时。下线后尝试 `ACTIVE` 或 `DRAINING` 返回 400 |
| FE 已观察到下线 | 目标 `eligible=false`，另有系统表权限的管理员可在 `system.runtime.nodes` 核对 `shutting_down`。新放置应只到另外两台。跟踪原查询到终页、核对完整结果，并单独验证剩余节点仍能读表 |

`shutdown.grace-period` 在 FE 不生效。等待上文的两段宽限及中间的实际工作完成，不要在等待中发 SIGTERM。使用 Trino chart 风格的停机脚本也要提供获授权的请求身份，采用上面的 Content-Type 和 JSON 字符串，检查 HTTP 状态后继续等待原进程退出。脚本在调度平台上需要独立配置凭据、CA、客户端工具和足够的终止时间。若必须提前终止，SIGTERM 会立即转入常规停机，在途工作可能失败。

在目标主机的原终端等待退出。`status` 返回 3 表示已经没有活动实例，其他非零值需要排查。避免在此期间由编排器自动拉起替代进程。

```bash
while true; do
  rc=0
  "$L" status --etc-dir "$ETC" || rc=$?
  case "$rc" in
    0) sleep 2 ;;
    3) break ;;
    *) exit "$rc" ;;
  esac
done
tail -n 30 "$NR_DATA_DIR/var/log/launcher.log"
```

从进程监督者确认原进程实际退出、退出码为 0 且日志无 `NOVAROCKS_ROLE_FINAL_TIMEOUT`，再复用地址。按原角色配置重新预览、启动，确认新 UUID、公开状态 `ACTIVE`、三台节点均已核实且可放置，再读一次真实表。整组升级还须先核对[旧集群查询已结束](disposable-frontend.md#用-gateway-23-核对蓝绿切换)。

限制能直达管理端口的来源。`management.user` 优先用于 HTTP，另设 `management.user.https-enabled=true` 才用于 HTTPS。显式请求其他用户名仍须获准冒充，否则返回 403。给固定身份授予写权限或允许 HTTP 自报特权账号，可能让任意可达者无需密码就能下线节点。受保护部署不授予固定身份写权限。

## 升级集群

以下是依据进程排空和版本准入规则整理的操作顺序。单机启停演练只覆盖同版本进程。切流、强杀恢复与整组跨版本升级需在目标网络、网关及存储环境独立验证。先保存旧程序和各角色的目录，准备可回切的旧入口。新集群验证失败时保留旧路由。发生写入时，先核对[原操作的实际结果](queries.md#单次执行与重提)。

- 整组重启。先停用当前部署的新查询入口并等待已有查询完成，再停止 coordinator 和 worker。用同一新版本启动所有角色，等待 coordinator 的 `/cluster-readyz` 返回 200，并核对预期 worker 都已可调度，然后恢复客户端路由。
- 外部蓝绿。新旧部署各用独立发现端点和部署共享秘密。先等待新集群 `/cluster-readyz` 返回 200 并核对预期 worker，再在负载均衡器或 Trino Gateway 激活新集群，确认已健康且可路由。随后停用旧集群的新查询路由，让已提交查询的后续请求按 query id 回到原 coordinator。核对新一轮有效监控和原查询完成后关停。详见[蓝绿排空](disposable-frontend.md#probes-与蓝绿-drain)。

coordinator 和全部 worker 必须一起换成同一版本。跨过增加[阶段和 Task 诊断](web-ui.md#阶段和-task)的版本时，还要处理下面的配置。

| 方向 | 先做什么 |
|---|---|
| 升级 | worker 的 `task.client.timeout` 小于 `5s` 时先调大，否则新版本拒绝启动。网页文件不用换 |
| 回退 | 删除 `task.info-update-interval`、`task.cpu-timer-enabled` 和 `task.per-operator-cpu-timer-enabled`，旧版本不支持它们。把 `task.info.max-age` 调回大于 `task.client.timeout`。然后一起恢复 coordinator、worker、配置和网页文件 |

关闭网页只去掉页面。阶段编号、这些配置和计量方式跟随服务端版本，不会因此恢复。

## 退出码是 0，还需要看什么

在 `04cb40e046` 的隔离 1 FE + 3 BE 测试中，有两种异常输入值得分开记录。一组是[仅用 void 分区的追加](../connectors/iceberg/partitioning.md#核对-void-分区)，另一组是[同一目标行被重复匹配的 MERGE](../sql-statements/merge-into.md)。前一组读回空表，后一组目标行未变。两次清理临时对象后，FE 在收到正常停机信号约 330 秒时都打印了 `NOVAROCKS_ROLE_FINAL_TIMEOUT status=0`。只测试同一 void 建表和读取、不执行追加的对照组正常退出。

在 `f6cc8dd021` 上单独重做两组，两次都在约 330 秒时报协调工作负载未能在截止时间前排空，FE 退出码为 1。`788d6ab9c4` 上另一次把 FE 排空和清理各缩到 5 秒的练习依次执行了这两类输入，观察到超时标记和退出码 0。时限与输入不同，不能据此比较版本或推断默认停机耗时。

检查时保留原查询 ID、`NOVAROCKS_DETACHED_WORK`、排空开始时间和最后一条关闭阶段日志。分别记录客户端收到的结论、表中能验证的结果、进程退出码、超时标记和实际监听状态。仅凭同一次运行中的先后顺序无法判断超时根因。见[查询停止后仍在运行的工作](metrics-migration.md#查询停止后仍在运行的工作)。
