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

# 替换一台 BE 并验证恢复

[四机部署与初始数据](../deployment/linux-cluster.md) · [成员状态](cluster.md) · [故障恢复](recovery.md)

本页处理同版节点替换。使用前文的四个角色、六行 sales 和独占前缀。生产集群由编排系统决定应有几台 BE，先检查它的期望状态和操作权限，避免刚停止就被旧配置自动拉起。不同版本切换另按[升级流程](lifecycle.md#升级集群)处理。

## 保存维护前的状态

- 记录安装包摘要、节点 ID、地址、服务 PID、本轮进程 UUID、角色目录及数据目录。用权限受限的备份保存原文件，另外记录凭据和证书的版本引用，不把秘密放进工单。
- 用授权的管理身份从 FE 查看成员。下例只适用于部署演练的隔离明文网络。实际接入按[客户端身份与内部信任](../security/README.md)调整。核对编排的三台目标分别对应哪条记录，不能只数返回行。
- 用同一个客户端保留原查询 ID、最后一页、基表快照与行集。暂停新提交，让活动查询结束。对已提交的命令继续按原查询取页，不要发第二次写入。

```bash
FE=http://10.0.0.10:18040
curl --noproxy '*' -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/workers" |
  jq '.workers[] | {node_id,process_id,control_endpoint,endpoint,last_heartbeat_result,last_announce_age_ms,identity_verified,eligible}'
curl --noproxy '*' -fsS -H 'X-Trino-User: root' "$FE/novarocks/v1/cluster" |
  jq '.cluster.eligible_worker_count'
```

```sql
SELECT node_id,coordinator,state FROM system.runtime.nodes ORDER BY node_id;
SELECT name,snapshot_id FROM lake.orders_check."sales$refs";
SELECT count(*),sum(amount) FROM lake.orders_check.sales;
```

## 一台节点缺席

先确认另两台能承接现有负载，且持有所需 Catalog。仍有查询在运行时，优先用[平滑下线](lifecycle.md#平滑下线一台-worker)，等 be3 自己退出，再从下面的状态检查继续。`stop` 发送 SIGTERM，会中止 be3 正在参与的查询。若无法证明原工作结束，等原客户端结论并保留[排空记录](lifecycle.md)，不要强制删除 PID 文件。以下是维护窗口内在 be3 主机运行的同版重启步骤。使用原服务账户和已恢复的秘密环境。

```bash
L=/opt/novarocks/bin/launcher
ETC=/etc/novarocks/be3
"$L" status --etc-dir "$ETC"
"$L" stop --etc-dir "$ETC" && (
  rc=0
  "$L" status --etc-dir "$ETC" || rc=$?
  test "$rc" -eq 3
)
```

只有 `status` 打印 `Not running` 并返回 3，最后的 `test` 才成功。若命令组失败，先查本机进程。确认端口已释放、[退出日志没有超时](lifecycle.md#退出码是-0还需要看什么)后，回到 FE 重复前面的成员检查。预期可用数由 3 变 2。若仍有旧记录，先看 eligible 和最后心跳。工作进程已退出时，旧行仍可存在。若进程仍在但公告已中断，最后一次有效公告后满 30 秒会失去新放置资格。查本机发现地址、时钟、认证和证书，再从 FE 查能否回连 Control。不要通过重复登记或换名掩盖原来的故障。

通过 FE 在剩余两台参与的情况下重新执行同表查询，应仍为 (6,2100)。这是新请求，不能据此宣布运行中断的旧查询成功。对写入保留[原提交证据](../connectors/iceberg/lake-publication.md#不确定提交)。

## 替换并识别旧进程

在同机恢复原目录，或者按[主机清单](../deployment/linux-cluster.md#主机和通信方向)将同一包和对应角色目录安装到新主机。新机要重新核对绑定 IP、回连地址、目录属主、Data 和 Control 映射、信任与凭据，不能复制活动 PID 或运行时文件。确认旧进程已退出，不同时启用两个相同安装身份。

```bash
set -eo pipefail
"$L" run --etc-dir "$ETC" --print-config --format json | jq -e '.outcome == "prepared"'
"$L" start --etc-dir "$ETC"
"$L" status --etc-dir "$ETC"
tail -n 20 /var/lib/novarocks/be3/var/log/launcher.log
```

预检失败就停下，不执行启动。把本次 READY 的 PID、UUID 和控制地址与 FE 行逐项比对。若旧地址和新地址并存，按 UUID 识别当前进程，核查同名冲突、心跳和公告。验证失败时先停新实例，确认其实际退出，再按原配置和信任恢复唯一旧实例，重新预检，不能让新旧两个进程争用数据目录。

本机独立进程的一次观察如下。UUID 仅列末八位，实际比对保留全值。

| 时点 | be3 进程 | 最后心跳 | 合格数 | 重新读表 |
|---|---|---|---:|---|
| 停机前 | 01bc8c6b | verified | 3 | 6，2100 |
| 停机后仍在列表 | 01bc8c6b | failed | 2 | 6，2100 |
| 同版重启后 | 751f327a | verified | 3 | 6，2100 |

其余两台进程 UUID 未变化。节点可参与新放置、旧语句有终态和旧 PID 已退出分别核对。

## 已合格却不能读表

| 现象 | 优先检查 | 最小恢复动作 |
|---|---|---|
| 成员可见但身份未核验 | 最新公告、Control 地址、版本与共享秘密 | 恢复原信任链和地址，再等本次进程被核验 |
| 节点合格，相关 Catalog 不能放置 | FE 与该 BE 的目录版本、扩展、部署范围和清单 | 恢复匹配的公共定义及扩展，重新预检受影响角色 |
| `SELECT 1` 正常，读文件失败 | 定位实际参与的 BE，核对该角色的对象地址、区域、凭据与 GetObject 权限 | 只修复问题角色的[外部凭据](../configuration/catalogs.md)，按部署方式重启 |
| 数据能读，分布式计划失败 | FE 到 BE 以及各 BE 之间的 Data 端口、公布地址、证书名和路由 | 恢复原网络和证书映射，再查真实交换计划 |

在单独的隔离演练中，仅留下 be3 参与读取，给该进程注入无权访问测试对象的存储凭据。没有改动共享存储策略。节点通过预检和身份核验，常量查询成功，同表求和却返回 REMOTE_TASK_ERROR。该 BE 日志同时记录 PermissionDenied 和 403。只看远端任务错误不能断言凭据问题。恢复凭据后先在这一台上读回六行合计 2100，再恢复三台，结果相同。生产集群不要为复现而撤去其余节点。

## 恢复流量前

确认预期成员全部合格，旧进程已退出，原查询已逐一结算，快照与行集符合预期。按[分布式读表](../deployment/linux-cluster.md#各角色接入同一个湖)只重跑读查询与实际计划，结合各机日志确认恢复的节点真正工作。不要重跑建表与追加。检查异常期间有无需要人工核对的写入。通过后恢复流量，实验结束按[原顺序清理](../deployment/linux-cluster.md#清理和正常停机)。本机验证未覆盖跨主机改址、证书轮换或多机网络分区。
