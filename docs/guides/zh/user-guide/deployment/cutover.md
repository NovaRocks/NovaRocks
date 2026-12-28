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

# 上线前检查、试切流量和回退

[先准备集群](README.md) · [迁移核对](../migration/cutover.md) · [多用户演练](../administration/multi-user.md)

假设要让新集群读取订单，随后接管一次更新和每日增量报表。先确定谁可以暂停调度、切换应用连接、核对湖表和恢复作业。保留旧集群、旧版完整配置与最近一次可核实的处理进度。演练只操作独占 Schema、前缀和账号，不能让新旧作业同时向生产表写入。

## 把上线条件逐项核实

每项记录实际执行人、时间、构件、环境、对象和可重查结果。缺少所需证据写“未验证”，暂停依赖这一项的切换。连接串和日志不要包含口令、令牌、私钥或带签名的地址。

| 要证明什么 | 怎么检查 | 应暂停的情况 |
|---|---|---|
| 程序与角色目录相符 | 按[制作同版包](linux-cluster.md#在构建机制作同版包)保留制品摘要，逐节点查 `--build-info`。在各节点以服务身份用本机目录运行[预检](../configuration/roles.md#验证角色配置)，再实际启动 | 安装来源不明、配置被拒、授权文件未加载、节点身份或实际生效值与预期不符 |
| 客户端与节点之间都能通信 | 按[四机配置](linux-cluster.md#四台主机启用密码与加密)核对证书名称、CA、有效期和文件权限。用外部客户端验证登录、拒绝和读取，再检查[节点内部连接](../security/internal-communication.md) | 只在回环地址连通、任一节点广播不可达地址、只验证 HTTP 未验证数据和控制通信 |
| 可用成员和容量足够 | 检查 [FE 登记与放置](README.md#核对一次部署是否完成)、预期 worker 数、节点身份、Catalog 一致性和真实表扫描。按[共享范围](sizing.md)计算内存与磁盘，按实际并发看等待、失败和资源释放 | 空闲时 `SELECT 1` 成功，带负载时持续排队或丢失成员。先检查[资源组](../administration/resources.md)和集群预算 |
| 客户端能区分终态 | 用实际驱动演练[取消与断线](../migration/clients.md#取消与断线)，分别按原查询 ID 核对[同一个 204 的两种终态](../clients/http.md#同一个-204-两种终态)。在途取消可能得到 `FAILED / USER_CANCELED`，晚到时仍为 `FINISHED` | 无法确认原查询、只凭回执就重试。涉及写入时，两种情况都要先核实目标提交 |
| 权限与观测可靠 | 用[两个业务身份](../administration/multi-user.md)核对可见行、掩码、会话、选组和取消。按原查询 ID 关联客户端、FE 详情和 BE 指标 | 低权限账号越权、可见范围意外缩小、队列不释放或无法追查错误。保留脱敏的原始请求和终态 |
| 维护期间可以继续工作 | 在隔离环境演练[替换节点](../administration/replace-worker.md)、排空、重新登记和角色重启，再做一次真实读写与续读 | 只看到端口恢复、未核实放置能力和业务结果。服务重启也不能证明旧查询已重放或恢复 |

本机独立进程可检查目录、协议、分发和部分故障处理。Linux 发布包、跨机网络和证书、真实授权、目标容量、升级与回退分别需要目标环境的记录。生产切换前不能用本机验证替代这些结果。

## 从只读对照到写入交接

1. **先固定输入。** 保存源表 S、目标表 T 的 Catalog、表 UUID、分支和各自快照。用相同身份、时区、参数与确定的快照，在两边对比[订单月报](../migration/monthly-report.md)的值、列类型、空值和总额。切少量只读请求，按工作负载查看错误、排队、耗时和可追查性。超过团队约定的范围就切回旧读入口。
2. **只交给一个写入者。** 暂停旧调度，核对在途请求与最后批次。若有[结果未知的提交](../connectors/iceberg/lake-publication.md#不确定提交)，先保留两边的快照、查询 ID、批次凭证和文件，停止重放、过期与清理。确认无人继续写入再移交写权限。
3. **验证一个批次。** 按[更新与去重](../connectors/iceberg/order-updates.md)从 S 取 `(s0,s1]`，保留事件重复次数。记录 T 写入前的 t0、写入后的 t1、批次号和行值。已确认目标提交且能归因到本批次，才保存 S 的 s1。若提交后、保存进度前退出，恢复时先核对已经发生的提交，只补记进度。
4. **从报表账号续读。** 使用它自己的权限、原位点和实际写入方式，按[变更读取](../connectors/iceberg/table-changes.md)查询 T 的 `(t0,t1]`。核对行数、值、重复次数和下游落地结果，再单独保存报表位点。没有新快照时不要构造相同端点的窗口。
5. **分批恢复流量。** 对照成功与拒绝样本，确认读取、更新、报表和告警都按预期运行，再扩大范围。保留旧入口直到完成约定观察和回退演练。继续核查[快照保留期](../connectors/iceberg/lifecycle.md)覆盖所有活跃消费者。

| 在 T 上观察到 | 哪一项可以继续 | 哪一项必须停 |
|---|---|---|
| 仅追加，两行事件都能读到，报表写出且核对成功 | 保存报表位点到新快照，再恢复该报表 | 不能仅从“追加”推断所有后续窗口都能读 |
| 部分 MERGE 已确认，7 号金额变为 70，但删除向量使报表窗口被拒 | 保留 T 已提交的数据和 S 已确认的 s1 | 报表仍停在 t0。暂停依赖它的切换，保留所需历史。不得退回 S 再写一次。恢复条件是原窗口能完整读取，或在确定快照上重建并对账下游基线、记录新起点 |
| T 可见新值，却不能证明来自本批次 | 只做只读核实 | 保持原进度，暂停新旧两方写入和自动清理，交平台核查提交归属 |

## 回退前先分清三个动作

- **切回旧入口。** 停止扩大流量，排空新集群，确认没有未决写入。先验证旧程序能读当前格式、删除文件、Schema 和权限规则，再按[升级与回退](../administration/lifecycle.md)恢复旧连接、目录与监控。旧调度从核对过的位点接手，不直接从切换前重跑。
- **恢复数据。** 切流不会撤销已发布的 INSERT、DELETE、MERGE 或 DDL。按[历史查询和隔离恢复](../connectors/iceberg/recovery.md)在新对象读回、核对并授权切换，保留原表和有效引用。未获确认前不要覆盖原表。
- **没有可逆路径。** 格式升级不等于可以降级，已过期的快照、已清除的文件和已送达外部的结果也不能靠更换二进制找回。旧引擎读不了当前表或备份无法验证时，保持暂停并移交恢复负责人。

收尾时用管理员和业务用户各复查一次结果，确认原任务与测试连接退出。仅在提交、下游进度和历史保留条件都已核实后，撤销临时权限，移除本次演练创建的对象与凭据。
