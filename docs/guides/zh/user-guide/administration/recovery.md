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

# 从异常到恢复确认

[运维入口](README.md) · [采样与读数](observations.md) · [生命周期](lifecycle.md)

对每次故障保留发生时间、客户端 ID、执行 ID、FE 与相关 BE 进程 ID、认证方式和首个错误。不要在共享记录里保存密钥、带签名的路径或业务原文。先做只读检查，再决定是否允许新的写操作。

## 只剩两个节点，或一个也没有

按[节点缺席演练](README.md#演练一个计算节点缺席)核对下列三次采样。在隔离的 Iceberg 表里先写入 id 1、2、3，三个阶段都执行 `SELECT sum(id) FROM lake.demo_shop.s`，可用[三行示例](../storage/verify.md#一次独立检查)准备和清理。先确认同名对象属于本次演练。

| 时刻 | FE 两个就绪探针 | 合格节点 | 实际读表 |
|---|---|---|---|
| 初始 | 均为 200 | 3，保留各进程 ID | 6 |
| BE3 已退出且 FE 观察到缺席 | 均为 200 | 2，余下两台进程 ID 不变 | 6 |
| BE3 再次通过核验 | 均为 200 | 3，BE3 安装名不变且进程 ID 更新 | 6 |

这里检查 `/readyz` 和 `/cluster-readyz`。BE3 停机时它自己的主监听不可达。缺席后仍可查，不代表受影响的旧请求会重新执行。全部不可用时，按[节点发现](cluster.md)区分没有公告、地址冲突、Control 核验失败、版本不符与指定 Catalog 不匹配。先恢复预期进程和资格，再用原身份发起新的只读查询。

## 从第一个失败点选择后续动作

| 现象 | 证据与可能原因 | 下一步 | 恢复确认 |
|---|---|---|---|
| 能列目录，读表失败 | FE 能读目录，某个 BE 的本地定义、文件路径、存储访问或 Data RPC 仍可能失败 | 按[分段访问](../storage/verify.md#从首个失败点继续)逐角色比对定义、请求类型和错误码。确认读的是实际列 | 对同一表按键读取列值，并确认受影响角色的访问已成功 |
| 查询未开始计算 | 按[排队实验](queue.md)区分尚未首次取页、队列等待、已获准和队列满 | 交叉检查 `admitted_queries`、`queued_queries`、原 ID 的 `queuedTime` 和剩余期限。先限制额外请求 | 等待回落，原有请求状态可解释，新请求取得结果 |
| 获准后迟迟未结束 | 执行期限包含队列时间，计划、扫描、交换、内存等待和客户端停读都会占用时间 | 对照[实际计划](../performance/profile.md)、终页和每个 BE 的活动。不要靠延长清理期限处理执行慢 | 相同输入得到正确值，时间变化与相应工作量或等待项一致 |
| 内存不足或请求被拒 | 记录错误名与具体限额。全查询 `query.max-memory`、单节点 `query.max-memory-per-node`、BE 内存池与进程常驻量范围不同 | 按[集群查询内存](resources.md#集群查询内存)与[Worker 压力](resources.md#worker-压力与进程保护)核对倾斜、同时运行数、残留、缓存预算和缺失采样 | 同一输入在目标并发下可完成，各进程等待与占用回落，监控无缺项 |
| 断连或取页失败 | 比对最后成功的页、原查询状态、客户端空闲时间与连接写出失败 | 仍在保留期且没有前进时只重取原页。超过可取范围先查[查询历史](queries.md#查询详情与历史) | 未重复消费页，核实最终状态。要重新跑读请求时记录新快照 |
| 发布结果未知 | 断线和 SQL 取消都不能证明外部没有效果。新文件存在也不能证明已经提交 | 暂停重试，按[提交核验](../connectors/iceberg/lake-publication.md#不确定提交)核对原操作、快照、表身份和提交标记，避免删除可能已引用的文件 | 已确认提交就对账，已确认未提交才评估重试。仍未知时保留材料，停止自动动作 |
| FE 重启后改写消失 | 湖上对象、点名读取和新的候选索引是不同事实。启动后对账尚未完成或候选已过期 | 查[物化视图恢复](mv-management-continuation.md#改写候选何时恢复)。对照基表、点名读取、后台扫描和 EXPLAIN | 先确认结果正确，再核对候选是否符合当前快照。不为填索引盲目刷新 |
| 服务长时间不退出 | 查看排空开始、剩余查询、分离工作和 `NOVAROCKS_ROLE_FINAL_TIMEOUT`。退出码不能单独证明正常排空 | 停止新入口，保留旧查询取页和取消路径，按[角色时限](lifecycle.md#启停顺序)分别查排空与最终清理 | 进程及监听退出，记录是否触发最终超时，写入另行对账 |

本节的节点缺席与排队可直接按示例演练。内存压力、全部节点不可用、外部存储拒绝、提交未知和重启时改写缺失按对应机制列出诊断方法，未模拟所有故障组合。

## 切换前保留什么

保存每个进程的程序版本、实际目录、端口、进程标识和脱敏配置，另行保管受保护的原材料。把切流时仍未完成的写入单列。按[版本切换](lifecycle.md#升级集群)恢复同版角色，重新核验成员、目录、读表与一次专用表写入。新 FE 能从配置和后续公告重建成员、从湖上恢复对象和改写候选。旧会话、原查询的历史和本地清理证据不能从新 FE 推回。回退二进制前还要确认旧版能解释期间发布的湖上格式，不能以切换进程撤销外部写入。

从[同版 BE 替换](replace-worker.md)逐项排查成员缺席、同名旧记录和已合格却无法读取对象。
