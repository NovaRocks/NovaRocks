---
id: ADR-0471
title: "Bind Iceberg storage credentials to the table access"
domain: [provider-spi, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0145
    scope: "新尝试可采用原表重新签发的范围。表 UUID 和冻结的元数据保持不变，按实际文件选取授权。"
    link: "ADR-0145-freeze-query-semantics-before-attempt-access.md"
  - id: ADR-0151
    scope: "委派范围保留原文与顺序。首次获取、刷新开关与可选到期时间独立判断。"
    link: "ADR-0151-credential-renewal-is-driven-by-the-consumer.md"
  - id: ADR-0292
    scope: "角色沿原表委派重建 USER 上下文。独立端点只使用本角色可以取得的等价授权。"
    link: "ADR-0292-install-catalogs-and-credentials-per-native-role.md"
related: [ADR-0460, ADR-0463, ADR-0468]
date: 2026-12-30
provenance:
  - "discussion: 2026-12-29 Trino 484 REST table access and worker storage credentials"
code-anchors:
  - "novarocks/connector/iceberg/src/loaded_table.rs (IcebergVendedSet)"
  - "novarocks/connector/iceberg/src/typed_boundary/worker_files.rs (WorkerFiles)"
  - "novarocks/execution/worker/src/credential_slot.rs (NodeExecutionCredentialSlot)"
---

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

# ADR-0471：按表访问绑定 Iceberg 文件凭据

## 问题

访问同一仓库前缀的多个读者如何从规划到清理分别使用原表授予的文件权限？

## 背景与执行事实

订单表和退款表都可能得到覆盖整个仓库的 S3 前缀。若按目录和前缀合并授权，先读的表会决定另一张表的签名身份。定义者视图与直读还可能用不同用户访问同一批文件。撤销退款表权限后，查询应在读取退款文件时失败，订单表仍可独立读取。

FE 从一次 REST 表响应建立 `IcebergVendedSet`。它把不含秘密的引用交给读写绑定。规划 Split 时，`WorkerFiles` 检查 BE 能否取得所选文件的授权，FE 自己读的元数据沿用本机授权。BE 通过 `NodeExecutionCredentialSlot` 解析这次执行收到的描述并在本机取得材料。

## 考虑过的选项

- 按目录和文件前缀共享签名方能减少取得凭据的次数。不同表可授予相同前缀，命中前缀不能证明读者有权使用这份授权，设计上否决。
- 由 FE 把已取得的材料随 Task 发给 BE 可以省去 BE 首次取权，但会把 FE 私有凭据扩散到执行协议，也无法让签名方按本机授权独立续期，设计上否决。
- 按原表访问区分授权。每个角色只取得自己需要的材料，对同一表内的文件按 Trino 的匹配规则选择。

## 裁决

沿用 [ADR-0145](ADR-0145-freeze-query-semantics-before-attempt-access.md)、[ADR-0151](ADR-0151-credential-renewal-is-driven-by-the-consumer.md)、[ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) 的输入冻结、消费方续期和角色本地部署。表访问继承 [ADR-0463](ADR-0463-bind-iceberg-rest-authorization-to-each-reader.md) 的原始读者。对外采用 Trino 484 的 `IcebergRestCatalogFileSystemFactory` 和 Iceberg 1.12 的 `RESTSessionCatalog`、`LocationUtil` 规则。

1. 一次表观察生成一个集合引用。FE 保管文件材料和本地续期能力。扫描、写入与收尾携带原引用。Worker 在指定集合和目录中按原始文件地址选择凭据。Task 与凭据公告只传引用、公开范围、次序、取得方式、刷新策略和原表委派需要的用户上下文。
2. 目录、表、前缀逐键覆盖。保留根和原始前缀。去掉前缀末尾的斜杠后比较，保留 `://`，以原串的 UTF-16 长度决定优先级。等长按首次出现顺序，重复项更新值并保留位置。没有命中前缀才选根。选定后缺权或过期不会再试其他项。按实际文件判断覆盖，表根可不在授权内。
3. 已发布表可用原表委派或独立 GET。前者核对表 UUID，按原访问重建角色本地会话。后者按合并的文件配置直接选 token 或 credential，核对获准的目标地址。只有 FE 可用的项保留在匹配顺序中，Worker 选中时拒绝。暂存目标尚无稳定的表读取路径，Worker 需要写入时必须有独立端点。准备已生效后发现无法使用，保留原暂存结果。发布和清理沿用暂存目标的集合。[替换已有表](ADR-0468-publish-iceberg-replacements-against-the-original-table.md)时，按原目标表的观察结果取得授权，即使来源覆盖同一位置也不能共用来源表的授权。
4. 进程内签名方按集合、范围、租约代次与取得方式隔离。每个 Worker 自行首次获取，协调器的材料到期时间不决定 Worker 能否首取。有效期未知时不预取。服务端首取返回已过期材料时直接拒绝。禁用刷新时，Worker 在该次授权内持有首次取得的凭据，缓存淘汰或重复公告不会触发再次获取。材料过期后拒绝访问。续期只替换原范围，新尝试可按相同表 UUID 重新取得覆盖。同一范围省略已声明的独立端点时保留原端点。
5. 公告接受超过 64 项的集合。初始传输和增量传输共用解码预算。退役字段保留协议编号，升级时同时更新 FE 和 BE。

### 签名目录与文件委派

沿用 [ADR-0175](ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md) 的最终请求签名。AWS 签名身份、用户或端点授权、文件凭据各有独立的有效期。每个角色只用自己的 AWS 身份签署目录请求。独立 GET 在 USER 下要求端点自己的授权，不重新交换读者。按原表取权则重建原读者并验证 UUID。拒绝后不得改用其他身份、范围或路由。

签名目录立即创建只返回元数据时，FE 可在该次创建的授权下加载已发布表，核对原 UUID 和位置后取得首份授权。已有集合不匹配或材料残缺则失败。暂存表不能按名称加载。仅 FE 执行的空表创建可以使用创建响应中的本地授权，需要 BE 写入时仍须有独立获取路径。首次取权和后续刷新分开裁决。

普通建表由 FE 以原目录变更的操作 ID 隔离授权。原操作持有凭据，直到目录结果核实和本机 I/O 退出。请求副本只能借用它，不能转交 Worker。CTAS 和 ANALYZE 则沿用原执行的凭据收集器，按规划时固定的目录版本绑定。分布式执行在每次尝试中恢复语句生效的用户会话和时区，独立设置本次截止时间和文件授权。

## 接受的妥协

按表隔离可能增加目录调用和签名客户端数。底层文件页仍按 [ADR-0460](ADR-0460-select-iceberg-file-caches-per-catalog.md) 复用，每次访问在取页前独立授权。RPC 测试覆盖 65 项、多字节前缀、可缺来源和拒绝超预算的消息。显式场景 `oauth/table-storage-credentials` 记录 SQL 结果、签发角色和 MinIO 实际验证的文件请求。默认开发验证不执行此场景。


## 何时重新评估

若目录能明确返回可跨表复用的同一授权标识和撤销范围，或有测量表明首次取权限制并发扫描吞吐，再评估共用签名方。若 Trino 调整重复前缀、文件地址比较或刷新规则，先对照相同位置和角色的实际授权结果，再修改选择与续期实现。
