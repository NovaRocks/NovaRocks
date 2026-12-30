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

# ADR-0469：按表访问绑定 Iceberg 文件凭据

## 问题

订单表和退款表都可能得到覆盖整个仓库的 S3 前缀。若按目录和前缀合并授权，先读的表会决定另一张表的签名身份。定义者视图与直读还可能用不同用户访问同一批文件。撤销退款表权限后，查询应在读取退款文件时失败，订单表仍可独立读取。

## 决策

沿用 [ADR-0145](ADR-0145-freeze-query-semantics-before-attempt-access.md)、[ADR-0151](ADR-0151-credential-renewal-is-driven-by-the-consumer.md)、[ADR-0292](ADR-0292-install-catalogs-and-credentials-per-native-role.md) 的输入冻结、消费方续期和角色本地部署。表访问继承 [ADR-0463](ADR-0463-bind-iceberg-rest-authorization-to-each-reader.md) 的原始读者。对外采用 Trino 484 的 `IcebergRestCatalogFileSystemFactory` 和 Iceberg 1.12 的 `RESTSessionCatalog`、`LocationUtil` 规则。

1. 一次表观察生成一个集合引用。FE 保管文件材料和本地续期能力。扫描、写入与收尾携带原引用。Worker 在指定集合和目录中按原始文件地址选择凭据。Task 与凭据公告只传引用、公开范围、次序、取得方式、刷新策略和原表委派需要的用户上下文。
2. 目录、表、前缀逐键覆盖。保留根和原始前缀。去掉前缀末尾的斜杠后比较，保留 `://`，以原串的 UTF-16 长度决定优先级。等长按首次出现顺序，重复项更新值并保留位置。没有命中前缀才选根。选定后缺权或过期不会再试其他项。按实际文件判断覆盖，表根可不在授权内。
3. 已发布表可用原表委派或独立 GET。前者核对表 UUID，按原访问重建角色本地会话。后者按合并的文件配置直接选 token 或 credential，核对获准的目标地址。只有 FE 可用的项保留在匹配顺序中，Worker 选中时拒绝。暂存目标尚无稳定的表读取路径，必须有独立端点。准备已生效后发现无法使用，保留原暂存结果。发布和清理沿用暂存目标的集合。[替换已有表](ADR-0468-publish-iceberg-replacements-against-the-original-table.md)时，按原目标表的观察结果取得授权，即使来源覆盖同一位置也不能共用来源表的授权。
4. 进程内签名方按集合、范围、租约代次与取得方式隔离。每个 Worker 自行首次获取，协调器的材料到期时间不决定 Worker 能否首取。有效期未知时不预取。服务端首取返回已过期材料时直接拒绝。禁用刷新时，Worker 在该次授权内持有首次取得的凭据，缓存淘汰或重复公告不会触发再次获取。材料过期后拒绝访问。续期只替换原范围，新尝试可按相同表 UUID 重新取得覆盖。同一范围省略已声明的独立端点时保留原端点。
5. 公告接受超过 64 项的集合。初始传输和增量传输共用解码预算。退役字段保留协议编号，升级时同时更新 FE 和 BE。

## 代价与验证

按表隔离可能增加目录调用和签名客户端数。底层文件页仍按 [ADR-0460](ADR-0460-select-iceberg-file-caches-per-catalog.md) 复用，每次访问在取页前独立授权。RPC 测试覆盖 65 项、多字节前缀、可缺来源和拒绝超预算的消息。显式场景 `oauth/table-storage-credentials` 记录 SQL 结果、签发角色和 MinIO 实际验证的文件请求。默认开发验证不执行此场景。
