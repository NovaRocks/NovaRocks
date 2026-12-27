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

# Connector 与公共编解码边界

| 包 | 拥有的契约 |
| --- | --- |
| `novarocks-connector-types` | 中立身份、catalog 和 schema 事实、公开载体、规范源类型、读写草稿。执行类型直接引用这一层。 |
| `novarocks-connector-api` | Connector 编译与验证、请求上下文、范围绑定、保留载荷和角色端口。可执行读程序、读关系和写布局的验证成品由这一层签发。 |
| `novarocks-resource-api` | 中立资源请求、存储与资金契约、保留缓冲的 Pin。运行时账本由实际资源所有者持有。 |
| `novarocks-rpc-codec` | Protobuf 与中立事实之间的投影、公共预检和错误字段路径。读写的 Connector 私有数据沿传入的 binding 交给原 Connector。 |

## 扫描与清理

Worker 将原 Task 的范围、取消视图、期限与内存入口交给扫描，Iceberg 为 split 派生停止令牌。Driver 关闭直接管理的页流，并继续收敛自己管理的准备工作。底层文件 future 按冻结的期限与停止令牌运行，并持有实际 I/O 槽位。结果缓冲按最后一个持有者的生命周期退款。读失败沿原结果通道返回，等待者已经离开时由文件服务记录迟到的错误。提交清理使用独立上下文，继续持有原预算、resolver 和 writer permit。见 [ADR-0320](../../../../adr/ADR-0320-cancel-scan-reads-without-waiting-for-file-io.md)。

## 依赖审查

审查四个包的生产 normal 闭包及实际启用的特性、平台组合。允许所需的 Arrow array、schema、data 和 buffer 子包。Tokio、控制运行时、Arrow 总包与计算内核留在宿主。Connector API 的测试专用 Tokio 和 IPC 依赖按 dev 边审查。Connector Types 与 Resource API 通过中立数据表达事实，执行类型只依赖前者。Protobuf 投影留在 RPC codec。Connector 安装和执行、角色运行时和资源账本留在各自的 owner 内。

依赖方向通过 crate 结构与代码评审维持。相关依据见 [ADR-0058](../../../../adr/ADR-0058-crate-boundaries-enforce-isolation-not-source-shape-guards.md) 和 [ADR-0190](../../../../adr/ADR-0190-dependency-direction-by-structure-and-review.md)。目录的角色分工与旧库升级见 [StateStore 退役说明](state-store-boundary.md)。
