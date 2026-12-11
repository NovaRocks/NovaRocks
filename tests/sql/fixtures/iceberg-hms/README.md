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

# HMS read-only compatibility fixture

Start the already provisioned `docker/iceberg-rest/` and
`docker/iceberg-hive/` fixtures, then source their exact generated publications.
The SQL suite remains `explicit_only` and runs on 1FE+3BE with `-j 1`.
`fixture.py` does not provision images or download inputs.

Spark creates format v1/v3 partitioned tables and a v2 unpartitioned table, a v2 position delete,
a v3 deletion vector, and v2 branch/tag references. Preparation checks for a PARQUET position-delete file on v2 and a PUFFIN deletion vector on v3; the v2 rows share one file to avoid a whole-file delete. Spark changes the v2 delete mode to copy-on-write after preparing its position delete, so both mutation modes can be refused through valid SQL requests. Tables use locations under
`<generated HMS warehouse>/iru7/<unique namespace>/`. NovaRocks only reads
these tables and attempts operations expected to be refused.

The before/after evidence includes namespace/table/view lists, each table's
**current** HMS metadata location (via `TableOperations.current()`), and every
object's key, etag and size. ListObjectsV2 uses two objects per page and rejects
missing or repeated continuation tokens. Inventory covers the private namespace
location and the exact Hive default namespace locations (including `.db`) for
attempted namespace/table creation. It never compares just one table's files.
Evidence is saved under `tests/sql/.runtime/hms-evidence/<namespace>/`.

Cleanup executes Spark PURGE/DROP, then deletes remaining objects only in those
unique namespace prefixes and verifies that they are empty. Shared HMS services,
other namespaces and other worktrees are retained. Provider entry tests cover
operations that cannot be reached through SQL on an HMS-managed MV, as HMS
cannot create that target.

### 共享机器运行预算

共享消费者通过本次不可变 publication 读取机器事实，继承
`NOVA_FIXTURE_RUN_CONTEXT` 的 run 身份与原截止时间。嵌套 Spark 调用不会重置
预算；容器内 owner 负责准确进程组的终止与实际 wait。正常清理失败会返回失败，
不能以未来 TTL 清扫代替本次清理。私有 publication 保留其原有资源 owner。

### D21：最终 SQL 绑定前的固定输入

`suite.toml` 的 `case_input` 只允许这一个固定 recipe。runner 在纯定义读取和选择后，使用原运行的 budget、storage、namespace 及访问投影调用固定的 `fixture.py prepare` 路径。准备保持原 Spark CREATE/INSERT/DELETE/branch/tag 顺序，以真实 SDK metadata 冻结唯一最早的 append snapshot ID、table UUID 和 metadata location；来源与实际输入字节的 hash 随 receipt 保存。

q1 的 `verify-prepared` 核验准备回执。q11 核验首个快照 ID，q12 以同一 ID 执行 numeric `VERSION AS OF` 并核对三行数据。q13 确认主 namespace 已登记且本次兄弟 namespace 缺失。q40 保留实际 v1 数据位置的绑定。q53 对已存在的主 namespace 执行 `DROP SCHEMA … RESTRICT`，q54 对已确认缺失的兄弟 namespace 执行 `DROP SCHEMA IF EXISTS … RESTRICT`，两条语句均须返回 HMS 只读错误。q55 核对目录及对象库存，q57–q59 依次检查 MV、表和视图列举。HMS 不支持视图列举时返回零行。当前用例共 60 步，包含 40 个拒绝断言。普通发现和 dry-run 不创建数据，缺少可绑定输入时保留未绑定状态。

准备之前先持久登记 intent，清理在首次派发前登记 attempt。q60 的 Spark 清理与公共尾部共用一次派发约定。失败或 Unknown 保留原始记录和诊断。验证分别核对远端 child 的结算回执、host 进程组和 Server 的实际退出。`case_input` 绑定固定 recipe，runner 使用既有的准备、核验和清理动作。
