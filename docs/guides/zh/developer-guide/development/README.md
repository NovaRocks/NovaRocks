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

# 从一个公开函数追到执行结果

[扩展接口和测试入口](extensions.md) · [从部署默认值追到计划](settings.md) · [三种 reverse 实现](functions.md#逐个对照-rust-接口)

[开发者手册](../README.md) · [首次验证](../getting-started/README.md) · [测试](../testing/README.md)

`current_groups()` 是一个零参数会话函数。它返回当前语句调用者的组名数组。用它可以同时检查公开签名、参数校验和调用者身份。普通列运算的执行路径见[表达式与类型](#其他模块)。

## 从 SQL 核对签名

在[本地实例](../../user-guide/getting-started/README.md)的 CLI 中分别执行。

```sql
SHOW FUNCTIONS LIKE 'current!_groups' ESCAPE '!';
SELECT current_user, current_groups();
```

第一条应显示一条标量签名，参数为空，返回 `array(varchar)`。在自报用户 `root` 且未配置组提供器时，第二条返回 `root` 与空数组。下面是反例。

```sql
SELECT current_groups(1);
```

期望 `FUNCTION_NOT_FOUND`。遇到意外行为时，沿下面的路径逐层核对。

## 从声明到结果

1. [系统函数包](../../../../../novarocks/scalar/system-functions/src/lib.rs)调用 `register_session_scalar`。[SessionScalar](../../../../../novarocks/scalar/functions/src/session_scalar.rs) 定义函数身份、返回类型、参数绑定、公开签名和求值。
2. [内建函数组合](../../../../../novarocks/scalar/builtin-functions/src/lib.rs)引入系统函数包。[Server 组合](../../../../../novarocks-server/library/src/composition.rs)将其与 Iceberg 函数组合，再由[执行目录安装](../../../../../novarocks-server/library/src/compiled_composition.rs)核对受支持的实现。
3. [公开重载](../../../../../novarocks/scalar/functions/src/pure_catalogue.rs)经 `public_function_overloads()` 提供给 [SHOW FUNCTIONS](../../../../../novarocks/server/coordinator/src/query_execution/completion_facts/system_source/show.rs) 和[签名文档生成器](../../../../../novarocks-server/library/examples/documentation.rs)。对照[用户索引](../../user-guide/functions/index.md#c)，不要手工增加索引行。
4. [解析函数调用](../../../../../novarocks/sql/planner/src/analyzer/resolve_expr.rs)时，`session_scalar` 找到声明，`bind` 检查参数个数。带一个参数的写法在这里失败。成功时，[type_session_scalar](../../../../../novarocks/sql/planner/src/analyzer/expression_typing.rs) 从本条语句的 `connector_identity().groups()` 取得组，交给原声明求值。
5. [Rust 用例](../../../../../novarocks/scalar/builtin-functions/tests/it/public_function_metadata.rs)分别使用有组和无组的输入。[SQL 用例](../../../../../tests/sql/correctness/session/sql/session_prepared_identity.sql)还会在一个无效的会话设置之后执行预编译语句，[预期结果](../../../../../tests/sql/correctness/session/result/session_prepared_identity.result)中两行都带空数组。

要修改公开能力，先在实际声明和实现处解释变化，更新相关断言，再按[维护生成资料](../contributing/README.md#维护生成资料)重建并检查差异。只修改讲解时核对示例即可。

## 在独立副本重放改动

从[一次连接的真实进程](../architecture/join.md)挑出需要修改的层次。后续练习使用该版本已有的实现。先准备 [Rust、构建依赖和 SQL 客户端](../../user-guide/getting-started/README.md#1-准备源码和客户端)。下列命令在同一个 Bash 终端执行。构建目录可能需要数十 GiB，先查剩余空间。使用一次性检出，避免把练习名字、实验断言或未接好的分支带进产品。

```bash
SOURCE=$(git rev-parse --show-toplevel)
cd "$SOURCE"
mkdir -p logs/experiments
LAB=$(mktemp -d "$SOURCE/logs/experiments/guide.XXXXXXXX")
git worktree add --detach "$LAB/tree" HEAD
cd "$LAB/tree"
export CARGO_TARGET_DIR="$PWD/target"
git rev-parse HEAD
git status --short
cargo build --locked -p novarocks-server --bin novarocks
"$CARGO_TARGET_DIR/debug/novarocks" --build-info
```

起点只包含 HEAD 中已提交的文件。核对 `--build-info` 的 `source_commit`，另存本次 `git diff`。同一提交上未提交的改动不会改变这个哈希。若后续版本调整了符号，先在副本按现有入口核对，别把整段旧实现覆盖上去。

1. 在 `$LAB` 下另建运行目录。按[独立进程部署](../../user-guide/deployment/README.md)配置 1 FE 和 3 BE，给它们专用端口、数据和日志，直接用本次 `$CARGO_TARGET_DIR/debug/novarocks` 启动各角色。涉及 Iceberg 时[给每个角色装 lake](../../user-guide/getting-started/first-iceberg-table.md#为每个角色安装-lake)，使用独占 Schema。不要把其他集群的配置或机密放入工作树。
2. 先查成员与当前结果。修改 Rust 后，在副本执行相同的 `cargo build`。先停齐原角色，再用新构件逐个启动，核对三个 BE 都已就绪。运行中的进程不会因覆盖磁盘文件而自动加载新实现。SQL 请求分别保留成功值、错误名和输出列元数据，方法见[HTTP 客户端](../../user-guide/clients/http.md)。
3. 做参考检查时在副本执行 `npm --prefix tools/ci/docs-links ci`，使用仓库锁文件。`tools/ci/docs-reference.sh check` 从本检出的 Rust 声明重建后比较。只跑已提交 Markdown 的检查无法证明声明没变。
4. 每个练习结束先清理自己的表，按[正常停机](../../user-guide/deployment/README.md#正常停机)退出各进程，确认端口释放。逐个检查并撤销本练习的文件。连续做下一例时要确保 `git status --short` 为空，重新构建并确认入口已还原。

最后一次结束，确认不再需要副本内的未跟踪资料和构件，检查没有未保存改动再移除这一个 worktree。`$LAB` 下运行目录的日志和证据仍在，按需保留并妥善清理本次凭据。

```bash
git diff --check
git status --short
cd "$SOURCE"
git worktree remove "$LAB/tree"
```

## 继续实践

- [动手安装一个文本标量](scalar-practice.md)，看重载、空值和参考覆盖如何一起验证。

- 了解[重载选择、行函数和空值](functions.md)，比较同一名字在两个函数包中的实现。
- 沿[优化器、计划包和算子](plans.md)检查计划变化会影响哪些执行阶段。
- 从[Iceberg 读取与提交](iceberg.md)追踪分片、字段身份和实际可见结果。
- [补回 TABLE 查询的输出列并逐层验证](table-practice.md)。

- [重放内连接的非空推导并保护外连接的保留行](join-rule-practice.md)。

- [验证 Iceberg 表级大小覆盖是否真的影响新文件](iceberg-practice.md)。

- 对照[调试步骤](debugging.md)和[测试用例](../testing/cases.md)把现场现象写成回归。

## 其他模块

| 改动 | 需要核对的约束 |
|---|---|
| 表达式、转换或运算符 | [表达式入口](expression-layer-legacy.md)与[类型、来源和构造责任](typed-execution-types.md) |
| 计划编码、传输与消费 | [计划包的容量和准入](compiled-package-admission.md) |
| 执行中持有缓冲区 | [内存边界](memory-boundary.md) |
| Connector 能力、数据格式和公共接口 | [SPI 与公共编解码](spi-boundary.md) |
| 本地状态、重启及兼容性 | [StateStore 退役与升级](state-store-boundary.md)与[运行时恢复](../../user-guide/administration/disposable-frontend.md) |
