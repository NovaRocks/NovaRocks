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

## 继续实践

- 了解[重载选择、行函数和空值](functions.md)，比较同一名字在两个函数包中的实现。
- 沿[优化器、计划包和算子](plans.md)检查计划变化会影响哪些执行阶段。
- 从[Iceberg 读取与提交](iceberg.md)追踪分片、字段身份和实际可见结果。
- 对照[调试步骤](debugging.md)和[测试用例](../testing/cases.md)把现场现象写成回归。

## 其他模块

| 改动 | 需要核对的约束 |
|---|---|
| 表达式、转换或运算符 | [表达式入口](expression-layer-legacy.md)与[类型、来源和构造责任](typed-execution-types.md) |
| 计划编码、传输与消费 | [计划包的容量和准入](compiled-package-admission.md) |
| 执行中持有缓冲区 | [内存边界](memory-boundary.md) |
| Connector 能力、数据格式和公共接口 | [SPI 与公共编解码](spi-boundary.md) |
| 本地状态、重启及兼容性 | [StateStore 退役与升级](state-store-boundary.md)与[运行时恢复](../../user-guide/administration/disposable-frontend.md) |
