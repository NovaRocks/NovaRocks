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

# 验证一个函数从声明到用户示例的完整路径

[测试选择](README.md) · [重载实现](../development/functions.md) · [参考维护](../contributing/references.md)

## 从干净检出开始

在仓库根记录版本。按[开发环境](../getting-started/README.md)准备 Rust 依赖和对应的构建工具，文档检查使用 Node.js 22。以下验证不需要数据湖。

```bash
git status --short
git rev-parse HEAD
rustc -Vv
cargo metadata --locked --no-deps --format-version 1 > /dev/null
rg -n 'reverse::definition|Profile::new\("reverse"\)' novarocks/scalar
rg -n 'reverse\(' tests/sql/correctness/function/sql/function_intrinsic_admission.sql
cargo test --locked -p novarocks-builtin-functions --test it \
  mixed_catalogue::mixed_reverse_dispatches_all_three_overloads_by_name_and_exact_identity -- --exact
```

预期定位到文本和数组两处登记，SQL 一处合法零行查询、一处错误参数个数。Rust 汇总应有 `1 passed`。若匹配零条，从[集成入口](../../../../../novarocks/scalar/builtin-functions/tests/it/main.rs)和[混合目录测试](../../../../../novarocks/scalar/builtin-functions/tests/it/mixed_catalogue.rs)核对名字，不把进程退出码当成用例数。

## 选对下一步

- **选择或执行差异。** 从[已有输入与预期](cases.md)对比合法返回、列声明和错误阶段，再跑[三个实际重载](../development/functions.md#先固定用户能看到的行为)。没有数据行时仍应检查列声明。只验证 SHOW FUNCTIONS 无法覆盖逐行求值。
- **配置或计划变化。** 确认运行程序的 `--build-info`，固定同一份 Session 和表快照，再按[配置追踪](../development/settings.md)逐层比对。计划描述和实际工作量要分开。
- **跨角色失败。** 记录节点身份、客户端 ID、原日志、首个失败和清理状态。先看[调试记录](../development/debugging.md)，再从受影响的 SQL 或分布式场景中选测试。纯文档改动若未影响 runner 输入，按示例与链接范围核对即可。

## 复核公开参考

```bash
npm ci --prefix tools/ci/docs-links --ignore-scripts --no-audit --no-fund
npm --prefix tools/ci/docs-links test
npm --prefix tools/ci/docs-links run check
tools/ci/docs-reference.sh check
git diff --check
git status --short
```

第一项测试验证检查器的正反例。第二项核对当前索引、解释标题、普通链接和可达性。脚本再编译同版产品，检查配置、会话和函数声明生成后是否一致。若失败先按[缺项样例](../contributing/references.md#用检查器演示缺一个重载)确认错误属于声明、正文还是跳转。保留实际执行数、跳过项和环境条件，区别于远端 CI。
