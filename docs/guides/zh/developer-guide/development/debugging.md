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

# 在本机定位一次失败

[构建环境](../getting-started/README.md) · [请求路径](../architecture/request.md) · [验证选择](../testing/README.md)

## 确认使用了哪份程序

在仓库根目录执行。以下命令使用本工作树默认的开发构建位置，若设置了 `CARGO_TARGET_DIR` 则从该目录取程序。

```bash
git status --short --branch
git rev-parse HEAD
cargo metadata --locked --no-deps --format-version 1 |
  jq -r '.packages[] | select(.name=="novarocks-server") | .manifest_path'
cargo build --locked -p novarocks-server --bin novarocks
BIN="${CARGO_TARGET_DIR:-target}/debug/novarocks"
"$BIN" --build-info | jq '{source_commit}'
```

对照提交、工作树是否有未提交修改和正在运行的程序。开发构建、已解包的安装目录和容器内镜像可能来自不同提交。重新编译后，用新程序重启要验证的实例。记录 FE 和每个 BE 的版本。按[分布式部署](../../user-guide/deployment/README.md)启动时，使用同次构建和相匹配的角色目录。

## 用两条查询分开绑定和执行

```sql
SELECT reverse(1, 2) WHERE FALSE;
SELECT reverse('沪A') AS reversed;
```

第一条预期 `FUNCTION_NOT_FOUND`。即使筛选条件恒假，分析阶段仍要解析调用。第二条应得到 A沪，实际走了文本求值和结果编码。若第一条结果改变，先查签名与重载。第二条的值不符时，先看参数类型、字符遍历和字节显示。具体实现见[多重载函数](functions.md)。

在自己的调试进程上设置断点时，从前台运行的实际角色开始。用[命令行运行方式](../../user-guide/deployment/README.md#启动两个进程)为每个角色单独保存输出。

| 现象 | 先跟踪哪个进程 | 建议观察点 |
|---|---|---|
| 语法、名字或重载错误 | FE | `admit_trino_statement`、类型推导和 `resolve_expr` 所在模块 |
| 计划不符 | FE | `reorder_chain` 的资格判断、候选及最后选中的物理计划 |
| 计划包传递后被拒绝 | FE 和对应 BE | FE 编码、Worker 的准备记录和本地编译错误。先核对版本与计划包身份 |
| 实际行值不符 | 产生该批次的进程 | 按 `query_id` 和 Task、算子定位输入、输出及选择行。常量可能已在规划阶段求值，改用实际列再验证 |
| 角色迟迟未退出 | 对应进程和 FE | 任务退出、结果缓冲、外部访问、排空与最终超时日志。参见[启停](../../user-guide/administration/lifecycle.md) |

暂停进程会影响心跳、节点公告、RPC 和查询时限。断点下看到的失联要在正常速度下另做对照，性能数据也应单独采集。只对自己启动的隔离实例操作。

## 留下一份别人能复现的记录

1. 记录提交、构建配置、角色数、查询 ID 和输入。外部数据应记录表身份、快照与字段类型，不记录凭据。
2. 在删减 SQL 前先保存原始输出、错误名及原计划。每次只删除一个条件或输入，确认失败还在。若去掉外部表便不再复现，保留相应文件或可生成同类内容的步骤。
3. 修复后在相同输入上复测，增加一条不应受影响的对照。保留[最接近行为的回归测试](../testing/cases.md)和必要的跨进程证据。
4. 按[停机顺序](../../user-guide/deployment/README.md#正常停机)退出测试集群，检查监听、日志和独占的临时对象。对未执行的层次直接写明范围和原因。
