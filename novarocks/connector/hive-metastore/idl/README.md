<!-- SPDX-License-Identifier: Apache-2.0 -->

# Hive Metastore 只读 Thrift 接口

绑定由 Apache Thrift 0.19.0 编译器生成，构建和运行 NovaRocks 不需要安装该编译器。Rust 运行库使用 Apache Thrift 0.25.0。输入和生成物遵守 Apache License 2.0。按以下相对路径准备上游发布文件。校验值由 [generate.py](generate.py) 中的 `SOURCES` 固定。

| 路径 | 来源 |
|---|---|
| `4.0.1/hive_metastore.thrift` | [Apache Hive 4.0.1](https://github.com/apache/hive/blob/rel/release-4.0.1/standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift) |
| `4.0.0/hive_metastore.thrift` | [Apache Hive 4.0.0](https://github.com/apache/hive/blob/rel/release-4.0.0/standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift) |
| `3.1.3/hive_metastore.thrift` | [Apache Hive 3.1.3](https://github.com/apache/hive/blob/rel/release-3.1.3/standalone-metastore/src/main/thrift/hive_metastore.thrift) |
| `4.0.1/share/fb303/if/fb303.thrift` | [Apache Thrift 0.16.0](https://github.com/apache/thrift/blob/v0.16.0/contrib/fb303/if/fb303.thrift) |

在仓库根目录运行，`HMS_IDL_ROOT` 指向上表的共同根目录。

```sh
python3 novarocks/connector/hive-metastore/idl/generate.py "$HMS_IDL_ROOT"
git diff --exit-code -- novarocks/connector/hive-metastore/src/wire/generated.rs
```

先用编译器的 JSON 后端解析三版方法和字段，再按方法名和消费的字段选取依赖闭包，最终由 Rust 后端编译。只暴露读取和 `set_ugi` 所需的线协议。Thrift 未显式指定必填的返回字段可在读取时缺省。投影用 optional 保留这一事实，避免 Rust 后端用零或空串填充它们。字段号、类型、枚举值和必填约束来自原定义。编译器随客户端生成的服务端处理器留在私有模块中，不注册服务。

| 调用 | 3.1.3 | 4.0.0 | 4.0.1 |
|---|---|---|---|
| `get_table_req`、表统计、分区统计 | 目录字段 4、4、5 | 同左 | 同左 |
| `get_table` | 有 | 有 | 已移除 |
| `get_partitions_by_names` | 异常 1、2 | 增加 3 InvalidObjectException | 同 4.0.0 |

旧查表方法仅取自 4.0.0 的定义。只有首选方法明确返回 UNKNOWN_METHOD 时才可选用。上表记录 IDL 能力，真实服务读回需单独执行多版本场景。
