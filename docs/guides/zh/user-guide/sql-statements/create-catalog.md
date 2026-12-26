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

# CREATE CATALOG

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

在当前开发 FE 的内存目录中登记一个 Catalog。正式部署使用每个角色上的配置文件。

## 语法

```text
CREATE CATALOG [ IF NOT EXISTS ] name USING connector [ WITH (key = value [, ...]) ]
```

名称是后续查询的第一段。`USING iceberg` 选择 Connector。含句点的属性名要作为完整标识符加双引号。属性由对应 Connector 校验。不要在 SQL 中放入真实长期凭据，查询历史可能保留语句文本。

FE 使用 `catalog.management=dynamic` 与 `catalog.store=memory`，BE 使用 dynamic 并省略 store。发布构建会在预检时拒绝这种模式。静态模式不支持这条语句。新建成功表示 FE 已在本地建立并发布目录实例。实际读表还需要匹配的 BE 定义、网络和本地授权。

## 同名目录与重试

即使使用 `IF NOT EXISTS`，仍会检查权限、求值属性并校验 `USING` 后的连接器名格式。已有名字会跳过新实例的插件查找和配置校验，保留原配置。省略 `IF NOT EXISTS` 时返回 `ALREADY_EXISTS`。开发模式下，内置的 `system` 和 `default_catalog` 都按已有名字处理，不允许删除。

确认本次 CREATE 在发布前因本地物化失败时，可以改正参数后用同名重发。若消息包含 `do_not_retry=true`，不要重试。连接中断、超时或缺少该标记都不能证明重试安全，先核实当前目录及其配置。

## 示例

只在[开发动态目录](../configuration/catalogs.md#开发动态目录)按角色启用后的隔离实例中运行。将本机 REST 地址换成测试服务的实际地址，先确认没有同名 Catalog。

```sql
CREATE CATALOG ref_lake USING iceberg WITH (
    "iceberg.catalog.type" = 'rest',
    "iceberg.rest-catalog.uri" = 'http://127.0.0.1:28102'
);
SHOW CATALOGS LIKE 'ref_lake';
```

结果列中应有 ref_lake。名称已存在时先检查绑定的服务，再决定是否复用。FE 重启后该内存登记消失。

## 相关操作

[DROP CATALOG](drop-catalog.md) · [角色本地配置](../configuration/catalogs.md)
