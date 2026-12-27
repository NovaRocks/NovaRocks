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

# DROP CATALOG

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

撤销开发 FE 的动态目录登记。操作前先保存可重建的目录配置，并停止依赖它的工作。

## 语法

```text
DROP CATALOG [ IF EXISTS ] name [ RESTRICT ]
```

`IF EXISTS` 用于处理名称已不存在的情况。当前拒绝 CASCADE。静态配置要按各角色的部署流程修改，不能用本命令代替。删除登记不会替你检查湖上所有对象是否已清理。

开发模式下，内置目录 `system` 和 `default_catalog` 均不可删除，带 `IF EXISTS` 也会返回 `NOT_SUPPORTED`。已经绑定旧目录的查询可以继续使用原实例。

## 重发的风险

每条 DROP 都按取得变更锁时的名字选择目录。如果第一次请求已生效，其他会话随后重建了同名目录，再次执行会删除新目录。即使带 `IF EXISTS` 也一样。看到 `do_not_retry=true` 时不要重试。缺少该标记也不能证明重试安全，先核对第一次执行的结果和当前目录身份。

## 示例

只删除 [CREATE CATALOG](create-catalog.md) 示例建立的开发目录。

```sql
DROP CATALOG IF EXISTS ref_lake;
SHOW CATALOGS LIKE 'ref_lake';
```

本次创建的名称应从查询结果消失。仍可见时先核对当前 FE、目录模式和实际名称。需要恢复访问时重新提交原定义，再核对目标表。

## 相关操作

[CREATE CATALOG](create-catalog.md) · [集群配置](../configuration/README.md)
