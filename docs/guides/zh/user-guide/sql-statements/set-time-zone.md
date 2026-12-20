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

# SET TIME ZONE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

设置后续请求的会话时区。

## 语法

```text
SET TIME ZONE { 'zone' | LOCAL }
```

可使用时区名。LOCAL 清除 SQL 设置，之后的时区仍取决于客户端发送的值。不要用服务器所在地点推断结果。

## 示例

新开一个 Trino CLI 会话，在同一连接里依次执行。

```sql
SET TIME ZONE 'Asia/Shanghai';
SELECT current_timestamp;
SET TIME ZONE LOCAL;
```

第二条检查时区后缀 Asia/Shanghai，具体时刻每次不同。客户端本地也使用该时区时，执行 LOCAL 后显示可能相同。

## 相关操作

[时间函数](../functions/datetime.md) · [会话属性清单](../configuration/session.md) · [HTTP 客户端](../clients/http.md)
