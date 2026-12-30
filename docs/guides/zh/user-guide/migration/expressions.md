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

# 迁移函数、类型和表达式

[按原名查差异](compatibility.md) · [目标函数签名](../functions/index.md) · [行数与重复值](queries.md)

先从应用取一条实际调用，保留参数类型和会话时区。例如字符串列里的 JSON 和已经解析的 JSON，即使输出看起来相同，列宽也可能不同。这里用 Trino 484 的文档说明源端规则。下面的替换查询和拒绝示例用于核对本版 NovaRocks。复验源端时请用原始调用，另存列类型和行值。

## 正则表达式

[Trino 484 正则函数](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/regexp.md) 使用同一套模式规则。下列两种模式在源端均可用于匹配、分割、计数和提取。目标端有条件支持，先按调用的函数分开试。

```sql
SELECT regexp_like('aaab','a{2,4}') AS in_range,
       regexp_split('aaab','a{2,4}') AS pieces,
       regexp_like('xy123','[0-9]+$') AS ends_in_digits,
       regexp_split('xy123','[0-9]+$') AS prefix_parts;
```

预期为 `true`、`["","b"]`、`true`、`["xy",""]`。第一处匹配开头的三个 a，最后一处用结尾的 123 分割，末尾空串仍在数组里。另取两组同样的参数，把函数分别换成下表各项，每次只试一项。

| 函数 | 源端对 `'aaab','a{2,4}'` 的预期 | 源端对 `'xy123','[0-9]+$'` 的预期 | 目标端对两种模式的预期 |
|---|---|---|---|
| `regexp_count` | 1 | 1 | NOT_SUPPORTED |
| `regexp_position` | 1 | 3 | NOT_SUPPORTED |
| `regexp_extract` | aaa | 123 | NOT_SUPPORTED |
| `regexp_extract_all` | `["aaa"]` | `["123"]` | NOT_SUPPORTED |
| `regexp_replace`，第三个参数给 `'#'` | `#b` | `xy#` | NOT_SUPPORTED |

这五个函数仍可用于较简单的模式。例如 `regexp_extract('xy123','[0-9]+')` 得到 123，但换成 xy123z 时也会提取出 123。若原意是校验结尾，删掉 `$` 就会误收这一行。判断订单号可沿用[月报的整串匹配](monthly-report.md#trino-484-源查询)。依赖捕获内容时另查[模式和替换文本的转义](../functions/strings.md#三处转义各管什么)。目标端 [regexp_replace](../functions/strings.md#regexp_replace) 的第三个参数只接受替换文本，无法传入逐次计算替换值的 lambda。

## JSON 路径与结果类型

依据 [Trino 484 JSON 函数](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/json.md)，先确定原调用需要的结果是文本、子文档还是多行记录。

| 原调用 | 目标端判断 | 怎么核对 |
|---|---|---|
| `json_extract_scalar(j,'$.a[1]')` | 完全支持（限所列形式）。输入 JSON 得 VARCHAR，输入 VARCHAR(x) 得 VARCHAR(x) | [同一份输入](results.md#json_extract-和-json_extract_scalar)得到文本 2。缺键和选中整个数组都得到 SQL NULL。分别测试[坏路径和坏文档](../functions/json.md#json_extract_scalar) |
| `json_extract(j,'$.a')` | 支持两种输入，均返回 JSON | 上例得到 JSON 数组 `[1,2]`。需要文本时再调用 `json_format`。需要整数和错误分流时用 [JSON_VALUE](results.md#json-路径与空值)，把缺键、JSON null、类型错误与 SQL NULL 分开 |
| `JSON_TABLE` | 支持 | 支持值列、FORMAT JSON 列、FOR ORDINALITY、NESTED PATH、PLAN、PASSING 和各列的 ON EMPTY、ON ERROR，写法见[把文档展开成行](../functions/json.md#把文档展开成行) |

## 格式化与生成行

[Trino 484 的 format](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/conversion.md) 可以按格式串输出。例如 `format('%03d',8)` 得到文本 008。目标端没有安装这一实现，即使 `format('%s',7)` 也不能执行。只需将 0 至 999 的整数编号显示为三位时可用 [lpad](../functions/strings.md#lpad-文本)。

```sql
SELECT id, lpad(CAST(id AS VARCHAR),3,'0') AS label
FROM (VALUES 8,1234) t(id) ORDER BY id;
```

第一行得到 008。第二行得到 123，源端的宽度 3 只规定最短宽度，仍会显示 1234。若输入可能超过三位，不能采用这个替换。

[Trino 的表函数](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/table.md)要按 FROM 中的调用核对。两类常见写法在目标端有条件支持。

- `sequence` 生成数组时，`SELECT sequence(1,3)` 有一行。需要三行时用 `FROM TABLE(sequence(1,3))`。起点省略时按名称给 `stop => 3`，应从 0 起得到四行。参见[参数、步长和结果顺序](../functions/table.md#sequence-表函数)。
- `exclude_columns` 接收 TABLE 和 DESCRIPTOR。去掉备注列后若两笔订单变得相同，仍要返回两行。按[重复订单计数](../functions/table.md#用哪种方式改变行数)核对保留列、列序和行数。

## 日期、时区与金额

参照 [Trino 484 的类型](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/language/types.md)，比较表达式类型、客户端取得的值和写入后读回的值。三步各做一次。

1. `DATE` 只记录日期。`TIMESTAMP` 记录钟面时间。要把时刻归入业务日期，先确定时区再截取日期。`2024-02-29 16:00:00 UTC` 在上海已经是 3 月 1 日。把 UTC 分区日直接当营业日，[二月会多一笔](../functions/datetime.md#比较-utc-分区与上海营业月)。
2. `TIMESTAMP(6)` 的 `2024-02-29 23:59:59.999600` 降到毫秒会进入三月。比较[舍入前后](results.md#时间精度)再定筛选顺序。在目标端分别试 [Iceberg V2 和 V3](../connectors/iceberg/data-types.md#微秒与纳秒)，用九位小数验证列的实际精度。
3. `DECIMAL(p,s)` 要核对整数位、舍入时点和溢出。两笔 1.005 逐笔舍入后共 2.02，先求和再舍入是 2.01。用[两笔金额和两条坏输入](../functions/aggregate.md#为什么同一张报表差一分钱)核实 `typeof`、有效行和转换失败数。`TRY_CAST` 会把转换失败变成 NULL，后续平均值的分母也可能改变。

## 摘要、地理与 IP 类型

- [HyperLogLog](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/hyperloglog.md)、[qdigest](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/qdigest.md)、[tdigest](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/tdigest.md) 和 [SetDigest](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/setdigest.md) 有条件支持。用[同三行数据](../functions/statistics.md#按日保存和恢复摘要)在目标端验证生成、转 VARBINARY、恢复类型并合并。两天的访客数应合为 2，最高和最低用时为 30、10 秒。这项检查无法证明源端历史字节可以跨系统直接合并。应另取一份可从明细重算的旧摘要，对照算法、输入类型、误差和解码结果。`P4HyperLogLog` 在目标端不可用，见[摘要类型](../sql-language/types.md#摘要颜色和路径)。
- [Geometry 和 SphericalGeography](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/geospatial.md) 在目标端没有对应的空间运算。平面距离与球面距离的单位和计算规则不同。需要 `ST_Distance` 时可在源端计算并保留单位、坐标系与结果，再迁移汇总步骤。
- [IPADDRESS 与网络包含判断](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/ipaddress.md) 支持，写法见 [IP 地址](../sql-language/types.md#ip-地址)。前缀长度不是整数时，484 报内部错误，目标端报 `INVALID_FUNCTION_ARGUMENT`，`TRY` 可返回 NULL。表列中仍须保存文本或 `VARBINARY`。

## 自定义函数的作用域

Trino 484 的 [WITH FUNCTION](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/select.md#with-function-clause) 为单条查询定义函数。[CREATE FUNCTION](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/create-function.md) 将函数存入支持该能力的 Catalog，供后续语句调用。目标端两种方式均不支持。

若[原 SQL 函数](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/udf/sql.md)只对整数参数加 1，可在调用处写出 `x + 1`，保留原参数与返回类型的转换，并试验 NULL 和整数上界。原函数若有控制流、多个调用者、特定授权或依赖非确定表达式的求值次数，展开表达式不能可靠保持这些行为。需要共享定义和权限的作业应保留原函数执行环境。
