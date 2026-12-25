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

# 配置文件里的正则

[用户映射规则](http-keys.md#用户映射规则) · [授权规则](../security/access.md#核对列和清单) · [配置预检](roles.md) · [配置总览](README.md)

用户映射、授权规则文件和资源组文件里的正则沿用 Trino 484 的 Java 写法。NovaRocks 支持其中的一个子集，子集内的表达式与 Trino 匹配相同的输入，取到相同的分组。其他写法在启动或预检时报错，说明原因。多数错误同时给出从 0 开始的字符位置。SQL 函数里的正则不受本页限制。

表达式总是匹配整个输入，`ops` 不会匹配 `ops_etl`。

## 支持的写法

| 类别 | 写法 |
|---|---|
| 普通字符与转义 | 字母、数字和其他字符按原样匹配。`\` 后接 ASCII 字母和数字以外的字符表示该字符本身，如 `\.`、`\$`。另有 `\t`、`\n`、`\r`、`\f` |
| 预定义类 | `\d`、`\w`、`\s` 与 `\D`、`\W`、`\S`，只识别 ASCII 字母、数字和空白 |
| 点号 | 匹配除 `\n`、`\r`、U+0085、U+2028、U+2029 之外的一个字符 |
| 字符类 | `[a-z_]`、`[^@]`，可以包含预定义类。`[` 和 `&&` 须转义后才能作为普通字符 |
| 分组 | `(…)`、`(?:…)`、`(?<name>…)`。名称以字母开头，只含 ASCII 字母和数字 |
| 重复 | `*`、`+`、`?`、`{2}`、`{2,}`、`{2,5}`，以及后面加 `?` 的惰性形式 |
| 分支与位置 | `\|`、`^`、`$`、`\A`、`\z`。`$` 之后不能再有会匹配字符的内容 |
| 标志 | `(?i)` 忽略 ASCII 字母的大小写，`(?s)` 让点号也匹配换行。只能写在整个表达式的开头，可以合写成 `(?is)` |

前后查找、反向引用、占有量词、`\b`、`\p{…}`、`\Q…\E`、表达式中间的标志、字符类的嵌套和交集都不支持。

## 两条容易遇到的限制

- **重复的内容不能匹配空串。** `(.*)*`、`(a?)+` 会被拒绝，去掉外层或内层的重复即可。
- **重复之内的分组不能取值。** `([a-z])+` 可以用来匹配，但不能在替换文本里写 `$1`，也不能给资源组目标提供变量。`{1}` 也算重复，`?` 不算。把重复移到括号内，写成 `([a-z]+)`。

## 常见改写

| 原写法 | 改写 |
|---|---|
| `(?i:alice)` | `(?i)alice`，或 `[Aa]lice` |
| `^(?!admin).*` | 用两条规则，先拒绝 `admin.*`，再允许 `.*` |
| `\p{Alpha}+` | `[a-zA-Z]+` |
| `[a-z]++` | `[a-z]+` |
| `(?:.*,)*(.*)*` | `(?:.*,)*(.*)` |

## 与 Trino 结果不同的情况

Trino 中，以 `$` 结尾的表达式还能匹配末尾换行符之前的位置。NovaRocks 的 `$` 只匹配末尾。用户名和对象名不含换行。用 `queryText` 匹配以换行结尾的 SQL 时，写成 `(?s)select.*`，或在 `$` 之前加 `\s*`。

逐处替换时，若空匹配恰好落在 emoji 等增补平面字符之前，Trino 可能把一个字符拆成两半，NovaRocks 按完整字符处理。

表达式展开后过大或括号嵌套过深时，会提示超出引擎容量。
