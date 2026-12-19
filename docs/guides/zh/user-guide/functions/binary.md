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

# 字节、编码与摘要

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

`VARCHAR` 存文本，`VARBINARY` 存字节。比较结果时先把字节显式转成相同的显示格式，避免混用客户端的默认显示。

## 文本和 UTF-8

`to_utf8` 把字符串编码为字节，`from_utf8` 解码。检查非法输入时可指定替代字符。

```sql
SELECT length('沪A'), length(to_utf8('沪A')), to_hex(to_utf8('沪A'));
SELECT from_utf8(X'4142'), from_utf8(X'41FF42', '?');
```

第一个值有 2 个字符、4 个字节。第二条得到 AB 和 A?B。需要保留原始文件内容时同时保留原字节，替换后无法还原损坏位置的原值。

## 十六进制和 Base 编码

`to_hex`、`to_base32`、`to_base64` 和 `to_base64url` 生成不同字母表的文本。解码时使用相配的函数。

```sql
SELECT to_hex(from_hex('4142')), to_base32(X'4142'),
       to_base64(X'FBFF'), to_base64url(X'FBFF');
SELECT from_utf8(from_base32(to_base32(X'4142'))),
       to_hex(from_base64(to_base64(X'FBFF'))),
       to_hex(from_base64url(to_base64url(X'FBFF')));
```

第二条依次还原出 AB、FBFF、FBFF。URL 形式会替换普通 Base64 中的加号和斜杠，和[网址参数转义](strings.md)分开使用。

## 数字与固定宽度字节

`to_big_endian_32`、`to_big_endian_64` 生成大端整数。浮点数用 `to_ieee754_32` 或 `to_ieee754_64` 保留二进制表示。先核对宽度再解码。

```sql
SELECT to_hex(to_big_endian_32(42)), from_big_endian_32(X'0000002A'),
       from_big_endian_64(to_big_endian_64(42));
SELECT from_ieee754_32(to_ieee754_32(CAST(1.5 AS REAL))),
       from_ieee754_64(to_ieee754_64(1.5e0));
```

整数 42 占四字节时显示为 0000002A，两种宽度都能往返。第二条两个值都是 1.5。

## 按返回类型选择摘要函数

数据核对时，对参与比较的两端约定相同的输入编码、字节顺序和算法。下面使用固定字节演示结果类型。

```sql
SELECT typeof(crc32(X'4142')), typeof(xxhash64(X'4142')),
       length(sha256(X'4142'));
```

`crc32` 返回 BIGINT，`xxhash64` 返回 VARBINARY，`sha256` 的结果有 32 个字节。

| 输入 | 函数 | 结果 |
|---|---|---|
| 单个字节串 | `murmur3`、`spooky_hash_v2_32`、`spooky_hash_v2_64`、`xxhash64` | 字节串 |
| 单个字节串 | `md5`、`sha1`、`sha256`、`sha512` | 字节串，可用 `to_hex` 展示 |
| 数据字节、密钥字节 | `hmac_md5`、`hmac_sha1`、`hmac_sha256`、`hmac_sha512` | 字节串，参数顺序见[签名参考](index.md#h) |

查询文本可能出现在历史记录或运维界面。请勿将真实密钥直接写入 SQL。

## `reverse` 字节

<!-- doc:function (varbinary) -->

`reverse(binary)` 将 VARBINARY 的字节倒序，返回 VARBINARY，零字节也保留。`to_hex(reverse(X'0041'))` 得到 `4100`。NULL 返回 NULL。多字节文本应先确定是否要按[字符](strings.md#reverse-文本)处理，反转编码后的字节可能破坏原编码。
