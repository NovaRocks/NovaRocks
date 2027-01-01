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

## 逐字节处理

`X'41'` 表示一个字节。这里的位置和宽度都按字节计算。需要按文本截断时先用[字符函数](strings.md#文本与字节重载)。本页标量有 NULL 输入时返回 NULL。

### `length` 字节

<!-- doc:function (varbinary) -->

`length(varbinary) → bigint`

返回原始字节数，包括零字节。沪占三个 UTF-8 字节，另外三个字符各占一个。

`SELECT length(to_utf8('沪A12'))` 得到 `6`。

### `substr` 字节

<!-- doc:function (varbinary, bigint) | (varbinary, bigint, bigint) -->

`substr(varbinary, bigint) → varbinary`、`substr(varbinary, bigint, bigint) → varbinary`

从 1 开始，负数从末尾数，可选第三项限制字节数。截断后不保证仍能解成文本。

`SELECT to_hex(substr(X'001122',-2,1))` 得到 `"11"`。

### `lpad` 字节

<!-- doc:function (varbinary, bigint, varbinary) -->

`lpad(varbinary, bigint, varbinary) → varbinary`

依次指定数据、目标字节数和非空填充串，在左边循环补足。过长会截断。

`SELECT to_hex(lpad(X'41',3,X'00'))` 得到 `"000041"`。

### `rpad` 字节

<!-- doc:function (varbinary, bigint, varbinary) -->

`rpad(varbinary, bigint, varbinary) → varbinary`

重复第三项从右边补到目标字节数。长度过小时保留输入的开头。

`SELECT to_hex(rpad(X'41',3,X'00'))` 得到 `"410000"`。

### `concat` 字节

<!-- doc:function (varbinary, varbinary, varbinary...) -->

`concat(varbinary, varbinary, varbinary...) → varbinary`

按顺序连接两个或更多字节串，不加分隔符或长度前缀。

`SELECT to_hex(concat(X'00',X'41'))` 得到 `"0041"`。

## 编码与解码

用 to 系列得到编码结果，from 系列做相反的变换。传给 Base 或十六进制解码器的 VARBINARY 应当已经包含对应的编码字符。输入长度、字母表和填充符必须适合所选格式。

### `to_utf8`

<!-- doc:function -->

`to_utf8(char(x)) → varbinary`、`to_utf8(varchar(x)) → varbinary`

按 UTF-8 把文本转为原始字节。`reverse('沪A12')` 得到 21A沪，下例反转编码后各字节，导致汉字字节也倒序。

`SELECT to_hex(reverse(to_utf8('沪A12')))` 得到 `"323141AAB2E6"`。

### `from_utf8`

<!-- doc:function -->

`from_utf8(varbinary) → varchar`、`from_utf8(varbinary, bigint) → varchar`、`from_utf8(varbinary, varchar(x)) → varchar`

默认将无效序列换为 U+FFFD。第二项可传替代码点或单字符，空串表示移除无效内容。

代码点大于 1114111 或落在代理区（55296 到 57343）时报 `INVALID_FUNCTION_ARGUMENT`。负数先截成 32 位再判断。截断后仍不是有效代码点时，全是 ASCII 字节的输入照常解码，含其他字节的输入报同一错误。例如 `from_utf8(X'41',-1)` 得到 A，`from_utf8(X'C3A9',-1)` 报错。

`SELECT from_utf8(X'FF','?')` 得到 `"?"`。

### `to_hex`

<!-- doc:function -->

`to_hex(varbinary) → varchar`

每字节输出两个大写十六进制字符，保留前导零。

`SELECT to_hex(X'00AF')` 得到 `"00AF"`。

### `from_hex`

<!-- doc:function -->

`from_hex(varbinary) → varbinary`、`from_hex(varchar(x)) → varbinary`

每两个十六进制字符还原为一个字节，奇数长度如 `'F'` 会失败。

`SELECT to_hex(from_hex('af'))` 得到 `"AF"`。

### `to_base32`

<!-- doc:function -->

`to_base32(varbinary) → varchar`

按 Base32 输出文本，末尾可能有等号填充。

`SELECT to_base32(X'41')` 得到 `"IE======"`。

### `from_base32`

<!-- doc:function -->

`from_base32(varbinary) → varbinary`、`from_base32(varchar(x)) → varbinary`

解码 Base32 文本，结果是字节，需要另选字符集解释。

`SELECT from_utf8(from_base32('IE======'))` 得到 `"A"`。

### `to_base64`

<!-- doc:function -->

`to_base64(varbinary) → varchar`

输出标准 Base64，字母表含加号与斜线。

`SELECT to_base64(X'FF')` 得到 `"/w=="`。

### `from_base64`

<!-- doc:function -->

`from_base64(varbinary) → varbinary`、`from_base64(varchar(x)) → varbinary`

解开标准 Base64，再用十六进制检查原始字节。

`SELECT to_hex(from_base64('/w=='))` 得到 `"FF"`。

### `to_base64url`

<!-- doc:function -->

`to_base64url(varbinary) → varchar`

使用 URL 安全字母表，将标准表中的加号和斜线换成减号与下划线，可带填充。

`SELECT to_base64url(X'FF')` 得到 `"_w=="`。

### `from_base64url`

<!-- doc:function -->

`from_base64url(varbinary) → varbinary`、`from_base64url(varchar(x)) → varbinary`

解开 URL 版本的 Base64，和百分号解码用途不同。

`SELECT to_hex(from_base64url('_w=='))` 得到 `"FF"`。

## 固定宽度数值交换

高位字节在前。解码时输入必须恰好是指定宽度，不能把十进制数字的 UTF-8 编码直接当成数值的二进制表示。

### `to_big_endian_32`

<!-- doc:function -->

`to_big_endian_32(integer) → varbinary`

把 INTEGER 按补码写成 4 字节。

`SELECT to_hex(to_big_endian_32(1))` 得到 `"00000001"`。

### `from_big_endian_32`

<!-- doc:function -->

`from_big_endian_32(varbinary) → integer`

将 4 字节补码解为有符号 INTEGER。

`SELECT from_big_endian_32(X'FFFFFFFF')` 得到 `-1`。

### `to_big_endian_64`

<!-- doc:function -->

`to_big_endian_64(bigint) → varbinary`

把 BIGINT 写成 8 字节。

`SELECT length(to_big_endian_64(1))` 得到 `8`。

### `from_big_endian_64`

<!-- doc:function -->

`from_big_endian_64(varbinary) → bigint`

解码一个 8 字节有符号整数。

`SELECT from_big_endian_64(X'0000000000000001')` 得到 `1`。

### `to_ieee754_32`

<!-- doc:function -->

`to_ieee754_32(real) → varbinary`

把 REAL 的单精度位模式写成 4 字节。

`SELECT to_hex(to_ieee754_32(REAL '1'))` 得到 `"3F800000"`。

### `from_ieee754_32`

<!-- doc:function -->

`from_ieee754_32(varbinary) → real`

将 4 字节解释为单精度浮点值。

`SELECT from_ieee754_32(X'3F800000')` 得到 `1`。

### `to_ieee754_64`

<!-- doc:function -->

`to_ieee754_64(double) → varbinary`

把 DOUBLE 的双精度位模式写成 8 字节。

`SELECT to_hex(to_ieee754_64(1e0))` 得到 `"3FF0000000000000"`。

### `from_ieee754_64`

<!-- doc:function -->

`from_ieee754_64(varbinary) → double`

将 8 字节解释为双精度浮点值。

`SELECT from_ieee754_64(X'3FF0000000000000')` 得到 `1`。

## 校验和与摘要

下列示例用固定测试字节，以 length 核对输出宽度。需要逐字节比较时再对结果用 to_hex。不同算法即使长度相同也不可混用。HMAC 示例中 `X'42'` 只作测试参数。

### `crc32`

<!-- doc:function -->

`crc32(varbinary) → bigint`

按 CRC-32 计算校验和，返回非负整数值。

`SELECT crc32(X'41')` 得到 `3554254475`。

### `md5`

<!-- doc:function -->

`md5(varbinary) → varbinary`

对原始字节计算 MD5，结果为 16 字节。

`SELECT length(md5(X'41'))` 得到 `16`。

### `sha1`

<!-- doc:function -->

`sha1(varbinary) → varbinary`

对原始字节计算 SHA-1，结果为 20 字节。

`SELECT length(sha1(X'41'))` 得到 `20`。

### `sha256`

<!-- doc:function -->

`sha256(varbinary) → varbinary`

对原始字节计算 SHA-256，结果为 32 字节。

`SELECT length(sha256(X'41'))` 得到 `32`。

### `sha512`

<!-- doc:function -->

`sha512(varbinary) → varbinary`

对原始字节计算 SHA-512，结果为 64 字节。

`SELECT length(sha512(X'41'))` 得到 `64`。

### `murmur3`

<!-- doc:function -->

`murmur3(varbinary) → varbinary`

对原始字节计算 Murmur3，结果为 16 字节。

`SELECT length(murmur3(X'41'))` 得到 `16`。

### `spooky_hash_v2_32`

<!-- doc:function -->

`spooky_hash_v2_32(varbinary) → varbinary`

对原始字节计算 SpookyHash V2 的 32 位散列，结果为 4 字节。

`SELECT length(spooky_hash_v2_32(X'41'))` 得到 `4`。

### `spooky_hash_v2_64`

<!-- doc:function -->

`spooky_hash_v2_64(varbinary) → varbinary`

对原始字节计算 SpookyHash V2 的 64 位散列，结果为 8 字节。

`SELECT length(spooky_hash_v2_64(X'41'))` 得到 `8`。

### `xxhash64`

<!-- doc:function -->

`xxhash64(varbinary) → varbinary`

对原始字节计算 xxHash64，结果为 8 字节。

`SELECT length(xxhash64(X'41'))` 得到 `8`。

### `hmac_md5`

<!-- doc:function -->

`hmac_md5(varbinary, varbinary) → varbinary`

以数据为第一项、密钥为第二项计算带密钥摘要 HMAC-MD5，结果为 16 字节。

`SELECT length(hmac_md5(X'41',X'42'))` 得到 `16`。

### `hmac_sha1`

<!-- doc:function -->

`hmac_sha1(varbinary, varbinary) → varbinary`

以数据为第一项、密钥为第二项计算带密钥摘要 HMAC-SHA1，结果为 20 字节。

`SELECT length(hmac_sha1(X'41',X'42'))` 得到 `20`。

### `hmac_sha256`

<!-- doc:function -->

`hmac_sha256(varbinary, varbinary) → varbinary`

以数据为第一项、密钥为第二项计算带密钥摘要 HMAC-SHA256，结果为 32 字节。

`SELECT length(hmac_sha256(X'41',X'42'))` 得到 `32`。

### `hmac_sha512`

<!-- doc:function -->

`hmac_sha512(varbinary, varbinary) → varbinary`

以数据为第一项、密钥为第二项计算带密钥摘要 HMAC-SHA512，结果为 64 字节。

`SELECT length(hmac_sha512(X'41',X'42'))` 得到 `64`。
