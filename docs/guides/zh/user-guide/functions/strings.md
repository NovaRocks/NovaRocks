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

# 字符串、正则与网址

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

`VARCHAR` 的位置从 1 起。清洗客户名称时先确定要按字符、字节还是业务分隔符处理。字节操作见[二进制与编码](binary.md)。

## 定位、截取和填充

`length` 统计 Unicode 码点。组合字符可能包含多个码点。`strpos` 找不到时返回 0。`substr` 和 `substring` 都能从指定位置截取。

```sql
SELECT length('沪A12'), strpos('沪A12', 'A'), strpos('沪A12', 'X'),
       substr('沪A12', 2, 2), substring('沪A12', -2);
SELECT starts_with('沪A12','沪'), ends_with('沪A12','12'), reverse('沪A12');
SELECT lpad('42', 4, '0'), rpad('A', 3, '.'), lpad('12345', 3, '0');
```

第一条得到 4、2、0、A1、12。第二条得到 true、true、21A沪。宽度过小时填充函数也会截断，第三条得到 0042、A.. 和 123。

## 大小写、替换和规范化

`trim`、`ltrim`、`rtrim` 分别清理两端、左端、右端。`replace` 按整段文本替换，`translate` 按对应位置逐字符映射。

```sql
SELECT lower(trim('  Ab  ')), upper(ltrim('  ab')), rtrim('ab  '),
       title_case('new york');
SELECT replace('a-b-a','a','xy'), translate('a-b-a','ab-','AB');
SELECT codepoint('A'), chr(65), normalize('ＡＢ', NFKC);
```

前两种替换得到 xy-b-xy 和 ABA。映射目标较短时，缺少对应位置的源字符会被删除。`normalize` 的第二项写 NFC、NFD、NFKC 或 NFKD 关键字，不能写成带单引号的字符串。全角 AB 经 NFKC 变为半角 AB。

## 拼接、拆分与键值对

`concat` 拼接各段，`concat_ws` 在有效项之间放分隔符。`split` 保留数组，`split_part` 只取某一段。

```sql
SELECT concat('A','B'), concat_ws('/', 'A', NULL, 'B'),
       split('a,,b', ','), split_part('a,b', ',', 3);
SELECT element_at(split_to_map('a:1,b:2', ',', ':'), 'b'),
       element_at(split_to_multimap('a:1,a:2', ',', ':'), 'a');
```

第一条得到 AB、A/B、含空字符串的三项数组和 NULL。普通映射要求键唯一。第二条先取文本 2，再取同一个键对应的两个值 1 和 2。

## 正则匹配、提取和替换

用 `regexp_count` 数匹配次数。`regexp_position` 给出起始位置，可指定从哪里开始找和第几次命中。提取函数的组号 1 对应第一个括号。

```sql
SELECT regexp_count('sku12-34','[0-9]+'),
       regexp_position('sku12-34','[0-9]+', 1, 2),
       regexp_extract('sku12-34', 'sku([0-9]+)', 1);
SELECT regexp_extract_all('sku12-34','[0-9]+'),
       regexp_replace('sku12-34','[0-9]+','#');
SELECT regexp_extract('none', '[0-9]+'), regexp_extract_all('none', '[0-9]+');
```

两处数字从位置 4 和 7 开始，第一条得到 2、7、12。第二条保留两段数字，替换结果为 sku#-#。没有命中时，单次提取返回 NULL，全部提取返回空数组。

## 比较名称和校验编号

`hamming_distance` 比较等长字符串不同的位置数。`levenshtein_distance` 计算插入、删除、替换所需次数。`soundex` 按英文发音编码，`luhn_check` 只核对校验位。

```sql
SELECT hamming_distance('AB12', 'AC13'), levenshtein_distance('cat','coat'),
       soundex('Robert'), luhn_check('79927398713');
```

两个编号有两处差异，cat 插入一个 o 就成为 coat。发音码相同不能作为两条客户记录相同的依据。

## 拆开 URL

先提取协议、主机、端口、路径、查询串、参数与片段。`url_encode` 和 `url_decode` 适合处理单个参数值。

```sql
WITH t(u) AS (VALUES 'https://shop.example:8443/s?q=pen&n=2#top')
SELECT url_extract_protocol(u), url_extract_host(u), url_extract_port(u),
       url_extract_path(u), url_extract_query(u),
       url_extract_parameter(u, 'q'), url_extract_fragment(u)
FROM t;
SELECT url_encode('a b+c'), url_decode('a+b%2Bc');
```

第一条应分别保留 https、shop.example、8443、/s、q=pen&n=2、pen、top。第二条将 `a b+c` 编码成 `a+b%2Bc`，再解码回原值。

## `reverse` 文本

<!-- doc:function (varchar(x)) -->

`reverse(string)` 按 Unicode 码点倒序，返回与输入长度声明一致的 VARCHAR。`reverse('沪A')` 得到 `A沪`。组合字符的多个码点也会倒序，显示效果可能改变。空串保留，NULL 返回 NULL。按字节处理见[二进制反转](binary.md#reverse-字节)。
