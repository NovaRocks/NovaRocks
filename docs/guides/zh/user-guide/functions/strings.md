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

### 去掉指定字符

`trim(s, chars)` 从两端去掉属于 `chars` 的字符，遇到第一个不属于它的字符就停。`chars` 是字符集合，与书写顺序无关，不是要整段匹配的前后缀。标准写法 `TRIM(BOTH chars FROM s)`、`TRIM(LEADING chars FROM s)`、`TRIM(TRAILING chars FROM s)` 分别等同于 `trim`、`ltrim`、`rtrim` 的两参形式。

```sql
SELECT trim('$12.50$', '$'), trim('xyab', 'yx'), TRIM(LEADING '0' FROM '00120');
-- 12.50 | ab | 120
SELECT '[' || trim('xax ', 'x') || ']', '[' || trim('xax ', CAST('x' AS CHAR(2))) || ']';
-- [ax ] | [a]
```

写了字符集就只去掉其中的字符，空白不再自动去掉，空字符集原样保留文本。CHAR 类型的字符集会补齐到声明长度，补上的空格也是集合的一员。CHAR 类型的源文本不计尾部填充。任一参数为 NULL 时返回 NULL。

### 覆盖一段文本

`OVERLAY(s PLACING r FROM n FOR m)` 从第 n 个码点起删去 m 个码点，再放入 `r`。省略 `FOR` 时删去的长度等于 `r` 的长度。

```sql
SELECT OVERLAY('13800001234' PLACING '****' FROM 4),
       OVERLAY('abcd' PLACING 'X' FROM 2 FOR 0),
       OVERLAY('abcd' PLACING 'X' FROM 9);
-- 138****1234 | aXbcd | abcdX
```

长度为 0 或负数时只插入，不删除。起点超过末尾时接在最后。起点必须大于 0，否则产生行错误，可用 TRY 捕获。`OVERLAY` 只有这种关键字写法，不能当普通函数调用。

## 拼接、拆分与键值对

`concat` 拼接各段，`concat_ws` 在有效项之间放分隔符。`split` 保留数组，`split_part` 只取某一段。

```sql
SELECT concat('A','B'), concat_ws('/', 'A', NULL, 'B'),
       split('a,,b', ','), split_part('a,b', ',', 3);
SELECT element_at(split_to_map('a:1,b:2', ',', ':'), 'b'),
       element_at(split_to_multimap('a:1,a:2', ',', ':'), 'a');
```

第一条得到 AB、A/B、含空字符串的三项数组和 NULL。普通映射要求键唯一。第二条先取文本 2，再取同一个键对应的两个值 1 和 2。

## 按模板格式化

`format(模板, 值, ...)` 返回 VARCHAR。模板可以是 VARCHAR 列，后面至少提供一个值。

```sql
SELECT format('%2$s %03d %<d %s %%', 7, 'A'),
       format('%b/%s', NULL, NULL),
       try(format('%d', '7'));
-- A 007 7 A % | false/null | NULL
```

`%2$s` 选择第二个值。普通指令从第一个值依次取用，`%<d` 再用上一次选中的值。显式选取和复用都不推进普通指令的位置。`%%` 输出百分号，`%n` 换行，两者均不取值。每行重新计数。

| 指令 | 可用的非空值 |
| --- | --- |
| `%s`、`%S`、`%b`、`%B` | VARCHAR、CHAR、BOOLEAN、各宽度整数、REAL、DOUBLE、DECIMAL、日期时间、JSON、UUID、NUMBER 和 INTERVAL |
| `%d`、`%o`、`%x`、`%X` | 各宽度整数 |
| `%e`、`%E`、`%f`、`%g`、`%G` | REAL、DOUBLE、DECIMAL |
| `%a`、`%A` | REAL、DOUBLE |
| `%t`、`%T` 加字段字母 | DATE、TIME、TIMESTAMP、TIMESTAMP WITH TIME ZONE，或表示纪元毫秒的整数 |
| `%h`、`%H` | 与 `%s` 相同，输出转换后 Java 对象的十六进制散列码 |

例如，英文环境下 `format('%,d | %+.2f', 12345, DECIMAL '1.235')` 得到 `12,345 | +1.24`。数字分隔符随语句语言变化，支持英语、中文和法语。
模板为 `CAST(NULL AS VARCHAR)` 时返回 SQL NULL。非空模板下，没用到的值也会求值。布尔指令对 NULL 输出 false，对布尔值保留原值，其余非空值为 true。其他指令对 NULL 输出 null，大写指令相应转为大写。

缺值、非法指令或转换与值不匹配会产生行错误，可用 TRY 捕获。首参类型错误和不支持的参数类型在分析时报告。整数按 Java Long 传递，所以 `%c` 和 `%C` 对非空整数也报错。

```sql
SELECT format('%1$tF %1$tA', DATE '2006-07-04'),
       format('[%s] %s', CAST('A' AS CHAR(3)), JSON '"ok"'),
       format('%s', TIMESTAMP '1969-07-20 16:17:00');
-- 2006-07-04 Tuesday | [A  ] "ok" | 1969-07-20T16:17
```

上述示例使用英语。星期和月份随请求的 `X-Trino-Language` 变化。CHAR 按声明的字符数补空格，JSON 保留序列化文本中的引号。UUID、NUMBER、INTERVAL 和 TIME WITH TIME ZONE 使用普通 VARCHAR 转换，因此 `%tT` 不能读取 TIME WITH TIME ZONE 的时分秒。

`%tF` 输出日期，`%tT` 输出时分秒，`%tN` 输出九位纳秒，`%tz` 和 `%tZ` 输出偏移和时区短名。大写前缀 `%T` 将文本转成大写。时间戳先舍入到纳秒，再按值自带的时区取当地字段。无时区的时间戳保留原日历字段。整数毫秒按 Trino 484 参照镜像的 GMT 日历解释。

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

## 文本与字节重载

下列形式按字符计算。`x` 等变量代表声明的长度上限。`...` 允许继续追加同类参数。除 concat_ws 跳过的空值等特别说明外，本页标量的空参数值会产生 NULL。需要二进制输入时参阅[字节重载](binary.md#逐字节处理)。

### `length` 文本

<!-- doc:function (char(x)) | (varchar(x)) -->

`length(char(x)) → bigint`、`length(varchar(x)) → bigint`

VARCHAR 返回 Unicode 码点数，CHAR 要考虑定长填充。计算存储字节数时先转 UTF-8。

`SELECT length('沪A12')` 得到 `4`。

### `substr` 文本

<!-- doc:function (char(x), bigint) | (char(x), bigint, bigint) | (varchar(x), bigint) | (varchar(x), bigint, bigint) -->

`substr(char(x), bigint) → varchar(x)`、`substr(char(x), bigint, bigint) → varchar(x)`、`substr(varchar(x), bigint) → varchar(x)`、`substr(varchar(x), bigint, bigint) → varchar(x)`

起点为 1 时从头开始，负数从尾部数，0 返回空串。长度是最多取几个码点，省略时取到末尾。

`SELECT substr('沪A12',-3,2)` 得到 `"A1"`。

### `lpad` 文本

<!-- doc:function (char(x), bigint, varchar(y)) | (varchar(x), bigint, varchar(y)) -->

`lpad(char(x), bigint, varchar(y)) → varchar`、`lpad(varchar(x), bigint, varchar(y)) → varchar`

按目标字符数从左填充，第三项循环使用且不能为空。超宽时只保留原值左侧。

`SELECT lpad('7',3,'0')` 得到 `"007"`。

### `rpad` 文本

<!-- doc:function (varchar(x), bigint, varchar(y)) -->

`rpad(varchar(x), bigint, varchar(y)) → varchar`

在右边循环追加填充串，目标长度不能为负。过长的输入会被截短。

`SELECT rpad('A',4,'bc')` 得到 `"Abcb"`。

### `concat` 文本

<!-- doc:function (char(x), char(y)) | (varchar, varchar, varchar...) -->

`concat(char(x), char(y)) → char(x+y)`、`concat(varchar, varchar, varchar...) → varchar`

顺序连接至少两个字符串。两个 CHAR 的长度相加。任一文本为 NULL 时结果为 NULL。数组重载见[集合](collections.md)。

`SELECT concat('沪','A','12')` 得到 `"沪A12"`。

## 查找和变换

位置以 1 为起点。查找按原字符比较，忽略大小写时可先对两边做相同的大小写转换。

### `substring`

<!-- doc:function -->

`substring(char(x), bigint) → varchar(x)`、`substring(char(x), bigint, bigint) → varchar(x)`、`substring(varchar(x), bigint) → varchar(x)`、`substring(varchar(x), bigint, bigint) → varchar(x)`

文本截取沿用 [substr](#substr-文本) 的正负起点与可选长度规则。

`SELECT substring('沪A12',-2)` 得到 `"12"`。

### `strpos`

<!-- doc:function -->

`strpos(varchar(x), varchar(y)) → bigint`、`strpos(varchar(x), varchar(y), bigint) → bigint`

返回子串首次出现的位置。第三项为第几次命中，负数从右查找，零无效。找不到返回 0。

`SELECT strpos('abcba','b',-1)` 得到 `4`。

### `starts_with`

<!-- doc:function -->

`starts_with(varchar(x), varchar(y)) → boolean`

第二项必须从第一项的起始处完整匹配。

`SELECT starts_with('沪A12','沪')` 得到 `true`。

### `ends_with`

<!-- doc:function -->

`ends_with(varchar(x), varchar(y)) → boolean`

第二项必须与第一项末尾相同。

`SELECT ends_with('沪A12','A')` 得到 `false`。

### `lower`

<!-- doc:function -->

`lower(char(x)) → char(x)`、`lower(varchar(x)) → varchar(x)`

把文本转换为小写。做键归一化时明确语言和字符范围。

`SELECT lower('Ab')` 得到 `"ab"`。

### `upper`

<!-- doc:function -->

`upper(char(x)) → char(x)`、`upper(varchar(x)) → varchar(x)`

把文本转换为大写，保留数字。

`SELECT upper('a2')` 得到 `"A2"`。

### `title_case`

<!-- doc:function -->

`title_case(char(x)) → char(x)`、`title_case(varchar(x)) → varchar(x)`

单词首字母大写，其余转换为小写，适合整理显示标签。

`SELECT title_case('hI a')` 得到 `"Hi A"`。

### `trim`

<!-- doc:function -->

`trim(char(x)) → varchar(x)`、`trim(char(x), char(y)) → varchar(x)`、`trim(char(x), varchar(y)) → varchar(x)`、`trim(varchar(x)) → varchar(x)`、`trim(varchar(x), char(y)) → varchar(x)`、`trim(varchar(x), varchar(y)) → varchar(x)`

去掉两端空白，保留中间的空白。第二项给出字符集时，改为从两端去掉其中的字符，见[去掉指定字符](#去掉指定字符)。

`SELECT trim(' a b ')` 得到 `"a b"`，`SELECT trim('xyab', 'yx')` 得到 `"ab"`。

### `ltrim`

<!-- doc:function -->

`ltrim(char(x)) → varchar(x)`、`ltrim(char(x), char(y)) → varchar(x)`、`ltrim(char(x), varchar(y)) → varchar(x)`、`ltrim(varchar(x)) → varchar(x)`、`ltrim(varchar(x), char(y)) → varchar(x)`、`ltrim(varchar(x), varchar(y)) → varchar(x)`

只删除左侧空白。第二项给出字符集时，改为从左侧去掉其中的字符，见[去掉指定字符](#去掉指定字符)。

`SELECT ltrim(' a ')` 得到 `"a "`，`SELECT ltrim('00120', '0')` 得到 `"120"`。

### `rtrim`

<!-- doc:function -->

`rtrim(char(x)) → varchar(x)`、`rtrim(char(x), char(y)) → varchar(x)`、`rtrim(char(x), varchar(y)) → varchar(x)`、`rtrim(varchar(x)) → varchar(x)`、`rtrim(varchar(x), char(y)) → varchar(x)`、`rtrim(varchar(x), varchar(y)) → varchar(x)`

只删除右侧空白。第二项给出字符集时，改为从右侧去掉其中的字符，见[去掉指定字符](#去掉指定字符)。

`SELECT rtrim(' a ')` 得到 `" a"`，`SELECT rtrim('12.500', '0')` 得到 `"12.5"`。

### `replace`

<!-- doc:function -->

`replace(varchar(x), varchar(y)) → varchar(x)`、`replace(varchar(x), varchar(y), varchar(z)) → varchar(x+z*(x+1))`

按字面匹配完整子串并替换全部命中，省略第三项则删除。模式替换见 [regexp_replace](#regexp_replace)。

`SELECT replace('a.b','.','-')` 得到 `"a-b"`。

### `translate`

<!-- doc:function -->

`translate(varchar(x), varchar(y), varchar(z)) → varchar`

源字符表和目标字符表按位置映射，缺少目标的源字符会被删除。

`SELECT translate('a-b','ab-','AB')` 得到 `"AB"`。

### `codepoint`

<!-- doc:function -->

`codepoint(varchar(1)) → integer`

输入必须恰好一个 Unicode 码点，返回其整数编号。

`SELECT codepoint('A')` 得到 `65`。

### `chr`

<!-- doc:function -->

`chr(bigint) → varchar(1)`

把合法 Unicode 标量值变为一个字符，越界或代理区取值无效。

`SELECT chr(65)` 得到 `"A"`。

### `normalize`

<!-- doc:function -->

`normalize(varchar(x), varchar(y)) → varchar`

用 NFC、NFD、NFKC、NFKD 关键字选规范化方式。K 表示兼容分解，C 表示再组合，D 保持分解。

`SELECT normalize('Ａ', NFKC)` 得到 `"A"`。

### `hamming_distance`

<!-- doc:function -->

`hamming_distance(varchar(x), varchar(y)) → bigint`

统计两个等长文本相同位置上不同的码点数，长度不同会报错。

`SELECT hamming_distance('ab','ac')` 得到 `1`。

### `levenshtein_distance`

<!-- doc:function -->

`levenshtein_distance(varchar(x), varchar(y)) → bigint`

计算最少的单字插入、删除、替换次数，允许两侧长度不同。

`SELECT levenshtein_distance('cat','coat')` 得到 `1`。

### `soundex`

<!-- doc:function -->

`soundex(varchar) → varchar(4)`

生成供英文发音近似匹配的四字符编码，可能重码。

`SELECT soundex('Robert')` 得到 `"R163"`。

### `luhn_check`

<!-- doc:function -->

`luhn_check(varchar) → boolean`

对数字字符串检查 Luhn 校验位。结果只说明校验关系。

`SELECT luhn_check('79927398713')` 得到 `true`。

## 分隔文本

分隔符按字面匹配。解析键值时第二项分开条目，第三项在条目内分开键和值。两种分隔符应非空且不同，先确认输入的每个条目只有一对键值。

### `concat_ws`

<!-- doc:function -->

`concat_ws(varchar, array(varchar)) → varchar`、`concat_ws(varchar, varchar, varchar...) → varchar`

首项是分隔符，后面为字符串或一个数组。跳过 NULL 项，分隔符为 NULL 时返回 NULL。分隔符为 NULL 可以跳过后续标量实参，但已提取的子查询可能先执行，见[分支和异常](../sql-language/predicates.md#分支和异常)。

`SELECT concat_ws('-',ARRAY['a',NULL,'b'])` 得到 `"a-b"`。

### `split`

<!-- doc:function -->

`split(varchar(x), varchar(y)) → array(varchar(x))`、`split(varchar(x), varchar(y), bigint) → array(varchar(x))`

返回按出现顺序组成的数组，保留空段。可选的正数限制表示最多多少段，最后一项容纳余下部分。

`SELECT element_at(split('a,b,c',',',2),2)` 得到 `"b,c"`。

### `split_part`

<!-- doc:function -->

`split_part(varchar(x), varchar(y), bigint) → varchar(x)`

第三项是从 1 起的段号，超过段数返回 NULL。空段自身是空串。

`SELECT split_part('a,,b',',',2)` 得到 `""`。

### `split_to_map`

<!-- doc:function -->

`split_to_map(varchar, varchar, varchar) → map(varchar,varchar)`

每个键只能出现一次，按键检索可避免依赖映射遍历顺序。

`SELECT element_at(split_to_map('a:1,b:2',',',':'),'b')` 得到 `"2"`。

### `split_to_multimap`

<!-- doc:function -->

`split_to_multimap(varchar, varchar, varchar) → map(varchar,array(varchar))`

重复键对应一个按输入次序累积的数组，取第一个值时再用数组下标。

`SELECT element_at(split_to_multimap('a:1,a:2',',',':'),'a')[2]` 得到 `"2"`。

## 正则表达式

首项是源串，第二项是模式。模式缺右括号或字符组未闭合会触发错误，例如 `regexp_extract('abc','[')` 报 INVALID_FUNCTION_ARGUMENT。没有命中一个合法模式时按下列各函数约定返回。

### 先分清函数名、模式和参数错误

`regexp_like` 和 `regexp_split` 支持计数量词、环视、反向引用、内联标志、Unicode 属性、原子组和占有量词。`regexp_count`、`regexp_position`、`regexp_extract`、`regexp_extract_all`、`regexp_replace` 支持的模式较少。见[同一模式在不同函数下的结果](../migration/expressions.md#正则表达式)。下表中出错的语句应单独提交。

| 单独试验 | 本版结果 | 下一步 |
|---|---|---|
| `regexp_like('xy123','[0-9]+')` | true | 找到连续数字。要校验整串，需另外限定开头与结尾 |
| `regexp_count('aaaa','a{2,4}')` | NOT_SUPPORTED | 固定三位可重复写三个字符组。范围、贪婪性和提取长度须另验 |
| `regexp_like('zaa','(a)\1')` | true | 捕获的 a 在原串中重复出现 |
| `regexp_split('ab','(?=b)')` | ["a","b"] | 在 b 之前切分，保留 b |
| `regexp_like('aaab','a{2,4}')` | true | 同一模式传给 split 得到 ["","b"] |
| `regexp_extract('ab','a(?=b)')` | NOT_SUPPORTED | extract 的模式子集不包含环视 |
| `regexp_count('ab','[')` | INVALID_FUNCTION_ARGUMENT | 修复未闭合的字符组，定位提供该模式的输入行 |
| `regexp_extract('xy','[0-9]+')` | NULL | 模式合法但未命中。同一输入 count 为 0，replace 保留 xy |

在 `regexp_like` 和 `regexp_split` 中，多行模式 `(?m)` 以 LF 为换行。默认的 `$` 也能匹配末尾 LF 之前的位置，要求严格抵达字符串末尾时使用 `\z`。内联 `(?i)` 使用 Unicode 大小写规则，`\w` 等预定义字符类仍按 ASCII 解释。复杂嵌套分支可能需要大量回溯，取消、超时和资源耗尽会终止查询。

例如 `a(?=b)` 只选 a，改成 `ab` 再删除会把 b 一起删掉。要求保持捕获内容、消费长度或重叠位置时，停止这种替换。不要把大小写标志一律改成对输入做 lower，原字符和偏移也可能是输出的一部分。

### 三处转义各管什么

```sql
SELECT regexp_count('a.b','\.'),regexp_count('a.b','.');
SELECT regexp_count('a12','\d+'),regexp_count('xy','(?:xy)');
SELECT regexp_count('ab','a?'),regexp_count('ab','a*'),regexp_count('ab','a|b');
SELECT regexp_replace('xy123','([a-z]+)([0-9]+)','$2-$1');
SELECT regexp_replace('xy123','([a-z]+)([0-9]+)','\2-\1');
SELECT regexp_replace('xy','x','\$1');
SELECT regexp_count('ab',''),regexp_replace('ab','','#'),regexp_count(NULL,'[');
```

1. 这里直接输入 SQL，单引号内的反斜线会传给正则。若再经过应用字符串或 Shell，先确认实际发出的 SQL。
2. 模式中的 `\.` 匹配一个点，`.` 匹配三个字符。`\d+` 和非捕获组 `(?:xy)` 各命中一次。`?`、`*` 允许空命中，第三句得到 (3,3,2)。`^` 可限定开头。结尾锚点要看所用的函数，`regexp_count('a12','[0-9]+$')` 返回 NOT_SUPPORTED，`regexp_like('a12','[0-9]+$')` 得到 true。
3. 替换文本中的 `$2-$1` 按捕获组编号输出 123-xy。写成 `\2-\1` 得到 2-1，`\$1` 写入字面量，结果为 `$1y`。两组却引用 `$3` 会报 INVALID_FUNCTION_ARGUMENT。空模式在两个字符前、中、后都匹配，最后一行得到 (3,#a#b#,NULL)。

### 清洗订单号

本例只接受一个或多个 ASCII 小写字母和三位 ASCII 数字。先取首次完整匹配文本，要求与原串相等才重排。这里的首个匹配已足以判定该格式，含可选分支的任意模式不能一概照搬。

```sql
SELECT id,
       CASE WHEN id IS NULL THEN NULL
            ELSE coalesce(code=id,false) END AS valid,
       CASE WHEN code=id THEN regexp_replace(id,'([a-z]+)([0-9][0-9][0-9])','$2-$1') END AS cleaned
FROM (
  SELECT id,regexp_extract(id,'[a-z]+[0-9][0-9][0-9]') AS code
  FROM (VALUES ('xy123'),('xy12'),('xy123!'),(NULL)) t(id)
) x ORDER BY id NULLS LAST;
```

xy123 得到 true、123-xy。xy12 未命中，xy123! 只命中前缀，两者都返回 false、NULL。原值为 NULL 时两列均为 NULL。

```sql
SELECT s,p,regexp_count(s,p),regexp_replace(s,p,'!')
FROM (VALUES ('xy123','[0-9]+'), ('xy','^z'),(NULL,'[')) a(s,p) ORDER BY s;
SELECT regexp_count(s,p) FROM (VALUES ('xy123','[0-9]+'), ('xy','[')) a(s,p);
```

动态模式逐行提供。第一句的非空来源分别得到 (1,xy!) 和 (0,xy)，空来源返回两个 NULL。第二句非法模式对应非空来源，整句报 INVALID_FUNCTION_ARGUMENT，不能假定只丢弃那一行。

### `regexp_like`

<!-- doc:function -->

`regexp_like(varchar(x), joniregexp) → boolean`

检查源串中是否有匹配，空匹配也算命中。`SELECT regexp_like('xxabyy','ab')` 得到 `true`。要让匹配覆盖整串，可写 `regexp_like('xxabyy','\Aab\z')`，结果为 `false`。

`joniregexp` 表示模式参数。可以直接传 VARCHAR 或 CHAR。CHAR 模式按声明长度补空格，例如 `regexp_like('ala', CHAR 'ala  ')` 得到 `false`。模式范围和错误分类见上表。

### `regexp_split`

<!-- doc:function -->

`regexp_split(varchar(x), joniregexp) → array(varchar(x))`

用每个不重叠的匹配切分源串，保留空字段和最后一段。分隔符中的捕获组不写入数组。`SELECT regexp_split('a,,b,','(,)')` 得到 `["a","","b",""]`。没有匹配时数组只有原串。

零宽匹配后搜索前进一个 Unicode 码点，这个码点仍属于下一段。`SELECT regexp_split('é','')` 得到 `["","é",""]`。源串为 NULL 时结果为 NULL，跳过模式转换。

原始字节转义可能切断多字节字符。例如 `regexp_like('é','\xC3')` 能匹配首字节，但以这个字节拆分会留下无效的 UTF-8。NovaRocks 的 VARCHAR 要求有效 UTF-8，此时 `regexp_split` 报 INVALID_FUNCTION_ARGUMENT，`TRY` 返回 NULL。使用完整的 `\xC3\xA9` 或直接使用 `é` 可以按完整字符拆分。

### `regexp_count`

<!-- doc:function -->

`regexp_count(varchar(x), varchar(p)) → bigint`

计算不重叠的匹配次数，找不到为 0。

`SELECT regexp_count('a12b3','[0-9]+')` 得到 `2`。

### `regexp_position`

<!-- doc:function -->

`regexp_position(varchar(x), varchar(p)) → integer`、`regexp_position(varchar(x), varchar(p), integer) → integer`、`regexp_position(varchar(x), varchar(p), integer, integer) → integer`

返回命中的起始位置。从 1 开始，可继续给出起点和第几次，两者都要求正数。找不到为 −1。

`SELECT regexp_position('a12b3','[0-9]+',1,2)` 得到 `5`。

### `regexp_extract`

<!-- doc:function -->

`regexp_extract(varchar(x), varchar(p)) → varchar(x)`、`regexp_extract(varchar(x), varchar(p), bigint) → varchar(x)`

两项时取第一处完整匹配。第三项 0 也取整体，1 取第一对捕获括号，未命中返回 NULL，组号超出模式的捕获组范围会失败。

`SELECT regexp_extract('A12','A([0-9]+)'),regexp_extract('A12','A([0-9]+)',1)` 得到 `["A12","12"]`。

### `regexp_extract_all`

<!-- doc:function -->

`regexp_extract_all(varchar(x), varchar(p)) → array(varchar(x))`、`regexp_extract_all(varchar(x), varchar(p), bigint) → array(varchar(x))`

取每次匹配的整个文本或给定捕获组，顺序同源串。未命中返回空数组。

`SELECT cardinality(regexp_extract_all('abc','[0-9]+'))` 得到 `0`。

### `regexp_replace`

<!-- doc:function -->

`regexp_replace(varchar(x), varchar(p)) → varchar(x)`、`regexp_replace(varchar(x), varchar(p), varchar(y)) → varchar(x+max(x*y/2,y)*(x+1))`

第三项为替换字符串，省略时删除所有匹配处。只想匹配字面点号时更适合 replace。

`SELECT regexp_replace('a12b3','[0-9]+','*')` 得到 `"a*b*"`。

## URL 组件

取组件时传入完整 URL。`?` 后和 `#` 前是查询串。要对参数值编码时只传值本身，否则分隔符也会被编码。示例使用保留给说明用途的域名，不会访问网络。

### `url_decode`

<!-- doc:function -->

`url_decode(varchar(x)) → varchar(x)`

还原百分号编码并把加号解释为空格。字面加号应编码为 %2B。

`SELECT url_decode('a+b%2Bc')` 得到 `"a b+c"`。

### `url_encode`

<!-- doc:function -->

`url_encode(varchar(x)) → varchar(x*12)`

将空格编码为加号，其他需要转义的字符按 UTF-8 字节编码。

`SELECT url_encode('a b+c')` 得到 `"a+b%2Bc"`。

### `url_extract_protocol`

<!-- doc:function -->

`url_extract_protocol(varchar(x)) → varchar(x)`

取协议名，不含冒号。

`SELECT url_extract_protocol('https://a.example/x')` 得到 `"https"`。

### `url_extract_host`

<!-- doc:function -->

`url_extract_host(varchar(x)) → varchar(x)`

取主机名，排除协议、端口和路径。

`SELECT url_extract_host('https://a.example:8443/x')` 得到 `"a.example"`。

### `url_extract_port`

<!-- doc:function -->

`url_extract_port(varchar(x)) → bigint`

取显式端口号，未写端口返回 NULL。

`SELECT url_extract_port('https://a.example/x')` 得到 NULL。

### `url_extract_path`

<!-- doc:function -->

`url_extract_path(varchar(x)) → varchar(x)`

取路径，保留开头的斜线，去掉查询和片段。

`SELECT url_extract_path('https://a.example/x?q=7')` 得到 `"/x"`。

### `url_extract_parameter`

<!-- doc:function -->

`url_extract_parameter(varchar(x), varchar(y)) → varchar(x)`

按名称查第一个匹配的参数，缺少该参数返回 NULL。

`SELECT url_extract_parameter('https://a.example/?id=7&id=8','id')` 得到 `"7"`。

### `url_extract_query`

<!-- doc:function -->

`url_extract_query(varchar(x)) → varchar(x)`

取完整查询部分，不带问号和片段。

`SELECT url_extract_query('https://a.example/x?q=7#top')` 得到 `"q=7"`。

### `url_extract_fragment`

<!-- doc:function -->

`url_extract_fragment(varchar(x)) → varchar(x)`

取井号后的片段文本。

`SELECT url_extract_fragment('https://a.example/x?q=7#top')` 得到 `"top"`。
