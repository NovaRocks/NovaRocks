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

# 日期、时间与时区

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

先确定数据记录的是当地日期、当地时间还是带时区的时刻。类型和显示精度见[时间字面量](../sql-language/types.md#日期时间和时区)。

## 月末与整段日期

`date` 转成日期，`date_trunc` 取所在周期起点，`last_day_of_month` 取月底。`date_add` 的参数依次是单位、数量和原值，`date_diff` 按第三项减第二项计算。

```sql
SELECT date('2024-02-29'), date_trunc('month', DATE '2024-02-29'),
       last_day_of_month(DATE '2024-02-01');
SELECT date_add('month', 1, DATE '2024-01-31'),
       date_diff('day', DATE '2024-02-01', DATE '2024-03-01');
```

2024 年 2 月从 1 日开始，到 29 日结束。1 月 31 日加一个月落在 2 月 29 日。从 2 月 1 日到 3 月 1 日相差 29 天。筛选整月的写法见[月报](../sql-statements/monthly-sales.md)。

## 日历字段

按日期取年、季度、月、月中第几日。`day` 和 `day_of_month` 等价。`dow`、`doy` 分别是 `day_of_week` 和 `day_of_year` 的短写。

```sql
WITH t(d) AS (VALUES DATE '2024-02-29')
SELECT year(d), quarter(d), month(d), day(d), day_of_month(d),
       day_of_week(d), dow(d), day_of_year(d), doy(d),
       week(d), week_of_year(d) FROM t;
WITH t(v) AS (VALUES TIME '09:08:07')
SELECT hour(v), minute(v), second(v) FROM t;
```

2 月 29 日是第一季度的星期四，星期编号为 4，是当年第 60 天。`week` 与 `week_of_year` 得到相同周号。跨年周报优先使用周起始日期作键，避免拼接日历年和周号。时间示例得到 9、8、7。

## 从日志文本取得时间

`date_parse` 按给定格式读入本地时间，`date_format` 按格式输出文本。区分月份 `%m` 和分钟 `%i`。

```sql
SELECT date_format(date_parse('2024-02-29 09:08:07', '%Y-%m-%d %H:%i:%s'),
                   '%Y%m%d %H:%i');
```

输出 20240229 09:08。输入没有时区，要匹配带时区的日志，先明确原始时间的来源。

## 附加时区和转换时区

`with_timezone` 解释当地钟面所指的时刻，`at_timezone` 把同一个时刻换到另一个时区。先补时区，再做跨区比较。

```sql
WITH t(ts) AS (VALUES TIMESTAMP '2024-03-01 07:30:00')
SELECT with_timezone(ts,'Asia/Shanghai'),
       at_timezone(with_timezone(ts,'Asia/Shanghai'),'UTC') FROM t;
SELECT from_unixtime(0, 'UTC'), to_unixtime(TIMESTAMP '1970-01-01 00:00:01 UTC');
SELECT current_date IS NOT NULL, now() IS NOT NULL, now() = now();
```

上海的 3 月 1 日 07:30 对应 UTC 的 2 月 29 日 23:30。Unix 时间使用秒，0 对应 UTC 的 1970 年 1 月 1 日零时，后一列为 1。`current_date` 用关键字形式，`now()` 返回带时区的语句时间。最后一条可以核对同一语句内的时间一致性。

## 订单按哪个月结算

上海的 3 月 1 日零时与 UTC 的 2 月 29 日 16 时指向同一瞬间。先在两个新连接中分别用 [HTTP 会话设置](../clients/http.md) 指定 `X-Trino-Time-Zone` 为 UTC 和 Asia/Shanghai。客户端声明 `PARAMETRIC_DATETIME`。下面前两句用来检查哪里依赖连接设置。

```sql
SELECT current_timezone(),CAST(TIMESTAMP '2024-02-29 16:00:00' AS TIMESTAMP(6) WITH TIME ZONE);
SELECT at_timezone(TIMESTAMP '2024-02-29 16:00:00 UTC','Asia/Shanghai'),
       with_timezone(TIMESTAMP '2024-02-29 16:00:00','Asia/Shanghai');
SELECT with_timezone(TIMESTAMP '2024-03-10 02:30:00','America/New_York'),
       with_timezone(TIMESTAMP '2024-11-03 01:30:00','America/New_York') AT TIME ZONE 'UTC';
SELECT TIMESTAMP '2024-03-10 06:59:59 UTC' AT TIME ZONE 'America/New_York',
       TIMESTAMP '2024-03-10 07:00:00 UTC' AT TIME ZONE 'America/New_York';
SELECT date_add('month',1,DATE '2024-01-31'),year_of_week(DATE '2021-01-01'),week(DATE '2021-01-01'),
       date_format(TIMESTAMP '2024-02-29 16:00:00','%Y-%m-%d'),to_unixtime(TIMESTAMP '1970-01-01 00:00:01 UTC');
```

- 旧系统只给 16:00 这个钟面时间，直接转带时区类型会采用连接时区。两个连接第一句分别得到 16:00 UTC 与 16:00 Asia/Shanghai，相差八小时。来源有固定地区时用 `with_timezone` 明确附加。已经有绝对时刻则用 `at_timezone` 切换显示地区，第二句分别为上海 3 月 1 日 00:00 和 2 月 29 日 16:00。
- 纽约 2024 年 3 月 10 日从 01:59:59 跳到 03:00:00。给不存在的 02:30 附加地区，本例得到 03:30。11 月 3 日重复的 01:30 在这次试验中对应 05:30 UTC。原文缺少偏移就无法恢复作者选的是哪一次。入库前保留原偏移或 UTC，不要由这两个观测推断所有地区的歧义规则。
- 1 月末加一月得到闰日。2021 年 1 月 1 日属于 ISO 周年 2020 的第 53 周。格式化返回文本 2024-02-29，不能单凭文本推回时区。Unix 时间最后为 1 秒，毫秒输入须先换算单位并保留所需小数。

### 比较 UTC 分区与上海营业月

在任一连接中选择独占的可写 REST Schema，确认无 events。两行相差一微秒。wall 保存上海钟面时间，instant 保存时刻。

```sql
CREATE TABLE events(id INTEGER, wall TIMESTAMP(6), instant TIMESTAMP(6) WITH TIME ZONE)
WITH (format_version=3, partitioning=ARRAY['day(instant)']);
INSERT INTO events VALUES
 (1,TIMESTAMP '2024-02-29 23:59:59.999999',TIMESTAMP '2024-02-29 15:59:59.999999 UTC'),
 (2,TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '2024-02-29 16:00:00 UTC');
SELECT id,cast(wall AS VARCHAR),cast(instant AS VARCHAR),
       CAST(instant AT TIME ZONE 'Asia/Shanghai' AS DATE),typeof(wall),typeof(instant) FROM events ORDER BY id;
SELECT record_count FROM "events$partitions";
SELECT file_path,record_count FROM "events$files";
SELECT id FROM events WHERE instant>=TIMESTAMP '2024-02-01 00:00:00 Asia/Shanghai'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 Asia/Shanghai' ORDER BY id;
SELECT id FROM events WHERE instant>=TIMESTAMP '2024-02-01 00:00:00 UTC'
 AND instant<TIMESTAMP '2024-03-01 00:00:00 UTC' ORDER BY id;
```

| 订单 | instant 读回，UTC 2 月 29 日 | wall 读回 | 上海二月 | UTC 二月 |
|---|---|---|---|---|
| 1 | 15:59:59.999999 | 2 月 29 日 23:59:59.999999 | 入选 | 入选 |
| 2 | 16:00:00.000000 | 3 月 1 日 00:00:00.000000 | 不入选 | 入选 |

结果列分别为 timestamp(6)、timestamp(6) with time zone。两条记录在同一个分区，文件路径包含 `instant_day=2024-02-29`，分区记录数为 2。本例直接对 `"events$partitions"` 用 `SELECT *` 曾遇到 `GENERIC_INTERNAL_ERROR`，只投影计数并核对文件路径可完成检查。时间过滤仍按业务区间做左闭右开判断。恰好落在上界的第二笔留给三月，避免两次入账。

记录结果后执行 `DROP TABLE events`。更高精度按[落表对照](../connectors/iceberg/data-types.md#微秒与纳秒)另验。

## 单位、精度与日期计算

单位写成单数的字符串，大小写不敏感。`p` 表示秒的小数精度。这里的日期运算任一参数为 NULL 时返回 NULL。单位和输入类型不匹配会失败，例如 DATE 加 hour，或给时间戳加 microsecond。

| 输入 | 可选单位 | 越界时看什么 |
|---|---|---|
| DATE | day、week、month、quarter、year | 目标月份最后一天和日期范围 |
| TIME，带或不带时区 | millisecond、second、minute、hour | 过午夜从零点继续，结果没有日期 |
| TIMESTAMP，带或不带时区 | 上述两组单位 | 跨时区先确认依据哪一地的日历 |

`date_add('hour', 2, TIME '23:00:00')` 到次日 01:00，若需保留日期应使用时间戳。带区时间的日历操作按当地时间理解，夏令时切换附近的日历日不宜用固定秒数替换。

### `date`

<!-- doc:function -->

`date(timestamp(p)) → date`、`date(timestamp(p) with time zone) → date`、`date(varchar(x)) → date`

从日期文本或时间戳取日期部分。文本使用年、月、日完整格式，非法日期不能自动进位。

`SELECT date('2024-02-29')` 得到 `"2024-02-29"`。

### `date_add`

<!-- doc:function -->

`date_add(varchar(x), bigint, date) → date`、`date_add(varchar(x), bigint, time(p)) → time(p)`、`date_add(varchar(x), bigint, time(p) with time zone) → time(p) with time zone`、`date_add(varchar(x), bigint, timestamp(p)) → timestamp(p)`、`date_add(varchar(x), bigint, timestamp(p) with time zone) → timestamp(p) with time zone`

按单位、带符号的整数增量、起点计算，保持输入种类和精度。月底到短月时取最后有效日。

`SELECT date_add('month',1,DATE '2024-01-31')` 得到 `"2024-02-29"`。

### `date_diff`

<!-- doc:function -->

`date_diff(varchar(x), date, date) → bigint`、`date_diff(varchar(x), time(p) with time zone, time(p) with time zone) → bigint`、`date_diff(varchar(x), time(p), time(p)) → bigint`、`date_diff(varchar(x), timestamp(p) with time zone, timestamp(p) with time zone) → bigint`、`date_diff(varchar(x), timestamp(p), timestamp(p)) → bigint`

按单位、起点、终点求完整单位数。交换起点和终点会改变差的方向。

`SELECT date_diff('day',DATE '2024-03-01',DATE '2024-02-28')` 得到 `-2`。

### `date_trunc`

<!-- doc:function -->

`date_trunc(varchar(x), date) → date`、`date_trunc(varchar(x), time(p)) → time(p)`、`date_trunc(varchar(x), time(p) with time zone) → time(p) with time zone`、`date_trunc(varchar(x), timestamp(p)) → timestamp(p)`、`date_trunc(varchar(x), timestamp(p) with time zone) → timestamp(p) with time zone`

按指定单位向下取到周期起点，周从周一开始。可用作周报分组键。

`SELECT date_trunc('week',DATE '2024-02-29')` 得到 `"2024-02-26"`。

### `last_day_of_month`

<!-- doc:function -->

`last_day_of_month(date) → date`、`last_day_of_month(timestamp(p)) → date`、`last_day_of_month(timestamp(p) with time zone) → date`

按输入的公历年月取月底，返回 DATE。与按月取起点配合即可显示月份范围。

`SELECT last_day_of_month(DATE '2024-02-01')` 得到 `"2024-02-29"`。

## 字段及别名

日期字段按公历读取，星期与周号按 ISO 周历读取。带区时间从对应当地时间取字段。区间要看首字段。`INTERVAL '27' HOUR` 的 hour 是 27，改写为 `INTERVAL '1 03:00:00' DAY TO SECOND` 后 hour 是 3。两者 day 都是 1。同样，14 MONTH 的 month 是 14，1-2 YEAR TO MONTH 的 month 是 2。累计时长用 date_diff。

### `year`

<!-- doc:function -->

`year(date) → bigint`、`year(interval year to month) → bigint`、`year(timestamp(p)) → bigint`、`year(timestamp(p) with time zone) → bigint`

给出日历年，年月区间则取年分量。年初的周号可能属于上一周年。

`SELECT year(DATE '2024-02-29')` 得到 `2024`。

### `quarter`

<!-- doc:function -->

`quarter(date) → bigint`、`quarter(timestamp(p)) → bigint`、`quarter(timestamp(p) with time zone) → bigint`

按月给出 1 至 4 的季度编号。

`SELECT quarter(DATE '2024-02-29')` 得到 `1`。

### `month`

<!-- doc:function -->

`month(date) → bigint`、`month(interval year to month) → bigint`、`month(timestamp(p)) → bigint`、`month(timestamp(p) with time zone) → bigint`

日历月份从 1 到 12，年月区间取月分量。

`SELECT month(DATE '2024-02-29')` 得到 `2`。

### `day`

<!-- doc:function -->

`day(date) → bigint`、`day(interval day to second) → bigint`、`day(timestamp(p)) → bigint`、`day(timestamp(p) with time zone) → bigint`

给出月中的日号，日秒区间取天数。

`SELECT day(DATE '2024-02-29')` 得到 `29`。

### `day_of_month`

<!-- doc:function -->

`day_of_month(date) → bigint`、`day_of_month(interval day to second) → bigint`、`day_of_month(timestamp(p)) → bigint`、`day_of_month(timestamp(p) with time zone) → bigint`

与 [day](#day) 相同，不累计之前月份的日数。

`SELECT day_of_month(DATE '2024-02-29')` 得到 `29`。

### `day_of_week`

<!-- doc:function -->

`day_of_week(date) → bigint`、`day_of_week(timestamp(p)) → bigint`、`day_of_week(timestamp(p) with time zone) → bigint`

周一为 1，周日为 7。

`SELECT day_of_week(DATE '2024-02-29')` 得到 `4`。

### `dow`

<!-- doc:function -->

`dow(date) → bigint`、`dow(timestamp(p)) → bigint`、`dow(timestamp(p) with time zone) → bigint`

[day_of_week](#day_of_week) 的短写。

`SELECT dow(DATE '2024-03-03')` 得到 `7`。

### `day_of_year`

<!-- doc:function -->

`day_of_year(date) → bigint`、`day_of_year(timestamp(p)) → bigint`、`day_of_year(timestamp(p) with time zone) → bigint`

从元旦 1 开始计日，闰年最后一天是 366。

`SELECT day_of_year(DATE '2024-02-29')` 得到 `60`。

### `doy`

<!-- doc:function -->

`doy(date) → bigint`、`doy(timestamp(p)) → bigint`、`doy(timestamp(p) with time zone) → bigint`

[day_of_year](#day_of_year) 的短写。

`SELECT doy(DATE '2024-12-31')` 得到 `366`。

### `week`

<!-- doc:function -->

`week(date) → bigint`、`week(timestamp(p)) → bigint`、`week(timestamp(p) with time zone) → bigint`

取 ISO 周号，范围 1 至 53。跨年时可以用 date_trunc 获取对应周一。

`SELECT week(DATE '2024-02-29')` 得到 `9`。

### `week_of_year`

<!-- doc:function -->

`week_of_year(date) → bigint`、`week_of_year(timestamp(p)) → bigint`、`week_of_year(timestamp(p) with time zone) → bigint`

与 [week](#week) 共用周规则，不能简单按年初后每七天划分。

`SELECT week_of_year(DATE '2024-02-29')` 得到 `9`。

### `year_of_week`

<!-- doc:function -->

`year_of_week(date) → bigint`、`year_of_week(timestamp(p)) → bigint`、`year_of_week(timestamp(p) with time zone) → bigint`

取 ISO 周所属的年份。跨年周报应把它与 [week](#week) 配对。2021 年 1 月 1 日仍在 2020 年的第 53 周，1 月 4 日星期一才是 2021 年第 1 周。

```sql
SELECT d, year(d), year_of_week(d), week(d)
FROM (VALUES DATE '2021-01-01', DATE '2021-01-04') AS t(d)
ORDER BY d;
```

两行的日历年都是 2021。最后两列依次是 `2020, 53` 和 `2021, 1`。使用带区时间戳时，按该时刻在对应时区的日期计算。

### `yow`

<!-- doc:function -->

`yow(date) → bigint`、`yow(timestamp(p)) → bigint`、`yow(timestamp(p) with time zone) → bigint`

[year_of_week](#year_of_week) 的短写。`SELECT yow(TIMESTAMP '2021-01-01 12:00:00')` 得到 `2020`。

### `hour`

<!-- doc:function -->

`hour(interval day to second) → bigint`、`hour(time(p)) → bigint`、`hour(time(p) with time zone) → bigint`、`hour(timestamp(p)) → bigint`、`hour(timestamp(p) with time zone) → bigint`

按 24 小时制取小时或日秒区间的小时分量。

`SELECT hour(INTERVAL '27' HOUR),hour(INTERVAL '1 03:00:00' DAY TO SECOND)` 得到 `[27,3]`。

### `minute`

<!-- doc:function -->

`minute(interval day to second) → bigint`、`minute(time(p)) → bigint`、`minute(time(p) with time zone) → bigint`、`minute(timestamp(p)) → bigint`、`minute(timestamp(p) with time zone) → bigint`

取分钟分量，舍去更细时间部分。

`SELECT minute(TIME '09:08:07')` 得到 `8`。

### `second`

<!-- doc:function -->

`second(interval day to second) → bigint`、`second(time(p)) → bigint`、`second(time(p) with time zone) → bigint`、`second(timestamp(p)) → bigint`、`second(timestamp(p) with time zone) → bigint`

取整秒分量，秒的小数部分不会进入结果。

`SELECT second(TIME '09:08:07.567')` 得到 `7`。

### `millisecond`

<!-- doc:function -->

`millisecond(interval day to second) → bigint`、`millisecond(time(p)) → bigint`、`millisecond(time(p) with time zone) → bigint`、`millisecond(timestamp(p)) → bigint`、`millisecond(timestamp(p) with time zone) → bigint`

取秒内的毫秒分量。`SELECT millisecond(TIME '23:59:59.123456')` 得到 `123`。日秒区间保留分量的符号，如 `-1.123` 秒的分量为 `-123`，总毫秒数为 `-1123`。

## 解析和显示耗时

```sql
SELECT to_milliseconds(parse_duration('42.8ms')),
       millisecond(INTERVAL '-1.123' SECOND),
       to_milliseconds(INTERVAL '-1.123' SECOND),
       human_readable_seconds(3661);
```

前三列分别得到 `43`、`-123`、`-1123`。最后一列是 `1 hour, 1 minute, 1 second`。需要对耗时求和或排序时保留区间或数值，只在展示时转成文字。

### `parse_duration`

<!-- doc:function -->

`parse_duration(varchar(x)) → interval day(9) to second(6)`

将一段非负数值和单位解析为日秒区间，按最近的整毫秒取值。单位可用 `ns`、`us`、`ms`、`s`、`m`、`h` 和 `d`。例如 `SELECT to_milliseconds(parse_duration('1.5 h'))` 得到 `5400000`。返回类型可存微秒，解析已经舍入到毫秒。

未知单位如 `7fortnights` 会报 `INVALID_FUNCTION_ARGUMENT`。清洗字符串时可用 `TRY(parse_duration(elapsed))` 保留该行并将解析失败的值置为 NULL。

### `to_milliseconds`

<!-- doc:function -->

`to_milliseconds(interval day(q) to second(r)) → bigint`

把完整日秒区间换算成毫秒，向零截断不足一毫秒的部分。例如 `SELECT to_milliseconds(INTERVAL '-0.0009' SECOND(1,4))` 得到 `0`。年月区间不匹配该签名，传入 `INTERVAL '1' MONTH` 会报 `FUNCTION_NOT_FOUND`。

### `human_readable_seconds`

<!-- doc:function -->

`human_readable_seconds(double) → varchar`

输入单位为秒。对绝对值四舍五入到整秒，按周、日、小时、分钟、秒输出英文，跳过值为零的部分。`SELECT human_readable_seconds(-0.5), human_readable_seconds(0)` 得到 `'1 second'` 和 `'0 seconds'`。NaN 或无穷值会报 `INVALID_FUNCTION_ARGUMENT`。

## 文本格式和解析精度

以下是 date_format 可用的格式片段。解析日志时先选能完整表达输入的组合，原样保留分隔符。

| 用途 | 格式 | 2024 年 2 月 29 日 13 点 08 分 07.123456 秒 |
|---|---|---|
| 年、月、日 | `%Y %y %m %c %d %e` | `2024 24 02 2 29 29` |
| 星期名、月份名 | `%a %W %b %M` | `Thu Thursday Feb February` |
| 年内日号、周号和周年 | `%j %v %x` | `060 09 2024` |
| 24 小时和 12 小时 | `%H %k %h %I %l %p` | `13 13 01 01 1 PM` |
| 分、秒和秒的小数 | `%i %s %S %f` | `08 07 07 123000` |
| 组合时间与百分号 | `%T %r %%` | `13:08:07 01:08:07 PM %` |

`%D` 不受支持。字符串 `2024/02/29` 配格式 `%Y-%m-%d` 会报 INVALID_FUNCTION_ARGUMENT。带时区的来源应单独明确时区，解析成无时区时间后不会自动找回偏移。

### `date_format`

<!-- doc:function -->

`date_format(timestamp(p) with time zone, varchar(x)) → varchar`、`date_format(timestamp(p), varchar(x)) → varchar`

时间戳在前，格式在后。%f 虽显示六位，当前按毫秒格式化。需要保留微秒时避免这个文本往返。

`SELECT date_format(TIMESTAMP '2024-02-29 13:08:07.123456','%f')` 得到 `"123000"`。

### `date_parse`

<!-- doc:function -->

`date_parse(varchar(x), varchar(y)) → timestamp(3)`

按第二项的模式解析第一项，结果为无时区的毫秒时间戳。

`SELECT date_parse('2024-02-29 09:08:07','%Y-%m-%d %H:%i:%s')` 得到 `"2024-02-29 09:08:07.000"`。

## 自定义时间格式

这两个函数使用 Joda 风格的模式。大写的 `MM` 表示月份，小写的 `mm` 表示分钟。使用 `%Y` 等占位符的格式见 [`date_format`](#date_format) 和 [`date_parse`](#date_parse)。

### `format_datetime`

<!-- doc:function -->

`format_datetime(timestamp(p), varchar(x)) → varchar`、`format_datetime(timestamp(p) with time zone, varchar(x)) → varchar`

按第二项的模式输出时间戳。需要输出时区偏移时，传入带时区的时间戳。月份和星期的名称取决于会话语言。

`SELECT format_datetime(TIMESTAMP '2024-03-01 15:03:04', 'yyyy-MM-dd HH:mm')` 得到 `"2024-03-01 15:03"`。

### `parse_datetime`

<!-- doc:function -->

`parse_datetime(varchar(x), varchar(y)) → timestamp(3) with time zone`

按模式读取日期和时间。文本中没有时区时，使用会话时区。用 `ZZ` 读取带冒号的偏移。

`SELECT parse_datetime('2024-03-01 -03:30', 'yyyy-MM-dd ZZ')` 得到 `"2024-03-01 00:00:00.000 -03:30"`。

## ISO 8601 文本

### `from_iso8601_date`

<!-- doc:function -->

`from_iso8601_date(varchar(x)) → date`

将日历日期、年内序号或周日期解析为日期。周所属的年份可能与日历年不同。

`SELECT from_iso8601_date('2020-W53-5')` 得到 `"2021-01-01"`。

### `from_iso8601_timestamp`

<!-- doc:function -->

`from_iso8601_timestamp(varchar(x)) → timestamp(3) with time zone`

按毫秒精度解析时间戳。只给日期时取当天零点，省略时区时按会话时区解释。

`SELECT from_iso8601_timestamp('2024-02-29T14:25:36.123456789-03:30')` 得到 `"2024-02-29 14:25:36.123 -03:30"`。

### `from_iso8601_timestamp_nanos`

<!-- doc:function -->

`from_iso8601_timestamp_nanos(varchar(x)) → timestamp(9) with time zone`

保留纳秒精度。输入需要同时包含日期和时间。用 `Z` 明确指定 UTC。

`SELECT to_iso8601(from_iso8601_timestamp_nanos('2020-01-02T03:04:05.123456789Z'))` 得到 `"2020-01-02T03:04:05.123456789Z"`。

### `to_iso8601`

<!-- doc:function -->

`to_iso8601(date) → varchar(16)`、`to_iso8601(timestamp(p)) → varchar(n)`、`to_iso8601(timestamp(p) with time zone) → varchar(n)`

将日期或时间戳写成 ISO 8601 文本。小数位数沿用输入精度，返回类型的长度随精度和时区信息变化。若输入带时区，结果包含该时刻的 UTC 偏移。无时区的输入不追加偏移。

`SELECT to_iso8601(TIMESTAMP '2020-01-02 03:04:05.120')` 得到 `"2020-01-02T03:04:05.120"`。

## 会话时钟与瞬间

[会话时区](../sql-statements/set-time-zone.md)影响当前日期和默认时区。跨客户端对照时先固定时区或在表达式中写全。日期、时刻与类型转换规则见[类型说明](../sql-language/README.md)。

### `current_date`

<!-- doc:function -->

`current_date() → date`

按会话时区计算语句起始日期，SQL 使用不带括号的关键字。

`SELECT typeof(current_date)` 得到 `"date"`。

### `now`

<!-- doc:function -->

`now() → timestamp(3) with time zone`

读取本语句固定的带区时间，精度为毫秒。不能用两次 now 相减测量耗时。

`SELECT now()=now(),typeof(now())` 得到 `[true,"timestamp(3) with time zone"]`。

### `current_timezone`

<!-- doc:function -->

`current_timezone() → varchar`

返回当前语句使用的会话时区。按[设置会话时区](../sql-statements/set-time-zone.md)在同一连接设置 `Asia/Shanghai` 后，`SELECT current_timezone()` 得到 `'Asia/Shanghai'`。用下面的函数单独检查数据值携带的时区。

### `timezone`

<!-- doc:function -->

`timezone(time(p) with time zone) → varchar`、`timezone(timestamp(p) with time zone) → varchar`

带区 TIME 返回固定偏移，带区 TIMESTAMP 返回时区标识。以下两个值都使用零偏移，输出依次为 `'+00:00'` 和 `'UTC'`。

```sql
SELECT timezone(TIME '00:00:00+00:00'),
       timezone(TIMESTAMP '2021-01-01 00:00:00 UTC');
```

### `timezone_hour`

<!-- doc:function -->

`timezone_hour(time(p) with time zone) → bigint`、`timezone_hour(timestamp(p) with time zone) → bigint`

返回相对 UTC 偏移的小时分量。带地区名的时间戳使用该时刻的实际偏移，同一地区在冬夏可能不同。`SELECT timezone_hour(TIME '12:00:00-03:30')` 得到 `-3`。

### `timezone_minute`

<!-- doc:function -->

`timezone_minute(time(p) with time zone) → bigint`、`timezone_minute(timestamp(p) with time zone) → bigint`

返回有符号的分钟分量。`SELECT timezone_minute(TIME '12:00:00-03:30')` 得到 `-30`。计算完整偏移分钟数时使用 `timezone_hour(t) * 60 + timezone_minute(t)`，本例为 `-210`。

### `with_timezone`

<!-- doc:function -->

`with_timezone(timestamp(p), varchar(x)) → timestamp(p) with time zone`

给无时区的当地钟面附加指定时区并保留精度。确定来源时区后再换算瞬间。

`SELECT with_timezone(TIMESTAMP '2024-03-01 07:30:00','Asia/Shanghai')` 得到 `"2024-03-01 07:30:00.000 Asia/Shanghai"`。

### `at_timezone`

<!-- doc:function -->

`at_timezone(timestamp(p) with time zone, interval day(q) to second(r)) → timestamp(p) with time zone`、`at_timezone(timestamp(p) with time zone, varchar(x)) → timestamp(p) with time zone`

给带区时间更换显示时区，瞬间和精度不变。可传时区名或固定偏移区间，日期可能改变。

`SELECT at_timezone(TIMESTAMP '2024-03-01 07:30:00 Asia/Shanghai','UTC')` 得到 `"2024-02-29 23:30:00.000 UTC"`。

### `from_unixtime`

<!-- doc:function -->

`from_unixtime(double) → timestamp(3) with time zone`、`from_unixtime(double, bigint, bigint) → timestamp(3) with time zone`、`from_unixtime(double, varchar(x)) → timestamp(3) with time zone`

Unix 秒转带区毫秒时间戳。可省略时区使用会话时区，或给出时区名，或依次指定小时、分钟偏移。

`SELECT from_unixtime(0,8,0)` 得到 `"1970-01-01 08:00:00.000 +08:00"`。

### `from_unixtime_nanos`

<!-- doc:function -->

`from_unixtime_nanos(bigint) → timestamp(9) with time zone`、`from_unixtime_nanos(decimal(p,s)) → timestamp(9) with time zone`

输入为距 1970 年元旦 UTC 零点的纳秒数，结果按会话时区显示。小数纳秒取最近整数，恰好半纳秒时向远离零的方向取整。

在 `Asia/Shanghai` 时区，`SELECT from_unixtime_nanos(DECIMAL '-0.5')` 得到 `"1970-01-01 07:59:59.999999999 Asia/Shanghai"`。

### `to_unixtime`

<!-- doc:function -->

`to_unixtime(timestamp(p) with time zone) → double`

以 1970 年元旦 UTC 零点为原点，返回带小数的秒数，DOUBLE 对极大时间值可能损失精度。

`SELECT to_unixtime(TIMESTAMP '1970-01-01 00:00:01.500 UTC')` 得到 `1.5`。
