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
