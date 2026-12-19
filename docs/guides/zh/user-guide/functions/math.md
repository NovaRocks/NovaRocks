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

# 数值、进制和概率计算

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

下列查询使用常量。先用 `typeof` 核实输入的类型，尤其注意整数、DECIMAL 和科学记数法的区别。

## 负数怎么取整

`floor` 朝负无穷取整，`ceil` 和 `ceiling` 朝正无穷取整。`truncate` 去掉指定位置以后的数字。`round` 按指定小数位舍入。

```sql
SELECT floor(-2.7), ceil(-2.7), ceiling(-2.7), truncate(-2.7), round(-2.7);
SELECT round(12.378, 2), truncate(12.378, 2), mod(17, 5), abs(-5), sign(-5);
SELECT greatest(7, 2, 9), least(7, 2, 9), greatest(7, CAST(NULL AS INTEGER));
```

第一条依次得到 −3、−2、−2、−2、−3。第二条对比 12.38 和 12.37，再取余数 2、绝对值 5、符号 −1。第三条得到 9、2、NULL。跨多行找极值用 `min` 和 `max`。

## 乘方、对数与角度

`pow` 和 `power` 求幂，`sqrt` 和 `cbrt` 求平方根和立方根。`ln` 的底是自然常数 `e()`，`log2` 和 `log10` 的底分别为 2 和 10。

```sql
SELECT pow(2, 3), power(2, 3), sqrt(9), cbrt(8);
SELECT ln(exp(1)), log(2, 8), log2(8), log10(100), round(e(), 3);
SELECT round(sin(radians(30)), 3), cos(0), tan(0), degrees(pi());
SELECT degrees(asin(1)), degrees(acos(1)), degrees(atan(1)), degrees(atan2(1, 0));
```

`log(2, 8)` 表示以 2 为底求 8 的对数，得到 3。三角函数使用弧度，`radians` 把度转成弧度，`degrees` 做相反转换。反三角函数一行依次约为 90、0、45、90 度，`atan2(y,x)` 保留象限。

## 区间与随机值

`width_bucket(x, low, high, n)` 把递增的区间等分为 n 桶。低于下界为 0，达到上界为 n+1。用 `bar` 把比例显示为指定宽度的文本条。

```sql
SELECT x, width_bucket(x, 0, 100, 4) AS bucket
FROM (VALUES -1, 0, 24, 25, 99, 100) AS t(x) ORDER BY x;
SELECT is_finite(2e0), is_infinite(infinity()), is_nan(nan());
SELECT random(10) BETWEEN 0 AND 9, rand(1), length(bar(0.5, 8));
```

桶号依次为 0、1、1、2、4、5。第二行三个检查均为 true。`random` 与 `rand` 的单参数形式从零开始且不含上界，不要用两次调用的值判断是否相等。`bar` 的输出含终端颜色控制字符，`length` 会计入它们，结果会大于 8。

## 进制、字节数与位运算

`to_base` 与 `from_base` 在整数和指定进制的文本间转换。`format_number` 面向展示。解析配置文本时两个名称共用同一个解析器，`1MB` 都是 1,048,576 字节。

```sql
SELECT to_base(255, 16), from_base('ff', 16), format_number(12000);
SELECT parse_data_size('1MB'), parse_presto_data_size('1MB');
SELECT bit_count(5, 8), bitwise_and(5, 3), bitwise_or(5, 3),
       bitwise_xor(5, 3), bitwise_not(0);
SELECT bitwise_left_shift(1, 3), bitwise_right_shift(8, 2),
       bitwise_right_shift_arithmetic(-8, 2);
```

第一次进制转换得到 ff，再还原成 255。按八位宽度计算，5 有两个 1。与、或、异或、取反依次得到 1、7、6、−1。左移得到 8，逻辑右移得到 2，算术右移保留符号，得到 −2。

## 概率分布与比例区间

给定均值与标准差，`normal_cdf` 把观测值换为累计概率，`inverse_normal_cdf` 把概率换回分位点。Beta 分布用两个形状参数。Student t 分布要区分累计概率 `t_cdf` 和密度 `t_pdf`。

```sql
SELECT normal_cdf(0, 1, 0), inverse_normal_cdf(0, 1, 0.5),
       beta_cdf(1, 1, 0.5), inverse_beta_cdf(1, 1, 0.5);
SELECT t_cdf(0, 1), round(t_pdf(0, 1), 4);
SELECT round(wilson_interval_lower(8, 10, 1.96), 3),
       round(wilson_interval_upper(8, 10, 1.96), 3);
```

第一条依次约为 0.5、0、0.5、0.5。第二条先传观测值 0，再传自由度 1，分别得到 0.5 和 0.3183。最后一条以 10 次中成功 8 次、给定 z 值 1.96 为例，计算 Wilson 比例区间的上下界，约为 0.490 和 0.943。输入成功次数和总次数，不要把 0.8 当作成功次数。
