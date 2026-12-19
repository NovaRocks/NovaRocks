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

## 负金额和异常数值

以下第二、三句用来定位两种不同错误，请分开执行。

```sql
SELECT round(DECIMAL '-1.005',2),truncate(DECIMAL '-1.005',2),truncate(DECIMAL '-1.005');
SELECT CAST('1000' AS DECIMAL(6,3));
SELECT DECIMAL '1.00'/0;
SELECT DECIMAL '1.00'/NULLIF(0,0),TRY_CAST('1000' AS DECIMAL(6,3));
SELECT is_nan(CAST('NaN' AS REAL)),is_infinite(CAST('Infinity' AS DOUBLE)),is_finite(TRY_CAST('bad' AS DOUBLE));
```

- 第一行是 −1.010、−1.000、−1。按两位舍入时中点离开零，截断则去掉尾数，指定位置不会自动把结果列改为两位小数。
- DECIMAL(6,3) 只有三位整数空间，文本 1000 转换失败，返回 `INVALID_CAST_ARGUMENT`。除数为零返回 `DIVISION_BY_ZERO`。只有业务允许缺失结果时才用第四句，两列均为 NULL。
- 最后得到 true、true、NULL。近似金额先判断是否有限，另报空值，不能用相等比较识别所有特殊值。参见[可空与必填写入](../connectors/iceberg/dml.md#文本金额会写成什么)。

下一步[比较两种汇总顺序](aggregate.md#为什么同一张报表差一分钱)。

## 数值函数逐项查阅

按参数从左到右阅读签名，箭头后是返回类型。除无参数形式外，本页数值函数传入 SQL NULL 时结果为 NULL。整数保留签名所示的宽度，DECIMAL 的 p 是精度、s 是小数位数，派生精度可用 `typeof` 核对。例子中科学记数法输入为 DOUBLE，浮点结果均按展示精度理解，比较时应给出容差。另见[运算符与表达式](../sql-language/README.md)。

### `abs`

<!-- doc:function -->

`abs(bigint) → bigint`、`abs(decimal(p,s)) → decimal(p,s)`、`abs(double) → double`、`abs(integer) → integer`、`abs(real) → real`、`abs(smallint) → smallint`、`abs(tinyint) → tinyint`

取绝对值。`abs(-2.50)` 保留两位小数，整数的最小负值在原类型内没有正数对应值，先扩大类型再求值。

`SELECT abs(CAST('-2147483648' AS INTEGER))` 报错 `NUMERIC_VALUE_OUT_OF_RANGE`。

### `sign`

<!-- doc:function -->

`sign(bigint) → bigint`、`sign(decimal(p,s)) → decimal(1,0)`、`sign(double) → double`、`sign(integer) → integer`、`sign(real) → real`、`sign(smallint) → smallint`、`sign(tinyint) → tinyint`

按正、零、负分别返回 1、0、−1。定点输入的结果精度为一位。

`SELECT sign(-4)` 得到 `-1`。

### `mod`

<!-- doc:function -->

`mod(bigint,bigint) → bigint`、`mod(decimal(p1,s1),decimal(p2,s2)) → decimal(result_precision,result_scale)`、`mod(double,double) → double`、`mod(integer,integer) → integer`、`mod(real,real) → real`、`mod(smallint,smallint) → smallint`、`mod(tinyint,tinyint) → tinyint`

先被除数后除数。整数余数与被除数同号，整数除数为零会失败。

`SELECT mod(-7,3)` 得到 `-1`。

### `ceil`

<!-- doc:function -->

`ceil(bigint) → bigint`、`ceil(decimal(p,s)) → decimal(rp,0)`、`ceil(double) → double`、`ceil(integer) → integer`、`ceil(real) → real`、`ceil(smallint) → smallint`、`ceil(tinyint) → tinyint`

向正无穷取整。定点输入返回零位小数。

`SELECT ceil(-2.7e0)` 得到 `-2`。

### `ceiling`

<!-- doc:function -->

`ceiling(bigint) → bigint`、`ceiling(decimal(p,s)) → decimal(rp,0)`、`ceiling(double) → double`、`ceiling(integer) → integer`、`ceiling(real) → real`、`ceiling(smallint) → smallint`、`ceiling(tinyint) → tinyint`

与 [ceil](#ceil) 同义，负数向零方向靠近。

`SELECT ceiling(-2.7e0)` 得到 `-2`。

### `floor`

<!-- doc:function -->

`floor(bigint) → bigint`、`floor(decimal(p,s)) → decimal(rp,0)`、`floor(double) → double`、`floor(integer) → integer`、`floor(real) → real`、`floor(smallint) → smallint`、`floor(tinyint) → tinyint`

向负无穷取整。与截去小数部分的区别在负数上最明显。

`SELECT floor(-2.7e0)` 得到 `-3`。

### `round`

<!-- doc:function -->

`round(bigint) → bigint`、`round(bigint, integer) → bigint`、`round(decimal(p,s)) → decimal(rp,0)`、`round(decimal(p,s), integer) → decimal(rp,s)`、`round(double) → double`、`round(double, integer) → double`、`round(integer) → integer`、`round(integer, integer) → integer`、`round(real) → real`、`round(real, integer) → real`、`round(smallint) → smallint`、`round(smallint, integer) → smallint`、`round(tinyint) → tinyint`、`round(tinyint, integer) → tinyint`

按第二项指定的小数位数舍入，省略时取整。负位数表示舍入到小数点左侧，定点值与浮点值的中间表示不同。

`SELECT round(12.378e0,2)` 得到 `12.38`。

### `truncate`

<!-- doc:function -->

`truncate(decimal(p,s)) → decimal(rp,0)`、`truncate(decimal(p,s), integer) → decimal(p,s)`、`truncate(double) → double`、`truncate(real) → real`

朝零截断，只有 DECIMAL 重载接受第二项指定保留的小数位数，省略则去掉小数，不发生四舍五入。

`SELECT CAST(truncate(-2.79,1) AS DOUBLE)` 得到 `-2.7`。

### `pow`

<!-- doc:function -->

`pow(double, double) → double`

按底数、指数的次序计算幂。负数求非整数次幂前应检查定义域。

`SELECT pow(2,3)` 得到 `8`。

### `power`

<!-- doc:function -->

`power(double, double) → double`

与 [pow](#pow) 同义，负指数给出倒数幂。

`SELECT power(2,-1)` 得到 `0.5`。

### `sqrt`

<!-- doc:function -->

`sqrt(double) → double`

非负数的平方根。负实数输入可用 is_nan 检查。

`SELECT sqrt(9)` 得到 `3`。

### `cbrt`

<!-- doc:function -->

`cbrt(double) → double`

实数立方根，负数保留符号。

`SELECT round(cbrt(-8),5)` 得到 `-2`。

### `e`

<!-- doc:function -->

`e() → double`

自然对数的底数，用空括号调用。

`SELECT round(e(),4)` 得到 `2.7183`。

### `exp`

<!-- doc:function -->

`exp(double) → double`

求 e 的指定次幂，结果很大时应检查是否有限。

`SELECT round(exp(1),4)` 得到 `2.7183`。

### `ln`

<!-- doc:function -->

`ln(double) → double`

以 e 为底的对数，实数有限结果需要正输入。

`SELECT round(ln(e()),6)` 得到 `1`。

### `log`

<!-- doc:function -->

`log(double, double) → double`

先底数再真数，底数应为正且不等于 1，真数应为正。

`SELECT log(2,8)` 得到 `3`。

### `log2`

<!-- doc:function -->

`log2(double) → double`

正数以 2 为底的对数。

`SELECT log2(16)` 得到 `4`。

### `log10`

<!-- doc:function -->

`log10(double) → double`

正数以 10 为底的对数。

`SELECT log10(100)` 得到 `2`。

### `pi`

<!-- doc:function -->

`pi() → double`

圆周率，返回双精度近似值。

`SELECT round(pi(),4)` 得到 `3.1416`。

### `radians`

<!-- doc:function -->

`radians(double) → double`

角度转弧度。半圈对应 π。

`SELECT round(radians(180),4)` 得到 `3.1416`。

### `degrees`

<!-- doc:function -->

`degrees(double) → double`

弧度转角度，常用来读取反三角函数的结果。

`SELECT degrees(pi())` 得到 `180`。

### `sin`

<!-- doc:function -->

`sin(double) → double`

求弧度的正弦，示例先将 30 度换算为弧度。

`SELECT round(sin(radians(30)),4)` 得到 `0.5`。

### `cos`

<!-- doc:function -->

`cos(double) → double`

求弧度的余弦，半圈的余弦为负一。

`SELECT cos(pi())` 得到 `-1`。

### `tan`

<!-- doc:function -->

`tan(double) → double`

求弧度的正切，接近 π/2 的奇数倍时对误差敏感。

`SELECT round(tan(pi()/4),4)` 得到 `1`。

### `asin`

<!-- doc:function -->

`asin(double) → double`

反正弦，输入应在 −1 到 1 之间，结果为弧度。

`SELECT degrees(asin(1))` 得到 `90`。

### `acos`

<!-- doc:function -->

`acos(double) → double`

反余弦，实数输入范围为闭区间 [−1,1]，结果为弧度。

`SELECT degrees(acos(0))` 得到 `90`。

### `atan`

<!-- doc:function -->

`atan(double) → double`

反正切，输入为斜率，结果为弧度。判断象限用 atan2。

`SELECT degrees(atan(1))` 得到 `45`。

### `atan2`

<!-- doc:function -->

`atan2(double, double) → double`

按纵坐标 y、横坐标 x 求有向角，保留象限。

`SELECT degrees(atan2(1,0))` 得到 `90`。

## 表示、分桶和随机值

进制为 2 到 36，非法数字和超出范围的进制都应单独检查。展示文本不参与后续数值计算。

### `to_base`

<!-- doc:function -->

`to_base(bigint, bigint) → varchar(64)`

把有符号整数按指定进制输出，字母采用小写。

`SELECT to_base(255,16)` 得到 `"ff"`。

### `from_base`

<!-- doc:function -->

`from_base(varchar(x), bigint) → bigint`

把文本按第二项的进制解析为 BIGINT，越界无法表示。

`SELECT from_base('ff',16)` 得到 `255`。

### `format_number`

<!-- doc:function -->

`format_number(bigint) → varchar`、`format_number(double) → varchar`

数量级缩写，适合报表标签。相同显示文本不保证原数相等。

`SELECT format_number(12000)` 得到 `"12K"`。

### `bar`

<!-- doc:function -->

`bar(double, bigint) → varchar`

按比例与正整数宽度画终端色条。结果包括控制字符，文本长度会超过可见宽度。

`SELECT length(bar(0.5,8)) > 8` 得到 `true`。

### `width_bucket`

<!-- doc:function -->

`width_bucket(double, double, double, bigint) → bigint`

依次为值、起点、终点和正桶数。两端要不同。递增时下界纳入第一桶，上界落在末桶之后。

`SELECT width_bucket(100,0,100,4)` 得到 `5`。

### `rand`

<!-- doc:function -->

`rand() → double`、`rand(bigint) → bigint`、`rand(integer) → integer`、`rand(smallint) → smallint`、`rand(tinyint) → tinyint`

与 [random](#random) 同义。上界为正整数，结果不包含上界。

`SELECT rand(1)` 得到 `0`。

### `random`

<!-- doc:function -->

`random() → double`、`random(bigint) → bigint`、`random(integer) → integer`、`random(smallint) → smallint`、`random(tinyint) → tinyint`

无参返回 [0,1) 内的 DOUBLE，带正整数 n 时返回同宽度的 [0,n) 整数。每次求值可能不同。

`SELECT typeof(random()),typeof(random(7)),random(7) BETWEEN 0 AND 6` 得到 `["double","integer",true]`。

### `infinity`

<!-- doc:function -->

`infinity() → double`

返回正无穷，负无穷可取相反数。

`SELECT is_infinite(-infinity())` 得到 `true`。

### `nan`

<!-- doc:function -->

`nan() → double`

产生非数浮点值，仍有类型。检查它用 is_nan。

`SELECT nan() IS NULL` 得到 `false`。

### `is_finite`

<!-- doc:function -->

`is_finite(double) → boolean`、`is_finite(number) → boolean`、`is_finite(real) → boolean`

排除正负无穷和 NaN。

`SELECT is_finite(infinity())` 得到 `false`。

### `is_infinite`

<!-- doc:function -->

`is_infinite(double) → boolean`、`is_infinite(number) → boolean`

只识别正负无穷，NaN 不属于无穷。

`SELECT is_infinite(nan())` 得到 `false`。

### `is_nan`

<!-- doc:function -->

`is_nan(double) → boolean`、`is_nan(number) → boolean`、`is_nan(real) → boolean`

识别非数值，不能拿来判断 SQL NULL。

`SELECT is_nan(nan())` 得到 `true`。

## 位操作逐项查阅

位数按整数输入类型确定。移位第二项是位数，示例均取非负且小于字宽的值，逻辑右移在高位补零，算术右移补符号位。

### `bit_count`

<!-- doc:function -->

`bit_count(bigint, bigint) → bigint`

按第二项指定的补码宽度统计置位数。宽度要在 2 至 64 之间且能表示输入。

`SELECT bit_count(-1,8)` 得到 `8`。

### `bitwise_and`

<!-- doc:function -->

`bitwise_and(bigint, bigint) → bigint`

两数都置位才保留，常用于掩码。

`SELECT bitwise_and(5,3)` 得到 `1`。

### `bitwise_or`

<!-- doc:function -->

`bitwise_or(bigint, bigint) → bigint`

两数任一置位就保留。

`SELECT bitwise_or(5,3)` 得到 `7`。

### `bitwise_xor`

<!-- doc:function -->

`bitwise_xor(bigint, bigint) → bigint`

对应位不同才置位。

`SELECT bitwise_xor(5,3)` 得到 `6`。

### `bitwise_not`

<!-- doc:function -->

`bitwise_not(bigint) → bigint`

逐位取反，包括符号位。

`SELECT bitwise_not(0)` 得到 `-1`。

### `bitwise_left_shift`

<!-- doc:function -->

`bitwise_left_shift(bigint, integer) → bigint`、`bitwise_left_shift(integer, integer) → integer`、`bitwise_left_shift(smallint, integer) → smallint`、`bitwise_left_shift(tinyint, integer) → tinyint`

左移后在低位补零，超出结果位宽的高位丢弃。

`SELECT bitwise_left_shift(1,3)` 得到 `8`。

### `bitwise_right_shift`

<!-- doc:function -->

`bitwise_right_shift(bigint, integer) → bigint`、`bitwise_right_shift(integer, integer) → integer`、`bitwise_right_shift(smallint, integer) → smallint`、`bitwise_right_shift(tinyint, integer) → tinyint`

逻辑右移，负数也在高位补零。

`SELECT bitwise_right_shift(CAST(-8 AS TINYINT),2)` 得到 `62`。

### `bitwise_right_shift_arithmetic`

<!-- doc:function -->

`bitwise_right_shift_arithmetic(bigint, integer) → bigint`、`bitwise_right_shift_arithmetic(integer, integer) → integer`、`bitwise_right_shift_arithmetic(smallint, integer) → smallint`、`bitwise_right_shift_arithmetic(tinyint, integer) → tinyint`

算术右移负数时保留符号。

`SELECT bitwise_right_shift_arithmetic(-8,2)` 得到 `-2`。

## 分布函数逐项查阅

累计概率是左尾面积。分位点是给定概率所对应的取值。Wilson 示例取 8 次成功、10 次试验和 z = 1.96，同一组输入一起读取两个端点。

### `normal_cdf`

<!-- doc:function -->

`normal_cdf(double, double, double) → double`

依次传均值、正标准差、观测值，求正态分布累计概率。

`SELECT normal_cdf(10,2,10)` 得到 `0.5`。

### `inverse_normal_cdf`

<!-- doc:function -->

`inverse_normal_cdf(double, double, double) → double`

均值、正标准差、概率。概率必须严格大于 0 且小于 1。

`SELECT inverse_normal_cdf(10,2,0.5)` 得到 `10`。

### `beta_cdf`

<!-- doc:function -->

`beta_cdf(double, double, double) → double`

前两项是正形状参数，最后是闭区间 [0,1] 内的观测值。

`SELECT round(beta_cdf(1,1,0.5),6)` 得到 `0.5`。

### `inverse_beta_cdf`

<!-- doc:function -->

`inverse_beta_cdf(double, double, double) → double`

前两项为正形状参数，最后是 [0,1] 内的概率，端点可用。

`SELECT round(inverse_beta_cdf(1,1,0.5),6)` 得到 `0.5`。

### `t_cdf`

<!-- doc:function -->

`t_cdf(double, double) → double`

依次为观测值和至少为 1 的自由度，求 Student t 分布的累计概率。

`SELECT t_cdf(0,1)` 得到 `0.5`。

### `t_pdf`

<!-- doc:function -->

`t_pdf(double, double) → double`

依次为观测值和至少为 1 的自由度，输出该点概率密度。

`SELECT round(t_pdf(0,1),4)` 得到 `0.3183`。

### `wilson_interval_lower`

<!-- doc:function -->

`wilson_interval_lower(bigint, bigint, double) → double`

成功次数、总次数、z 分数对应的比例区间下界。总次数为正，成功次数在零和总次数之间，z 为非负值。

`SELECT round(wilson_interval_lower(8,10,1.96),3)` 得到 `0.49`。

### `wilson_interval_upper`

<!-- doc:function -->

`wilson_interval_upper(bigint, bigint, double) → double`

与 [下界](#wilson_interval_lower) 使用相同的样本和 z 分数，求比例区间上界。

`SELECT round(wilson_interval_upper(8,10,1.96),3)` 得到 `0.943`。
