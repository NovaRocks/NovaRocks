# 公开函数签名

[函数用法](README.md) · 由 `tools/ci/docs-reference.sh write` 生成。

按名称查找，或用 `SHOW FUNCTIONS` 核对当前服务。参数中的 `T` 表示类型变量，— 表示参数列表为空。`count` 的空参数形式在 SQL 中写成 `count(*)`。

## _

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`__array_element_at`](collections.md#__array_element_at) | scalar | `array(T), bigint` | `T` |
| [`__array_element_at`](collections.md#__array_element_at) | scalar | `array(T), integer` | `T` |
| [`__array_literal`](collections.md#__array_literal) | scalar | `T...` | `array(T)` |
| [`__array_struct_subfield`](collections.md#__array_struct_subfield) | scalar | `array(row(...)), varchar` | `array(T)` |
| [`__map_element_at`](collections.md#__map_element_at) | scalar | `map(K,V), K` | `V` |
| [`__map_element_at`](collections.md#__map_element_at) | scalar | `map(unknown,V), any` | `V` |

## A

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`abs`](math.md#abs) | scalar | `bigint` | `bigint` |
| [`abs`](math.md#abs) | scalar | `decimal(p,s)` | `decimal(p,s)` |
| [`abs`](math.md#abs) | scalar | `double` | `double` |
| [`abs`](math.md#abs) | scalar | `integer` | `integer` |
| [`abs`](math.md#abs) | scalar | `real` | `real` |
| [`abs`](math.md#abs) | scalar | `smallint` | `smallint` |
| [`abs`](math.md#abs) | scalar | `tinyint` | `tinyint` |
| [`acos`](math.md#acos) | scalar | `double` | `double` |
| [`all_match`](collections.md#all_match) | scalar | `array(T), function(T,boolean)` | `boolean` |
| [`any_match`](collections.md#any_match) | scalar | `array(T), function(T,boolean)` | `boolean` |
| [`any_value`](aggregate.md#any_value) | aggregate | `T` | `T` |
| [`approx_distinct`](statistics.md#approx_distinct) | aggregate | `T` | `bigint` |
| [`approx_distinct`](statistics.md#approx_distinct) | aggregate | `T, double` | `bigint` |
| [`approx_distinct`](statistics.md#approx_distinct) | aggregate | `boolean` | `bigint` |
| [`approx_distinct`](statistics.md#approx_distinct) | aggregate | `boolean, double` | `bigint` |
| [`approx_distinct`](statistics.md#approx_distinct) | aggregate | `unknown` | `bigint` |
| [`approx_distinct`](statistics.md#approx_distinct) | aggregate | `unknown, double` | `bigint` |
| [`approx_most_frequent`](statistics.md#approx_most_frequent) | aggregate | `bigint, bigint, bigint` | `map(bigint,bigint)` |
| [`approx_most_frequent`](statistics.md#approx_most_frequent) | aggregate | `bigint, varchar, bigint` | `map(varchar,bigint)` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `bigint, array(double)` | `array(bigint)` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `bigint, double` | `bigint` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `bigint, double, array(double)` | `array(bigint)` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `bigint, double, double` | `bigint` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `double, array(double)` | `array(double)` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `double, double` | `double` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `double, double, array(double)` | `array(double)` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `double, double, double` | `double` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `real, array(double)` | `array(real)` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `real, double` | `real` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `real, double, array(double)` | `array(real)` |
| [`approx_percentile`](statistics.md#approx_percentile) | aggregate | `real, double, double` | `real` |
| [`approx_set`](statistics.md#approx_set) | aggregate | `bigint` | `HyperLogLog` |
| [`approx_set`](statistics.md#approx_set) | aggregate | `double` | `HyperLogLog` |
| [`approx_set`](statistics.md#approx_set) | aggregate | `varchar(x)` | `HyperLogLog` |
| [`arbitrary`](aggregate.md#arbitrary) | aggregate | `T` | `T` |
| [`array_agg`](aggregate.md#array_agg) | aggregate | `T` | `array(T)` |
| [`array_distinct`](collections.md#array_distinct) | scalar | `array(T)` | `array(T)` |
| [`array_except`](collections.md#array_except) | scalar | `array(E), array(E)` | `array(E)` |
| [`array_first`](collections.md#array_first) | scalar | `array(E)` | `E` |
| [`array_first`](collections.md#array_first) | scalar | `array(E), function(E,boolean)` | `E` |
| [`array_histogram`](collections.md#array_histogram) | scalar | `array(T)` | `map(T,bigint)` |
| [`array_intersect`](collections.md#array_intersect) | scalar | `array(T), array(T)` | `array(T)` |
| [`array_join`](collections.md#array_join) | scalar | `array(T), varchar` | `varchar` |
| [`array_join`](collections.md#array_join) | scalar | `array(T), varchar, varchar` | `varchar` |
| [`array_last`](collections.md#array_last) | scalar | `array(E)` | `E` |
| [`array_max`](collections.md#array_max) | scalar | `array(T)` | `T` |
| [`array_min`](collections.md#array_min) | scalar | `array(T)` | `T` |
| [`array_position`](collections.md#array_position) | scalar | `array(T), T` | `bigint` |
| [`array_remove`](collections.md#array_remove) | scalar | `array(T), T` | `array(T)` |
| [`array_sort`](collections.md#array_sort) | scalar | `array(T)` | `array(T)` |
| [`array_sort`](collections.md#array_sort) | scalar | `array(T), function(T,T,integer)` | `array(T)` |
| [`array_union`](collections.md#array_union) | scalar | `array(E), array(E)` | `array(E)` |
| [`arrays_overlap`](collections.md#arrays_overlap) | scalar | `array(T), array(T)` | `boolean` |
| [`asin`](math.md#asin) | scalar | `double` | `double` |
| [`at_timezone`](datetime.md#at_timezone) | scalar | `timestamp(p) with time zone, interval day(q) to second(r)` | `timestamp(p) with time zone` |
| [`at_timezone`](datetime.md#at_timezone) | scalar | `timestamp(p) with time zone, varchar(x)` | `timestamp(p) with time zone` |
| [`atan`](math.md#atan) | scalar | `double` | `double` |
| [`atan2`](math.md#atan2) | scalar | `double, double` | `double` |
| [`avg`](aggregate.md#avg) | aggregate | `bigint` | `double` |
| [`avg`](aggregate.md#avg) | aggregate | `decimal(p,s)` | `decimal(p,s)` |
| [`avg`](aggregate.md#avg) | aggregate | `double` | `double` |
| [`avg`](aggregate.md#avg) | aggregate | `real` | `real` |

## B

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`bar`](math.md#bar) | scalar | `double, bigint` | `varchar` |
| [`beta_cdf`](math.md#beta_cdf) | scalar | `double, double, double` | `double` |
| [`bit_count`](math.md#bit_count) | scalar | `bigint, bigint` | `bigint` |
| [`bitwise_and`](math.md#bitwise_and) | scalar | `bigint, bigint` | `bigint` |
| [`bitwise_and_agg`](aggregate.md#bitwise_and_agg) | aggregate | `bigint` | `bigint` |
| [`bitwise_left_shift`](math.md#bitwise_left_shift) | scalar | `bigint, integer` | `bigint` |
| [`bitwise_left_shift`](math.md#bitwise_left_shift) | scalar | `integer, integer` | `integer` |
| [`bitwise_left_shift`](math.md#bitwise_left_shift) | scalar | `smallint, integer` | `smallint` |
| [`bitwise_left_shift`](math.md#bitwise_left_shift) | scalar | `tinyint, integer` | `tinyint` |
| [`bitwise_not`](math.md#bitwise_not) | scalar | `bigint` | `bigint` |
| [`bitwise_or`](math.md#bitwise_or) | scalar | `bigint, bigint` | `bigint` |
| [`bitwise_or_agg`](aggregate.md#bitwise_or_agg) | aggregate | `bigint` | `bigint` |
| [`bitwise_right_shift`](math.md#bitwise_right_shift) | scalar | `bigint, integer` | `bigint` |
| [`bitwise_right_shift`](math.md#bitwise_right_shift) | scalar | `integer, integer` | `integer` |
| [`bitwise_right_shift`](math.md#bitwise_right_shift) | scalar | `smallint, integer` | `smallint` |
| [`bitwise_right_shift`](math.md#bitwise_right_shift) | scalar | `tinyint, integer` | `tinyint` |
| [`bitwise_right_shift_arithmetic`](math.md#bitwise_right_shift_arithmetic) | scalar | `bigint, integer` | `bigint` |
| [`bitwise_right_shift_arithmetic`](math.md#bitwise_right_shift_arithmetic) | scalar | `integer, integer` | `integer` |
| [`bitwise_right_shift_arithmetic`](math.md#bitwise_right_shift_arithmetic) | scalar | `smallint, integer` | `smallint` |
| [`bitwise_right_shift_arithmetic`](math.md#bitwise_right_shift_arithmetic) | scalar | `tinyint, integer` | `tinyint` |
| [`bitwise_xor`](math.md#bitwise_xor) | scalar | `bigint, bigint` | `bigint` |
| [`bitwise_xor_agg`](aggregate.md#bitwise_xor_agg) | aggregate | `bigint` | `bigint` |
| [`bool_and`](aggregate.md#bool_and) | aggregate | `boolean` | `boolean` |
| [`bool_or`](aggregate.md#bool_or) | aggregate | `boolean` | `boolean` |

## C

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`cardinality`](collections.md#cardinality) | scalar | `HyperLogLog` | `bigint` |
| [`cardinality`](collections.md#cardinality) | scalar | `array(T)` | `bigint` |
| [`cardinality`](collections.md#cardinality) | scalar | `map(K,V)` | `bigint` |
| [`cardinality`](collections.md#cardinality) | scalar | `setdigest` | `bigint` |
| [`cbrt`](math.md#cbrt) | scalar | `double` | `double` |
| [`ceil`](math.md#ceil) | scalar | `bigint` | `bigint` |
| [`ceil`](math.md#ceil) | scalar | `decimal(p,s)` | `decimal(rp,0)` |
| [`ceil`](math.md#ceil) | scalar | `double` | `double` |
| [`ceil`](math.md#ceil) | scalar | `integer` | `integer` |
| [`ceil`](math.md#ceil) | scalar | `real` | `real` |
| [`ceil`](math.md#ceil) | scalar | `smallint` | `smallint` |
| [`ceil`](math.md#ceil) | scalar | `tinyint` | `tinyint` |
| [`ceiling`](math.md#ceiling) | scalar | `bigint` | `bigint` |
| [`ceiling`](math.md#ceiling) | scalar | `decimal(p,s)` | `decimal(rp,0)` |
| [`ceiling`](math.md#ceiling) | scalar | `double` | `double` |
| [`ceiling`](math.md#ceiling) | scalar | `integer` | `integer` |
| [`ceiling`](math.md#ceiling) | scalar | `real` | `real` |
| [`ceiling`](math.md#ceiling) | scalar | `smallint` | `smallint` |
| [`ceiling`](math.md#ceiling) | scalar | `tinyint` | `tinyint` |
| [`checksum`](aggregate.md#checksum) | aggregate | `T` | `varbinary` |
| [`chr`](strings.md#chr) | scalar | `bigint` | `varchar(1)` |
| [`coalesce`](../sql-language/predicates.md#coalesce) | scalar | `T...` | `T` |
| [`codepoint`](strings.md#codepoint) | scalar | `varchar(1)` | `integer` |
| [`color`](scalar.md#color) | scalar | `double, color, color` | `color` |
| [`color`](scalar.md#color) | scalar | `double, double, double, color, color` | `color` |
| [`color`](scalar.md#color) | scalar | `varchar(x)` | `color` |
| [`combinations`](collections.md#combinations) | scalar | `array(T), integer` | `array(array(T))` |
| [`concat`](collections.md#concat-数组) | scalar | `T, array(T)` | `array(T)` |
| [`concat`](collections.md#concat-数组) | scalar | `array(T), T` | `array(T)` |
| [`concat`](collections.md#concat-数组) | scalar | `array(T), array(T)...` | `array(T)` |
| [`concat`](strings.md#concat-文本) | scalar | `char(x), char(y)` | `char(x+y)` |
| [`concat`](binary.md#concat-字节) | scalar | `varbinary, varbinary, varbinary...` | `varbinary` |
| [`concat`](strings.md#concat-文本) | scalar | `varchar, varchar, varchar...` | `varchar` |
| [`concat_ws`](strings.md#concat_ws) | scalar | `varchar, array(varchar)` | `varchar` |
| [`concat_ws`](strings.md#concat_ws) | scalar | `varchar, varchar, varchar...` | `varchar` |
| [`contains`](collections.md#contains) | scalar | `array(T), T` | `boolean` |
| [`contains`](collections.md#contains) | scalar | `varchar, ipaddress` | `boolean` |
| [`contains_sequence`](collections.md#contains_sequence) | scalar | `array(T), array(T)` | `boolean` |
| [`corr`](statistics.md#corr) | aggregate | `double, double` | `double` |
| [`corr`](statistics.md#corr) | aggregate | `real, real` | `real` |
| [`cos`](math.md#cos) | scalar | `double` | `double` |
| [`cosine_distance`](collections.md#cosine_distance) | scalar | `array(double), array(double)` | `double` |
| [`cosine_distance`](collections.md#cosine_distance) | scalar | `map(varchar,double), map(varchar,double)` | `double` |
| [`cosine_similarity`](collections.md#cosine_similarity) | scalar | `array(double), array(double)` | `double` |
| [`count`](aggregate.md#count) | aggregate | — | `bigint` |
| [`count`](aggregate.md#count) | aggregate | `T` | `bigint` |
| [`count_if`](aggregate.md#count_if) | aggregate | `boolean` | `bigint` |
| [`covar_pop`](statistics.md#covar_pop) | aggregate | `double, double` | `double` |
| [`covar_pop`](statistics.md#covar_pop) | aggregate | `real, real` | `real` |
| [`covar_samp`](statistics.md#covar_samp) | aggregate | `double, double` | `double` |
| [`covar_samp`](statistics.md#covar_samp) | aggregate | `real, real` | `real` |
| [`crc32`](binary.md#crc32) | scalar | `varbinary` | `bigint` |
| [`cume_dist`](window.md#cume_dist) | window | — | `double` |
| [`current_date`](datetime.md#current_date) | scalar | — | `date` |
| [`current_groups`](scalar.md#current_groups) | scalar | — | `array(varchar)` |
| [`current_timezone`](datetime.md#current_timezone) | scalar | — | `varchar` |

## D

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`date`](datetime.md#date) | scalar | `timestamp(p)` | `date` |
| [`date`](datetime.md#date) | scalar | `timestamp(p) with time zone` | `date` |
| [`date`](datetime.md#date) | scalar | `varchar(x)` | `date` |
| [`date_add`](datetime.md#date_add) | scalar | `varchar(x), bigint, date` | `date` |
| [`date_add`](datetime.md#date_add) | scalar | `varchar(x), bigint, time(p)` | `time(p)` |
| [`date_add`](datetime.md#date_add) | scalar | `varchar(x), bigint, time(p) with time zone` | `time(p) with time zone` |
| [`date_add`](datetime.md#date_add) | scalar | `varchar(x), bigint, timestamp(p)` | `timestamp(p)` |
| [`date_add`](datetime.md#date_add) | scalar | `varchar(x), bigint, timestamp(p) with time zone` | `timestamp(p) with time zone` |
| [`date_diff`](datetime.md#date_diff) | scalar | `varchar(x), date, date` | `bigint` |
| [`date_diff`](datetime.md#date_diff) | scalar | `varchar(x), time(p) with time zone, time(p) with time zone` | `bigint` |
| [`date_diff`](datetime.md#date_diff) | scalar | `varchar(x), time(p), time(p)` | `bigint` |
| [`date_diff`](datetime.md#date_diff) | scalar | `varchar(x), timestamp(p) with time zone, timestamp(p) with time zone` | `bigint` |
| [`date_diff`](datetime.md#date_diff) | scalar | `varchar(x), timestamp(p), timestamp(p)` | `bigint` |
| [`date_format`](datetime.md#date_format) | scalar | `timestamp(p) with time zone, varchar(x)` | `varchar` |
| [`date_format`](datetime.md#date_format) | scalar | `timestamp(p), varchar(x)` | `varchar` |
| [`date_parse`](datetime.md#date_parse) | scalar | `varchar(x), varchar(y)` | `timestamp(3)` |
| [`date_trunc`](datetime.md#date_trunc) | scalar | `varchar(x), date` | `date` |
| [`date_trunc`](datetime.md#date_trunc) | scalar | `varchar(x), time(p)` | `time(p)` |
| [`date_trunc`](datetime.md#date_trunc) | scalar | `varchar(x), time(p) with time zone` | `time(p) with time zone` |
| [`date_trunc`](datetime.md#date_trunc) | scalar | `varchar(x), timestamp(p)` | `timestamp(p)` |
| [`date_trunc`](datetime.md#date_trunc) | scalar | `varchar(x), timestamp(p) with time zone` | `timestamp(p) with time zone` |
| [`day`](datetime.md#day) | scalar | `date` | `bigint` |
| [`day`](datetime.md#day) | scalar | `interval day to second` | `bigint` |
| [`day`](datetime.md#day) | scalar | `timestamp(p)` | `bigint` |
| [`day`](datetime.md#day) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`day_of_month`](datetime.md#day_of_month) | scalar | `date` | `bigint` |
| [`day_of_month`](datetime.md#day_of_month) | scalar | `interval day to second` | `bigint` |
| [`day_of_month`](datetime.md#day_of_month) | scalar | `timestamp(p)` | `bigint` |
| [`day_of_month`](datetime.md#day_of_month) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`day_of_week`](datetime.md#day_of_week) | scalar | `date` | `bigint` |
| [`day_of_week`](datetime.md#day_of_week) | scalar | `timestamp(p)` | `bigint` |
| [`day_of_week`](datetime.md#day_of_week) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`day_of_year`](datetime.md#day_of_year) | scalar | `date` | `bigint` |
| [`day_of_year`](datetime.md#day_of_year) | scalar | `timestamp(p)` | `bigint` |
| [`day_of_year`](datetime.md#day_of_year) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`degrees`](math.md#degrees) | scalar | `double` | `double` |
| [`dense_rank`](window.md#dense_rank) | window | — | `bigint` |
| [`dot_product`](collections.md#dot_product) | scalar | `array(double), array(double)` | `double` |
| [`dow`](datetime.md#dow) | scalar | `date` | `bigint` |
| [`dow`](datetime.md#dow) | scalar | `timestamp(p)` | `bigint` |
| [`dow`](datetime.md#dow) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`doy`](datetime.md#doy) | scalar | `date` | `bigint` |
| [`doy`](datetime.md#doy) | scalar | `timestamp(p)` | `bigint` |
| [`doy`](datetime.md#doy) | scalar | `timestamp(p) with time zone` | `bigint` |

## E

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`e`](math.md#e) | scalar | — | `double` |
| [`element_at`](collections.md#element_at) | scalar | `array(T), bigint` | `T` |
| [`element_at`](collections.md#element_at) | scalar | `map(K,V), K` | `V` |
| [`element_at`](collections.md#element_at) | scalar | `map(unknown,V), any` | `V` |
| [`empty_approx_set`](statistics.md#empty_approx_set) | scalar | — | `HyperLogLog` |
| [`ends_with`](strings.md#ends_with) | scalar | `varchar(x), varchar(y)` | `boolean` |
| [`euclidean_distance`](collections.md#euclidean_distance) | scalar | `array(double), array(double)` | `double` |
| [`every`](aggregate.md#every) | aggregate | `boolean` | `boolean` |
| [`exp`](math.md#exp) | scalar | `double` | `double` |

## F

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`filter`](collections.md#filter) | scalar | `array(T), function(T,boolean)` | `array(T)` |
| [`first_value`](window.md#first_value) | window | `T` | `T` |
| [`flatten`](collections.md#flatten) | scalar | `array(array(T))` | `array(T)` |
| [`floor`](math.md#floor) | scalar | `bigint` | `bigint` |
| [`floor`](math.md#floor) | scalar | `decimal(p,s)` | `decimal(rp,0)` |
| [`floor`](math.md#floor) | scalar | `double` | `double` |
| [`floor`](math.md#floor) | scalar | `integer` | `integer` |
| [`floor`](math.md#floor) | scalar | `real` | `real` |
| [`floor`](math.md#floor) | scalar | `smallint` | `smallint` |
| [`floor`](math.md#floor) | scalar | `tinyint` | `tinyint` |
| [`format_datetime`](datetime.md#format_datetime) | scalar | `timestamp(p) with time zone, varchar(x)` | `varchar` |
| [`format_datetime`](datetime.md#format_datetime) | scalar | `timestamp(p), varchar(x)` | `varchar` |
| [`format_number`](math.md#format_number) | scalar | `bigint` | `varchar` |
| [`format_number`](math.md#format_number) | scalar | `double` | `varchar` |
| [`from_base`](math.md#from_base) | scalar | `varchar(x), bigint` | `bigint` |
| [`from_base32`](binary.md#from_base32) | scalar | `varbinary` | `varbinary` |
| [`from_base32`](binary.md#from_base32) | scalar | `varchar(x)` | `varbinary` |
| [`from_base64`](binary.md#from_base64) | scalar | `varbinary` | `varbinary` |
| [`from_base64`](binary.md#from_base64) | scalar | `varchar(x)` | `varbinary` |
| [`from_base64url`](binary.md#from_base64url) | scalar | `varbinary` | `varbinary` |
| [`from_base64url`](binary.md#from_base64url) | scalar | `varchar(x)` | `varbinary` |
| [`from_big_endian_32`](binary.md#from_big_endian_32) | scalar | `varbinary` | `integer` |
| [`from_big_endian_64`](binary.md#from_big_endian_64) | scalar | `varbinary` | `bigint` |
| [`from_hex`](binary.md#from_hex) | scalar | `varbinary` | `varbinary` |
| [`from_hex`](binary.md#from_hex) | scalar | `varchar(x)` | `varbinary` |
| [`from_ieee754_32`](binary.md#from_ieee754_32) | scalar | `varbinary` | `real` |
| [`from_ieee754_64`](binary.md#from_ieee754_64) | scalar | `varbinary` | `double` |
| [`from_iso8601_date`](datetime.md#from_iso8601_date) | scalar | `varchar(x)` | `date` |
| [`from_iso8601_timestamp`](datetime.md#from_iso8601_timestamp) | scalar | `varchar(x)` | `timestamp(3) with time zone` |
| [`from_iso8601_timestamp_nanos`](datetime.md#from_iso8601_timestamp_nanos) | scalar | `varchar(x)` | `timestamp(9) with time zone` |
| [`from_unixtime`](datetime.md#from_unixtime) | scalar | `double` | `timestamp(3) with time zone` |
| [`from_unixtime`](datetime.md#from_unixtime) | scalar | `double, bigint, bigint` | `timestamp(3) with time zone` |
| [`from_unixtime`](datetime.md#from_unixtime) | scalar | `double, varchar(x)` | `timestamp(3) with time zone` |
| [`from_unixtime_nanos`](datetime.md#from_unixtime_nanos) | scalar | `bigint` | `timestamp(9) with time zone` |
| [`from_unixtime_nanos`](datetime.md#from_unixtime_nanos) | scalar | `decimal(p,s)` | `timestamp(9) with time zone` |
| [`from_utf8`](binary.md#from_utf8) | scalar | `varbinary` | `varchar` |
| [`from_utf8`](binary.md#from_utf8) | scalar | `varbinary, bigint` | `varchar` |
| [`from_utf8`](binary.md#from_utf8) | scalar | `varbinary, varchar(x)` | `varchar` |

## G

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`geometric_mean`](statistics.md#geometric_mean) | aggregate | `bigint` | `double` |
| [`geometric_mean`](statistics.md#geometric_mean) | aggregate | `double` | `double` |
| [`geometric_mean`](statistics.md#geometric_mean) | aggregate | `real` | `real` |
| [`greatest`](../sql-language/predicates.md#greatest) | scalar | `T...` | `T` |

## H

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`hamming_distance`](strings.md#hamming_distance) | scalar | `varchar(x), varchar(y)` | `bigint` |
| [`hash_counts`](statistics.md#hash_counts) | scalar | `setdigest` | `map(bigint,smallint)` |
| [`histogram`](aggregate.md#histogram) | aggregate | `T` | `map(T,bigint)` |
| [`hmac_md5`](binary.md#hmac_md5) | scalar | `varbinary, varbinary` | `varbinary` |
| [`hmac_sha1`](binary.md#hmac_sha1) | scalar | `varbinary, varbinary` | `varbinary` |
| [`hmac_sha256`](binary.md#hmac_sha256) | scalar | `varbinary, varbinary` | `varbinary` |
| [`hmac_sha512`](binary.md#hmac_sha512) | scalar | `varbinary, varbinary` | `varbinary` |
| [`hour`](datetime.md#hour) | scalar | `interval day to second` | `bigint` |
| [`hour`](datetime.md#hour) | scalar | `time(p)` | `bigint` |
| [`hour`](datetime.md#hour) | scalar | `time(p) with time zone` | `bigint` |
| [`hour`](datetime.md#hour) | scalar | `timestamp(p)` | `bigint` |
| [`hour`](datetime.md#hour) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`human_readable_seconds`](datetime.md#human_readable_seconds) | scalar | `double` | `varchar` |

## I

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`if`](../sql-language/predicates.md#if) | scalar | `boolean, T, T` | `T` |
| [`infinity`](math.md#infinity) | scalar | — | `double` |
| [`intersection_cardinality`](statistics.md#intersection_cardinality) | scalar | `setdigest, setdigest` | `bigint` |
| [`inverse_beta_cdf`](math.md#inverse_beta_cdf) | scalar | `double, double, double` | `double` |
| [`inverse_normal_cdf`](math.md#inverse_normal_cdf) | scalar | `double, double, double` | `double` |
| [`is_finite`](math.md#is_finite) | scalar | `double` | `boolean` |
| [`is_finite`](math.md#is_finite) | scalar | `number` | `boolean` |
| [`is_finite`](math.md#is_finite) | scalar | `real` | `boolean` |
| [`is_infinite`](math.md#is_infinite) | scalar | `double` | `boolean` |
| [`is_infinite`](math.md#is_infinite) | scalar | `number` | `boolean` |
| [`is_json_scalar`](json.md#is_json_scalar) | scalar | `json` | `boolean` |
| [`is_json_scalar`](json.md#is_json_scalar) | scalar | `varchar(x)` | `boolean` |
| [`is_nan`](math.md#is_nan) | scalar | `double` | `boolean` |
| [`is_nan`](math.md#is_nan) | scalar | `number` | `boolean` |
| [`is_nan`](math.md#is_nan) | scalar | `real` | `boolean` |

## J

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`jaccard_index`](statistics.md#jaccard_index) | scalar | `setdigest, setdigest` | `double` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `json, bigint` | `boolean` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `json, boolean` | `boolean` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `json, double` | `boolean` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `json, varchar(x)` | `boolean` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `varchar(x), bigint` | `boolean` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `varchar(x), boolean` | `boolean` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `varchar(x), double` | `boolean` |
| [`json_array_contains`](json.md#json_array_contains) | scalar | `varchar(x), varchar(y)` | `boolean` |
| [`json_array_get`](json.md#json_array_get) | scalar | `json, bigint` | `json` |
| [`json_array_get`](json.md#json_array_get) | scalar | `varchar(x), bigint` | `json` |
| [`json_array_length`](json.md#json_array_length) | scalar | `json` | `bigint` |
| [`json_array_length`](json.md#json_array_length) | scalar | `varchar(x)` | `bigint` |
| [`json_extract`](json.md#json_extract) | scalar | `json, jsonpath` | `json` |
| [`json_extract`](json.md#json_extract) | scalar | `varchar(x), jsonpath` | `json` |
| [`json_extract_scalar`](json.md#json_extract_scalar) | scalar | `json, jsonpath` | `varchar` |
| [`json_extract_scalar`](json.md#json_extract_scalar) | scalar | `varchar(x), jsonpath` | `varchar(x)` |
| [`json_format`](json.md#json_format) | scalar | `json` | `varchar` |
| [`json_parse`](json.md#json_parse) | scalar | `varchar(x)` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `bigint` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `boolean` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `char(x)` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `date` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `decimal(p,s)` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `double` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `integer` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `number` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `real` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `smallint` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `time(p)` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `time(p) with time zone` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `timestamp(p)` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `timestamp(p) with time zone` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `tinyint` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `unknown` | `json` |
| [`json_scalar`](json.md#json_scalar) | scalar | `varchar(x)` | `json` |
| [`json_size`](json.md#json_size) | scalar | `json, jsonpath` | `bigint` |
| [`json_size`](json.md#json_size) | scalar | `varchar(x), jsonpath` | `bigint` |

## K

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`kurtosis`](statistics.md#kurtosis) | aggregate | `bigint` | `double` |
| [`kurtosis`](statistics.md#kurtosis) | aggregate | `double` | `double` |

## L

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`lag`](window.md#lag) | window | `T` | `T` |
| [`lag`](window.md#lag) | window | `T, bigint` | `T` |
| [`lag`](window.md#lag) | window | `T, bigint, D` | `T` |
| [`last_day_of_month`](datetime.md#last_day_of_month) | scalar | `date` | `date` |
| [`last_day_of_month`](datetime.md#last_day_of_month) | scalar | `timestamp(p)` | `date` |
| [`last_day_of_month`](datetime.md#last_day_of_month) | scalar | `timestamp(p) with time zone` | `date` |
| [`last_value`](window.md#last_value) | window | `T` | `T` |
| [`lead`](window.md#lead) | window | `T` | `T` |
| [`lead`](window.md#lead) | window | `T, bigint` | `T` |
| [`lead`](window.md#lead) | window | `T, bigint, D` | `T` |
| [`least`](../sql-language/predicates.md#least) | scalar | `T...` | `T` |
| [`length`](strings.md#length-文本) | scalar | `char(x)` | `bigint` |
| [`length`](binary.md#length-字节) | scalar | `varbinary` | `bigint` |
| [`length`](strings.md#length-文本) | scalar | `varchar(x)` | `bigint` |
| [`levenshtein_distance`](strings.md#levenshtein_distance) | scalar | `varchar(x), varchar(y)` | `bigint` |
| [`listagg`](aggregate.md#listagg) | aggregate | `varchar, varchar, boolean, varchar, boolean` | `varchar` |
| [`ln`](math.md#ln) | scalar | `double` | `double` |
| [`log`](math.md#log) | scalar | `double, double` | `double` |
| [`log10`](math.md#log10) | scalar | `double` | `double` |
| [`log2`](math.md#log2) | scalar | `double` | `double` |
| [`lower`](strings.md#lower) | scalar | `char(x)` | `char(x)` |
| [`lower`](strings.md#lower) | scalar | `varchar(x)` | `varchar(x)` |
| [`lpad`](strings.md#lpad-文本) | scalar | `char(x), bigint, varchar(y)` | `varchar` |
| [`lpad`](binary.md#lpad-字节) | scalar | `varbinary, bigint, varbinary` | `varbinary` |
| [`lpad`](strings.md#lpad-文本) | scalar | `varchar(x), bigint, varchar(y)` | `varchar` |
| [`ltrim`](strings.md#ltrim) | scalar | `char(x)` | `varchar(x)` |
| [`ltrim`](strings.md#ltrim) | scalar | `char(x), char(y)` | `varchar(x)` |
| [`ltrim`](strings.md#ltrim) | scalar | `char(x), varchar(y)` | `varchar(x)` |
| [`ltrim`](strings.md#ltrim) | scalar | `varchar(x)` | `varchar(x)` |
| [`ltrim`](strings.md#ltrim) | scalar | `varchar(x), char(y)` | `varchar(x)` |
| [`ltrim`](strings.md#ltrim) | scalar | `varchar(x), varchar(y)` | `varchar(x)` |
| [`luhn_check`](strings.md#luhn_check) | scalar | `varchar` | `boolean` |

## M

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`make_set_digest`](statistics.md#make_set_digest) | aggregate | `T` | `setdigest` |
| [`map`](collections.md#map) | scalar | — | `map(unknown,unknown)` |
| [`map`](collections.md#map) | scalar | `array(K), array(V)` | `map(K,V)` |
| [`map_agg`](aggregate.md#map_agg) | aggregate | `K, V` | `map(K,V)` |
| [`map_concat`](collections.md#map_concat) | scalar | `map(K,V), map(K,V), map(K,V)...` | `map(K,V)` |
| [`map_entries`](collections.md#map_entries) | scalar | `map(K,V)` | `array(row(K,V))` |
| [`map_filter`](collections.md#map_filter) | scalar | `map(K,V), function(K,V,boolean)` | `map(K,V)` |
| [`map_from_entries`](collections.md#map_from_entries) | scalar | `array(row(K,V))` | `map(K,V)` |
| [`map_keys`](collections.md#map_keys) | scalar | `map(K,V)` | `array(K)` |
| [`map_union`](aggregate.md#map_union) | aggregate | `map(K,V)` | `map(K,V)` |
| [`map_values`](collections.md#map_values) | scalar | `map(K,V)` | `array(V)` |
| [`map_zip_with`](collections.md#map_zip_with) | scalar | `map(K,V1), map(K,V2), function(K,V1,V2,V3)` | `map(K,V3)` |
| [`max`](aggregate.md#max) | aggregate | `T` | `T` |
| [`max`](aggregate.md#max) | aggregate | `T, bigint` | `array(T)` |
| [`max_by`](aggregate.md#max_by) | aggregate | `V, K` | `V` |
| [`md5`](binary.md#md5) | scalar | `varbinary` | `varbinary` |
| [`merge`](statistics.md#merge) | aggregate | `HyperLogLog` | `HyperLogLog` |
| [`merge`](statistics.md#merge) | aggregate | `qdigest(V)` | `qdigest(V)` |
| [`merge`](statistics.md#merge) | aggregate | `tdigest` | `tdigest` |
| [`merge_set_digest`](statistics.md#merge_set_digest) | aggregate | `setdigest` | `setdigest` |
| [`millisecond`](datetime.md#millisecond) | scalar | `interval day to second` | `bigint` |
| [`millisecond`](datetime.md#millisecond) | scalar | `time(p)` | `bigint` |
| [`millisecond`](datetime.md#millisecond) | scalar | `time(p) with time zone` | `bigint` |
| [`millisecond`](datetime.md#millisecond) | scalar | `timestamp(p)` | `bigint` |
| [`millisecond`](datetime.md#millisecond) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`min`](aggregate.md#min) | aggregate | `T` | `T` |
| [`min`](aggregate.md#min) | aggregate | `T, bigint` | `array(T)` |
| [`min_by`](aggregate.md#min_by) | aggregate | `V, K` | `V` |
| [`minute`](datetime.md#minute) | scalar | `interval day to second` | `bigint` |
| [`minute`](datetime.md#minute) | scalar | `time(p)` | `bigint` |
| [`minute`](datetime.md#minute) | scalar | `time(p) with time zone` | `bigint` |
| [`minute`](datetime.md#minute) | scalar | `timestamp(p)` | `bigint` |
| [`minute`](datetime.md#minute) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`mod`](math.md#mod) | scalar | `bigint,bigint` | `bigint` |
| [`mod`](math.md#mod) | scalar | `decimal(p1,s1),decimal(p2,s2)` | `decimal(result_precision,result_scale)` |
| [`mod`](math.md#mod) | scalar | `double,double` | `double` |
| [`mod`](math.md#mod) | scalar | `integer,integer` | `integer` |
| [`mod`](math.md#mod) | scalar | `real,real` | `real` |
| [`mod`](math.md#mod) | scalar | `smallint,smallint` | `smallint` |
| [`mod`](math.md#mod) | scalar | `tinyint,tinyint` | `tinyint` |
| [`month`](datetime.md#month) | scalar | `date` | `bigint` |
| [`month`](datetime.md#month) | scalar | `interval year to month` | `bigint` |
| [`month`](datetime.md#month) | scalar | `timestamp(p)` | `bigint` |
| [`month`](datetime.md#month) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`multimap_agg`](aggregate.md#multimap_agg) | aggregate | `K, V` | `map(K,array(V))` |
| [`multimap_from_entries`](collections.md#multimap_from_entries) | scalar | `array(row(K,V))` | `map(K,array(V))` |
| [`murmur3`](binary.md#murmur3) | scalar | `varbinary` | `varbinary` |

## N

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`nan`](math.md#nan) | scalar | — | `double` |
| [`ngrams`](collections.md#ngrams) | scalar | `array(T), integer` | `array(array(T))` |
| [`none_match`](collections.md#none_match) | scalar | `array(T), function(T,boolean)` | `boolean` |
| [`normal_cdf`](math.md#normal_cdf) | scalar | `double, double, double` | `double` |
| [`normalize`](strings.md#normalize) | scalar | `varchar(x), varchar(y)` | `varchar` |
| [`now`](datetime.md#now) | scalar | — | `timestamp(3) with time zone` |
| [`nth_value`](window.md#nth_value) | window | `T, bigint` | `T` |
| [`ntile`](window.md#ntile) | window | `bigint` | `bigint` |
| [`nullif`](../sql-language/predicates.md#nullif) | scalar | `T, T` | `T` |
| [`numeric_histogram`](statistics.md#numeric_histogram) | aggregate | `bigint, double` | `map(double, double)` |
| [`numeric_histogram`](statistics.md#numeric_histogram) | aggregate | `bigint, double, double` | `map(double, double)` |
| [`numeric_histogram`](statistics.md#numeric_histogram) | aggregate | `bigint, real` | `map(real, real)` |
| [`numeric_histogram`](statistics.md#numeric_histogram) | aggregate | `bigint, real, double` | `map(real, real)` |

## P

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`parse_data_size`](scalar.md#parse_data_size) | scalar | `varchar(x)` | `decimal(38,0)` |
| [`parse_datetime`](datetime.md#parse_datetime) | scalar | `varchar(x), varchar(y)` | `timestamp(3) with time zone` |
| [`parse_duration`](datetime.md#parse_duration) | scalar | `varchar(x)` | `interval day(9) to second(6)` |
| [`parse_presto_data_size`](scalar.md#parse_presto_data_size) | scalar | `varchar(x)` | `decimal(38,0)` |
| [`percent_rank`](window.md#percent_rank) | window | — | `double` |
| [`pi`](math.md#pi) | scalar | — | `double` |
| [`pow`](math.md#pow) | scalar | `double, double` | `double` |
| [`power`](math.md#power) | scalar | `double, double` | `double` |

## Q

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `bigint` | `qdigest(bigint)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `bigint, bigint` | `qdigest(bigint)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `bigint, bigint, double` | `qdigest(bigint)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `double` | `qdigest(double)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `double, bigint` | `qdigest(double)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `double, bigint, double` | `qdigest(double)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `real` | `qdigest(real)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `real, bigint` | `qdigest(real)` |
| [`qdigest_agg`](statistics.md#qdigest_agg) | aggregate | `real, bigint, double` | `qdigest(real)` |
| [`quantile_at_value`](statistics.md#quantile_at_value) | scalar | `qdigest(bigint), bigint` | `double` |
| [`quantile_at_value`](statistics.md#quantile_at_value) | scalar | `qdigest(double), double` | `double` |
| [`quantile_at_value`](statistics.md#quantile_at_value) | scalar | `qdigest(real), real` | `double` |
| [`quarter`](datetime.md#quarter) | scalar | `date` | `bigint` |
| [`quarter`](datetime.md#quarter) | scalar | `timestamp(p)` | `bigint` |
| [`quarter`](datetime.md#quarter) | scalar | `timestamp(p) with time zone` | `bigint` |

## R

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`radians`](math.md#radians) | scalar | `double` | `double` |
| [`rand`](math.md#rand) | scalar | — | `double` |
| [`rand`](math.md#rand) | scalar | `bigint` | `bigint` |
| [`rand`](math.md#rand) | scalar | `integer` | `integer` |
| [`rand`](math.md#rand) | scalar | `smallint` | `smallint` |
| [`rand`](math.md#rand) | scalar | `tinyint` | `tinyint` |
| [`random`](math.md#random) | scalar | — | `double` |
| [`random`](math.md#random) | scalar | `bigint` | `bigint` |
| [`random`](math.md#random) | scalar | `integer` | `integer` |
| [`random`](math.md#random) | scalar | `smallint` | `smallint` |
| [`random`](math.md#random) | scalar | `tinyint` | `tinyint` |
| [`rank`](window.md#rank) | window | — | `bigint` |
| [`reduce`](collections.md#reduce) | scalar | `array(T), S, function(S,T,S), function(S,R)` | `R` |
| [`reduce_agg`](aggregate.md#reduce_agg) | aggregate | `T, S, function(S,T,S), function(S,S,S)` | `S` |
| [`regexp_count`](strings.md#regexp_count) | scalar | `varchar(x), varchar(p)` | `bigint` |
| [`regexp_extract`](strings.md#regexp_extract) | scalar | `varchar(x), varchar(p)` | `varchar(x)` |
| [`regexp_extract`](strings.md#regexp_extract) | scalar | `varchar(x), varchar(p), bigint` | `varchar(x)` |
| [`regexp_extract_all`](strings.md#regexp_extract_all) | scalar | `varchar(x), varchar(p)` | `array(varchar(x))` |
| [`regexp_extract_all`](strings.md#regexp_extract_all) | scalar | `varchar(x), varchar(p), bigint` | `array(varchar(x))` |
| [`regexp_like`](strings.md#regexp_like) | scalar | `varchar(x), joniregexp` | `boolean` |
| [`regexp_position`](strings.md#regexp_position) | scalar | `varchar(x), varchar(p)` | `integer` |
| [`regexp_position`](strings.md#regexp_position) | scalar | `varchar(x), varchar(p), integer` | `integer` |
| [`regexp_position`](strings.md#regexp_position) | scalar | `varchar(x), varchar(p), integer, integer` | `integer` |
| [`regexp_replace`](strings.md#regexp_replace) | scalar | `varchar(x), varchar(p)` | `varchar(x)` |
| [`regexp_replace`](strings.md#regexp_replace) | scalar | `varchar(x), varchar(p), varchar(y)` | `varchar(x+max(x*y/2,y)*(x+1))` |
| [`regexp_split`](strings.md#regexp_split) | scalar | `varchar(x), joniregexp` | `array(varchar(x))` |
| [`regr_intercept`](statistics.md#regr_intercept) | aggregate | `double, double` | `double` |
| [`regr_intercept`](statistics.md#regr_intercept) | aggregate | `real, real` | `real` |
| [`regr_slope`](statistics.md#regr_slope) | aggregate | `double, double` | `double` |
| [`regr_slope`](statistics.md#regr_slope) | aggregate | `real, real` | `real` |
| [`render`](scalar.md#render) | scalar | `bigint, color` | `varchar(35)` |
| [`render`](scalar.md#render) | scalar | `boolean` | `varchar(16)` |
| [`render`](scalar.md#render) | scalar | `double, color` | `varchar(41)` |
| [`render`](scalar.md#render) | scalar | `varchar(x), color` | `varchar(x+15)` |
| [`repeat`](collections.md#repeat) | scalar | `T, bigint` | `array(T)` |
| [`replace`](strings.md#replace) | scalar | `varchar(x), varchar(y)` | `varchar(x)` |
| [`replace`](strings.md#replace) | scalar | `varchar(x), varchar(y), varchar(z)` | `varchar(x+z*(x+1))` |
| [`reverse`](collections.md#reverse-数组) | scalar | `array(T)` | `array(T)` |
| [`reverse`](binary.md#reverse-字节) | scalar | `varbinary` | `varbinary` |
| [`reverse`](strings.md#reverse-文本) | scalar | `varchar(x)` | `varchar(x)` |
| [`rgb`](scalar.md#rgb) | scalar | `bigint, bigint, bigint` | `color` |
| [`round`](math.md#round) | scalar | `bigint` | `bigint` |
| [`round`](math.md#round) | scalar | `bigint, integer` | `bigint` |
| [`round`](math.md#round) | scalar | `decimal(p,s)` | `decimal(rp,0)` |
| [`round`](math.md#round) | scalar | `decimal(p,s), integer` | `decimal(rp,s)` |
| [`round`](math.md#round) | scalar | `double` | `double` |
| [`round`](math.md#round) | scalar | `double, integer` | `double` |
| [`round`](math.md#round) | scalar | `integer` | `integer` |
| [`round`](math.md#round) | scalar | `integer, integer` | `integer` |
| [`round`](math.md#round) | scalar | `real` | `real` |
| [`round`](math.md#round) | scalar | `real, integer` | `real` |
| [`round`](math.md#round) | scalar | `smallint` | `smallint` |
| [`round`](math.md#round) | scalar | `smallint, integer` | `smallint` |
| [`round`](math.md#round) | scalar | `tinyint` | `tinyint` |
| [`round`](math.md#round) | scalar | `tinyint, integer` | `tinyint` |
| [`row_number`](window.md#row_number) | window | — | `bigint` |
| [`rpad`](binary.md#rpad-字节) | scalar | `varbinary, bigint, varbinary` | `varbinary` |
| [`rpad`](strings.md#rpad-文本) | scalar | `varchar(x), bigint, varchar(y)` | `varchar` |
| [`rtrim`](strings.md#rtrim) | scalar | `char(x)` | `varchar(x)` |
| [`rtrim`](strings.md#rtrim) | scalar | `char(x), char(y)` | `varchar(x)` |
| [`rtrim`](strings.md#rtrim) | scalar | `char(x), varchar(y)` | `varchar(x)` |
| [`rtrim`](strings.md#rtrim) | scalar | `varchar(x)` | `varchar(x)` |
| [`rtrim`](strings.md#rtrim) | scalar | `varchar(x), char(y)` | `varchar(x)` |
| [`rtrim`](strings.md#rtrim) | scalar | `varchar(x), varchar(y)` | `varchar(x)` |

## S

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`second`](datetime.md#second) | scalar | `interval day to second` | `bigint` |
| [`second`](datetime.md#second) | scalar | `time(p)` | `bigint` |
| [`second`](datetime.md#second) | scalar | `time(p) with time zone` | `bigint` |
| [`second`](datetime.md#second) | scalar | `timestamp(p)` | `bigint` |
| [`second`](datetime.md#second) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`sequence`](collections.md#sequence) | scalar | `bigint, bigint` | `array(bigint)` |
| [`sequence`](collections.md#sequence) | scalar | `bigint, bigint, bigint` | `array(bigint)` |
| [`sequence`](collections.md#sequence) | scalar | `date, date` | `array(date)` |
| [`sequence`](collections.md#sequence) | scalar | `date, date, interval day(q) to second(r)` | `array(date)` |
| [`sequence`](collections.md#sequence) | scalar | `date, date, interval year(q) to month` | `array(date)` |
| [`sequence`](collections.md#sequence) | scalar | `timestamp(p), timestamp(p), interval day(q) to second(r)` | `array(timestamp(max(p,r)))` |
| [`sequence`](collections.md#sequence) | scalar | `timestamp(p), timestamp(p), interval year(q) to month` | `array(timestamp(p))` |
| [`sha1`](binary.md#sha1) | scalar | `varbinary` | `varbinary` |
| [`sha256`](binary.md#sha256) | scalar | `varbinary` | `varbinary` |
| [`sha512`](binary.md#sha512) | scalar | `varbinary` | `varbinary` |
| [`shuffle`](collections.md#shuffle) | scalar | `array(E)` | `array(E)` |
| [`sign`](math.md#sign) | scalar | `bigint` | `bigint` |
| [`sign`](math.md#sign) | scalar | `decimal(p,s)` | `decimal(1,0)` |
| [`sign`](math.md#sign) | scalar | `double` | `double` |
| [`sign`](math.md#sign) | scalar | `integer` | `integer` |
| [`sign`](math.md#sign) | scalar | `real` | `real` |
| [`sign`](math.md#sign) | scalar | `smallint` | `smallint` |
| [`sign`](math.md#sign) | scalar | `tinyint` | `tinyint` |
| [`sin`](math.md#sin) | scalar | `double` | `double` |
| [`skewness`](statistics.md#skewness) | aggregate | `bigint` | `double` |
| [`skewness`](statistics.md#skewness) | aggregate | `double` | `double` |
| [`sleep`](scalar.md#sleep) | scalar | `bigint` | `boolean` |
| [`slice`](collections.md#slice) | scalar | `array(T), bigint, bigint` | `array(T)` |
| [`soundex`](strings.md#soundex) | scalar | `varchar` | `varchar(4)` |
| [`split`](strings.md#split) | scalar | `varchar(x), varchar(y)` | `array(varchar(x))` |
| [`split`](strings.md#split) | scalar | `varchar(x), varchar(y), bigint` | `array(varchar(x))` |
| [`split_part`](strings.md#split_part) | scalar | `varchar(x), varchar(y), bigint` | `varchar(x)` |
| [`split_to_map`](strings.md#split_to_map) | scalar | `varchar, varchar, varchar` | `map(varchar,varchar)` |
| [`split_to_multimap`](strings.md#split_to_multimap) | scalar | `varchar, varchar, varchar` | `map(varchar,array(varchar))` |
| [`spooky_hash_v2_32`](binary.md#spooky_hash_v2_32) | scalar | `varbinary` | `varbinary` |
| [`spooky_hash_v2_64`](binary.md#spooky_hash_v2_64) | scalar | `varbinary` | `varbinary` |
| [`sqrt`](math.md#sqrt) | scalar | `double` | `double` |
| [`starts_with`](strings.md#starts_with) | scalar | `varchar(x), varchar(y)` | `boolean` |
| [`stddev`](statistics.md#stddev) | aggregate | `bigint` | `double` |
| [`stddev`](statistics.md#stddev) | aggregate | `double` | `double` |
| [`stddev_pop`](statistics.md#stddev_pop) | aggregate | `bigint` | `double` |
| [`stddev_pop`](statistics.md#stddev_pop) | aggregate | `double` | `double` |
| [`stddev_samp`](statistics.md#stddev_samp) | aggregate | `bigint` | `double` |
| [`stddev_samp`](statistics.md#stddev_samp) | aggregate | `double` | `double` |
| [`strpos`](strings.md#strpos) | scalar | `varchar(x), varchar(y)` | `bigint` |
| [`strpos`](strings.md#strpos) | scalar | `varchar(x), varchar(y), bigint` | `bigint` |
| [`substr`](strings.md#substr-文本) | scalar | `char(x), bigint` | `varchar(x)` |
| [`substr`](strings.md#substr-文本) | scalar | `char(x), bigint, bigint` | `varchar(x)` |
| [`substr`](binary.md#substr-字节) | scalar | `varbinary, bigint` | `varbinary` |
| [`substr`](binary.md#substr-字节) | scalar | `varbinary, bigint, bigint` | `varbinary` |
| [`substr`](strings.md#substr-文本) | scalar | `varchar(x), bigint` | `varchar(x)` |
| [`substr`](strings.md#substr-文本) | scalar | `varchar(x), bigint, bigint` | `varchar(x)` |
| [`substring`](strings.md#substring) | scalar | `char(x), bigint` | `varchar(x)` |
| [`substring`](strings.md#substring) | scalar | `char(x), bigint, bigint` | `varchar(x)` |
| [`substring`](strings.md#substring) | scalar | `varchar(x), bigint` | `varchar(x)` |
| [`substring`](strings.md#substring) | scalar | `varchar(x), bigint, bigint` | `varchar(x)` |
| [`sum`](aggregate.md#sum) | aggregate | `bigint` | `bigint` |
| [`sum`](aggregate.md#sum) | aggregate | `decimal(p,s)` | `decimal(38,s)` |
| [`sum`](aggregate.md#sum) | aggregate | `double` | `double` |
| [`sum`](aggregate.md#sum) | aggregate | `real` | `real` |

## T

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`t_cdf`](math.md#t_cdf) | scalar | `double, double` | `double` |
| [`t_pdf`](math.md#t_pdf) | scalar | `double, double` | `double` |
| [`tan`](math.md#tan) | scalar | `double` | `double` |
| [`tdigest_agg`](statistics.md#tdigest_agg) | aggregate | `double` | `tdigest` |
| [`tdigest_agg`](statistics.md#tdigest_agg) | aggregate | `double, double` | `tdigest` |
| [`timezone`](datetime.md#timezone) | scalar | `time(p) with time zone` | `varchar` |
| [`timezone`](datetime.md#timezone) | scalar | `timestamp(p) with time zone` | `varchar` |
| [`timezone_hour`](datetime.md#timezone_hour) | scalar | `time(p) with time zone` | `bigint` |
| [`timezone_hour`](datetime.md#timezone_hour) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`timezone_minute`](datetime.md#timezone_minute) | scalar | `time(p) with time zone` | `bigint` |
| [`timezone_minute`](datetime.md#timezone_minute) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`title_case`](strings.md#title_case) | scalar | `char(x)` | `char(x)` |
| [`title_case`](strings.md#title_case) | scalar | `varchar(x)` | `varchar(x)` |
| [`to_base`](math.md#to_base) | scalar | `bigint, bigint` | `varchar(64)` |
| [`to_base32`](binary.md#to_base32) | scalar | `varbinary` | `varchar` |
| [`to_base64`](binary.md#to_base64) | scalar | `varbinary` | `varchar` |
| [`to_base64url`](binary.md#to_base64url) | scalar | `varbinary` | `varchar` |
| [`to_big_endian_32`](binary.md#to_big_endian_32) | scalar | `integer` | `varbinary` |
| [`to_big_endian_64`](binary.md#to_big_endian_64) | scalar | `bigint` | `varbinary` |
| [`to_hex`](binary.md#to_hex) | scalar | `varbinary` | `varchar` |
| [`to_ieee754_32`](binary.md#to_ieee754_32) | scalar | `real` | `varbinary` |
| [`to_ieee754_64`](binary.md#to_ieee754_64) | scalar | `double` | `varbinary` |
| [`to_iso8601`](datetime.md#to_iso8601) | scalar | `date` | `varchar(16)` |
| [`to_iso8601`](datetime.md#to_iso8601) | scalar | `timestamp(p)` | `varchar(n)` |
| [`to_iso8601`](datetime.md#to_iso8601) | scalar | `timestamp(p) with time zone` | `varchar(n)` |
| [`to_milliseconds`](datetime.md#to_milliseconds) | scalar | `interval day(q) to second(r)` | `bigint` |
| [`to_unixtime`](datetime.md#to_unixtime) | scalar | `timestamp(p) with time zone` | `double` |
| [`to_utf8`](binary.md#to_utf8) | scalar | `char(x)` | `varbinary` |
| [`to_utf8`](binary.md#to_utf8) | scalar | `varchar(x)` | `varbinary` |
| [`transform`](collections.md#transform) | scalar | `array(T), function(T,U)` | `array(U)` |
| [`transform_keys`](collections.md#transform_keys) | scalar | `map(K1,V), function(K1,V,K2)` | `map(K2,V)` |
| [`transform_values`](collections.md#transform_values) | scalar | `map(K,V1), function(K,V1,V2)` | `map(K,V2)` |
| [`translate`](strings.md#translate) | scalar | `varchar(x), varchar(y), varchar(z)` | `varchar` |
| [`trim`](strings.md#trim) | scalar | `char(x)` | `varchar(x)` |
| [`trim`](strings.md#trim) | scalar | `char(x), char(y)` | `varchar(x)` |
| [`trim`](strings.md#trim) | scalar | `char(x), varchar(y)` | `varchar(x)` |
| [`trim`](strings.md#trim) | scalar | `varchar(x)` | `varchar(x)` |
| [`trim`](strings.md#trim) | scalar | `varchar(x), char(y)` | `varchar(x)` |
| [`trim`](strings.md#trim) | scalar | `varchar(x), varchar(y)` | `varchar(x)` |
| [`trim_array`](collections.md#trim_array) | scalar | `array(E), bigint` | `array(E)` |
| [`truncate`](math.md#truncate) | scalar | `decimal(p,s)` | `decimal(rp,0)` |
| [`truncate`](math.md#truncate) | scalar | `decimal(p,s), integer` | `decimal(p,s)` |
| [`truncate`](math.md#truncate) | scalar | `double` | `double` |
| [`truncate`](math.md#truncate) | scalar | `real` | `real` |
| [`try`](../sql-language/predicates.md#try) | scalar | `T` | `T` |
| [`typeof`](scalar.md#typeof) | scalar | `any` | `varchar` |

## U

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`unnest`](collections.md#unnest) | table | `(array(T) or array(row(F...)) or map(K,V))...` | `relation((T or F... or (K,V))...)` |
| [`upper`](strings.md#upper) | scalar | `char(x)` | `char(x)` |
| [`upper`](strings.md#upper) | scalar | `varchar(x)` | `varchar(x)` |
| [`url_decode`](strings.md#url_decode) | scalar | `varchar(x)` | `varchar(x)` |
| [`url_encode`](strings.md#url_encode) | scalar | `varchar(x)` | `varchar(x*12)` |
| [`url_extract_fragment`](strings.md#url_extract_fragment) | scalar | `varchar(x)` | `varchar(x)` |
| [`url_extract_host`](strings.md#url_extract_host) | scalar | `varchar(x)` | `varchar(x)` |
| [`url_extract_parameter`](strings.md#url_extract_parameter) | scalar | `varchar(x), varchar(y)` | `varchar(x)` |
| [`url_extract_path`](strings.md#url_extract_path) | scalar | `varchar(x)` | `varchar(x)` |
| [`url_extract_port`](strings.md#url_extract_port) | scalar | `varchar(x)` | `bigint` |
| [`url_extract_protocol`](strings.md#url_extract_protocol) | scalar | `varchar(x)` | `varchar(x)` |
| [`url_extract_query`](strings.md#url_extract_query) | scalar | `varchar(x)` | `varchar(x)` |
| [`uuid`](scalar.md#uuid) | scalar | — | `uuid` |

## V

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`value_at_quantile`](statistics.md#value_at_quantile) | scalar | `qdigest(bigint), double` | `bigint` |
| [`value_at_quantile`](statistics.md#value_at_quantile) | scalar | `qdigest(double), double` | `double` |
| [`value_at_quantile`](statistics.md#value_at_quantile) | scalar | `qdigest(real), double` | `real` |
| [`value_at_quantile`](statistics.md#value_at_quantile) | scalar | `tdigest, double` | `double` |
| [`values_at_quantiles`](statistics.md#values_at_quantiles) | scalar | `qdigest(bigint), array(double)` | `array(bigint)` |
| [`values_at_quantiles`](statistics.md#values_at_quantiles) | scalar | `qdigest(double), array(double)` | `array(double)` |
| [`values_at_quantiles`](statistics.md#values_at_quantiles) | scalar | `qdigest(real), array(double)` | `array(real)` |
| [`values_at_quantiles`](statistics.md#values_at_quantiles) | scalar | `tdigest, array(double)` | `array(double)` |
| [`var_pop`](statistics.md#var_pop) | aggregate | `bigint` | `double` |
| [`var_pop`](statistics.md#var_pop) | aggregate | `double` | `double` |
| [`var_samp`](statistics.md#var_samp) | aggregate | `bigint` | `double` |
| [`var_samp`](statistics.md#var_samp) | aggregate | `double` | `double` |
| [`variance`](statistics.md#variance) | aggregate | `bigint` | `double` |
| [`variance`](statistics.md#variance) | aggregate | `double` | `double` |
| [`variant_is_null`](json.md#variant_is_null) | scalar | `variant` | `boolean` |

## W

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`week`](datetime.md#week) | scalar | `date` | `bigint` |
| [`week`](datetime.md#week) | scalar | `timestamp(p)` | `bigint` |
| [`week`](datetime.md#week) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`week_of_year`](datetime.md#week_of_year) | scalar | `date` | `bigint` |
| [`week_of_year`](datetime.md#week_of_year) | scalar | `timestamp(p)` | `bigint` |
| [`week_of_year`](datetime.md#week_of_year) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`width_bucket`](math.md#width_bucket) | scalar | `double, double, double, bigint` | `bigint` |
| [`wilson_interval_lower`](math.md#wilson_interval_lower) | scalar | `bigint, bigint, double` | `double` |
| [`wilson_interval_upper`](math.md#wilson_interval_upper) | scalar | `bigint, bigint, double` | `double` |
| [`with_timezone`](datetime.md#with_timezone) | scalar | `timestamp(p), varchar(x)` | `timestamp(p) with time zone` |

## X

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`xxhash64`](binary.md#xxhash64) | scalar | `varbinary` | `varbinary` |

## Y

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`year`](datetime.md#year) | scalar | `date` | `bigint` |
| [`year`](datetime.md#year) | scalar | `interval year to month` | `bigint` |
| [`year`](datetime.md#year) | scalar | `timestamp(p)` | `bigint` |
| [`year`](datetime.md#year) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`year_of_week`](datetime.md#year_of_week) | scalar | `date` | `bigint` |
| [`year_of_week`](datetime.md#year_of_week) | scalar | `timestamp(p)` | `bigint` |
| [`year_of_week`](datetime.md#year_of_week) | scalar | `timestamp(p) with time zone` | `bigint` |
| [`yow`](datetime.md#yow) | scalar | `date` | `bigint` |
| [`yow`](datetime.md#yow) | scalar | `timestamp(p)` | `bigint` |
| [`yow`](datetime.md#yow) | scalar | `timestamp(p) with time zone` | `bigint` |

## Z

| 名称 | 类别 | 参数类型 | 返回类型 |
|---|---|---|---|
| [`zip`](collections.md#zip) | scalar | `array(T1), array(T2)` | `array(row(T1,T2))` |
| [`zip`](collections.md#zip) | scalar | `array(T1), array(T2), array(T3)` | `array(row(T1,T2,T3))` |
| [`zip`](collections.md#zip) | scalar | `array(T1), array(T2), array(T3), array(T4)` | `array(row(T1,T2,T3,T4))` |
| [`zip`](collections.md#zip) | scalar | `array(T1), array(T2), array(T3), array(T4), array(T5)` | `array(row(T1,T2,T3,T4,T5))` |
| [`zip_with`](collections.md#zip_with) | scalar | `array(T), array(U), function(T,U,R)` | `array(R)` |
