# ORC 文件尾与流语料

本目录的 `.orc` 是固定输入。文件名以下省略后缀。测试读取仓库中的字节，无需 Python、外部服务或重新生成。原件用 PyArrow 23.0.1 的 ORC C++ 2.1.0 写出。独立的 [generate.py](generate.py) 在制样时按 [ORC v1](https://orc.apache.org/specification/ORCv1/) 解析和组装少量 protobuf 字段，用于 writer 无法直接生成的差异。脚本不依赖产品代码或 orc-rust。

[SHA256SUMS](SHA256SUMS) 记录每个文件的摘要。重新制样时使用 Python 3.14.2、PyArrow 23.0.1 和 zlib 1.2.12，在空目录运行下列命令，保留原件以核对变化。压缩结果依赖写者版本。预期值取自写入行和独立的字段、流字节，不能由被测 reader 回填。

```bash
# Run from this directory.
corpus=$PWD
out=$(mktemp -d)
(cd "$out" && python3 -B "$corpus/generate.py" && python3 -B "$corpus/stripes.py" && shasum -a 256 -c "$corpus/SHA256SUMS")
```

## 订单和范围

`orders`、`orders_zlib` 和 `large_tail` 的全文件顺序相同。PyArrow 读取原件得到以下各行。根 STRUCT 的编号是 0，直接子节点是 1、4、5。1 是 buyer，2 和 3 是 id、name。根序号 1 指向编号 4 的 LONG 字段 total，其属性 `iceberg.id` 的原始字符串为 `17`。5 是 order_id。

| 文件位置 | buyer.id | buyer.name | total | order_id |
|---|---|---|---|---|
| 0 | 11 | Alice | 1100 | 11 |
| 1 | 12 | Bob | 1200 | 12 |
| 2 | 13 | Carol | 1300 | 13 |
| 3 | 14 | Dan | 1400 | 14 |

区间采用文件绝对字节偏移，右端不含。表中列出从后记和 Footer 中提取的区间，最后一列同时包含后记和末尾长度字节。

| 文件 | 条带（索引、数据、条带尾字节数） | Metadata | Footer | 后记至文件末 |
|---|---|---|---|---|
| orders | [3,265)、[265,527)，各 (108,25,129) | [527,689) | [689,935) | [935,961) |
| large_tail | 与 orders 相同 | [527,689) | [689,66484) | [66484,66511) |
| orders_zlib | [3,258)，(130,49,76) | [258,323) | [323,507) | [507,532) |

- `orders` 的两个目录项各有两行。请求 [0,265) 应读出位置 0、1，金额 1100、1200。请求 [265,961) 应读出位置 2、3，金额 1300、1400。区间 [4,265) 不含条带起点。压缩原件仅有一个条带，共四行。
- `large_tail` 在 orders 的 Footer 中增加名为 pad、长度为 65536 的用户元数据值。文件大于整读阈值。末 16 KiB 为 [50127,66511)，缺口为 [527,50127)。
- `bad_zlib` 只把压缩原件偏移 326 处的 `e3` 改为 `07`，保留三字节块头和各区长度。第一个 DEFLATE 块的类型为保留值 3。按块头取出负载后，原始 DEFLATE 解压报告 `invalid block type`。

## 文件级差异

除特别注明外，变体修改后重新编码外层长度。损坏文件供打开时的错误分支使用。

| 样本 | 原始字段或定向变化 |
|---|---|
| empty、empty_nonzero、zero_bytes | 空表含 order_id，目录为空且总行数为 0。第二份只把总数改成 1。第三份是长度为 0 的对象 |
| zero_data | 合成的空根 STRUCT，有一行。唯一条带 [3,7)，索引和数据长度均为 0，仅有 4 字节条带尾 |
| rows_zero、rows_missing、footer_zero、footer_missing | 在 orders 首条带将行数或尾长改为 0 或移除对应字段 |
| extent_overflow、extent_outside、rows_overflow、rows_mismatch | 首条带起点取 u64 最大值或 527，另两份分别将首条带行数改为 u64 最大值、将文件总行数改为 5 |
| empty_struct、missing_buyer | PyArrow 写出的两行，order_id 为 11、12。前者实存 buyer 节点 1，种类 12，子节点 0 个。其 PRESENT 位流 [44,46) 为 `ff 80`，两行分别为 `{}` 和 NULL。后者没有 buyer |
| attributes | 从 orders 在节点 2 增加 `(iceberg.id,31)`，节点 4 依次有 `(iceberg.id,17)`、`(iceberg.id,18)`、缺值的 vendor、缺键的 tag |
| encrypted | orders 的 Footer 增加空 Encryption 消息，仅检验存在性，不含真实密文 |
| unknown_branch | orders 的 buyer 保留子列编号 2、3，但种类改为 99 |

## 布尔列和可选统计

`bool_none` 是 PyArrow 写出的一行 (true,11)。节点 1 为 flag，种类 0，节点 2 为 order_id，种类 4。后记显式写入压缩值 0。`bool_omitted` 删除此可选字段，按本线约定读取为 NONE。ORC C++ 2.1.0 会对这一变体报告 `Unknown compression type`。该项依据原始消息和约定判断。`unknown_compression` 保留显式未知值 99。`unknown_root` 与 `unknown_leaf` 分别将节点 0 或 1 的种类改为 99。`no_stats` 删除文件及条带统计，Metadata 长度为 0。

`bool_{file,stripe}_<变化>` 与同名的 `_zlib` 文件分别采用 NONE、ZLIB。file 改 Footer.statistics[1]，stripe 改 Metadata.stripe_stats[0].col_stats[1]。下表为所选级别的字段。另一层保留 writer 原值。非空行的原值为 (1,[1])，NULL 行的原值为 (0,[0])。两层的 true 对照使用相同字节。

| 变化 | 实存 flag | numberOfValues | bucketStatistics.count |
|---|---|---|---|
| absent | true | 1 | 无 bucketStatistics 消息 |
| empty | true | 1 | 存在消息，数组为空 |
| zero | NULL | 0 | 存在消息，数组为空 |
| true | true | 1 | [1] |
| no_count | true | 字段缺失 | 存在消息，数组为空 |

## 二进制和逐值标度

以下文件均按流手工组装，使用单个条带，只有位置 0 的一行，省略索引和可选统计。第一列为节点 1，第二列为 order_id，节点 2，其 DATA 为 `ff 16`，即有符号 RLEv1 的单值 11。下列十六进制和范围取自 StripeFooter 的物理顺序。二进制文件的第一列名为 payload。PyArrow 读出两份直接编码的字节 0x41 和两份 STRING 字典的 A。

| 样本 | 编码 | 节点 1 的流 | 节点 2 的 DATA |
|---|---|---|---|
| binary_direct | 0 | LENGTH [3,5) ff 01、DATA [5,6) 41 | [6,8) |
| binary_direct_v2 | 2 | LENGTH [3,6) 40 00 80、DATA [6,7) 41 | [7,9) |
| string_dictionary、binary_dictionary | 1 | DATA [3,5) ff 00、DICTIONARY_DATA [5,6) 41、LENGTH [6,8) ff 01 | [8,10) |
| string_dictionary_v2、binary_dictionary_v2 | 3 | DATA [3,6) 40 00 00、DICTIONARY_DATA [6,7) 41、LENGTH [7,10) 40 00 80 | [10,12) |

字典只有一个条目 A，长度 1，索引 0。每个字典对只改变节点 1 的类型，STRING 为 7，BINARY 为 8。BINARY 声明使用字典编码时应在解码前拒绝。

`decimal_<变化>` 的第一列 amount 均声明 DECIMAL(9,2)。DATA 采用有符号 ZigZag 变长整数，SECONDARY 采用单值有符号 RLEv1。非空值的 DATA 始于偏移 3，SECONDARY 紧随其后。PyArrow 读出 exact、up、down、negative、null 的预期值。非法值以原始分量判断。

| 变化 | DATA | SECONDARY | 原整数、标度 | 目标标度 2 的整数或失败原因 |
|---|---|---|---|---|
| exact | f6 01 | ff 04 | 123,2 | 123 |
| up | f6 01 | ff 02 | 123,1 | 1230 |
| down | 9c 13 | ff 06 | 1230,3 | 123 |
| remainder | a4 13 | ff 06 | 1234,3 | 除以 10 余 4 |
| negative | f5 01 | ff 04 | −123,2 | −123 |
| null | 空 | 空 | PRESENT 为 ff 00 | NULL |
| overflow | 18 个 80 后接 01 | ff 02 | 2 的 125 次方,1 | 乘 10 超出有符号 128 位范围 |
| precision | 80 a8 d6 b9 07 | ff 04 | 1000000000,2 | 超出 9 位声明 |

## 条带与流

[stripes.py](stripes.py) 按 ORC v1 的消息和编码手工组装以下文件。各区间均为原件中的半开字节区间，物理顺序和 RLE 输入直接决定期望值。

- `ranges` 长 2,098,835。单条带含 65,536 行，五个根依次为 DOUBLE 1、LONG 2、DOUBLE 3、DOUBLE 4、DOUBLE 5。每个 DOUBLE 重复同一小端数值，DATA 长 524,288。LONG 的 RLEv1 写 504 个 130 行重复包及 1 个 16 行包，每包 3 字节。按根序号 4、2、0、0 读取时，流区间按物理序为 [3,524291)、[525806,1050094)、[1574382,2098670)。允许 1,515 字节间隙时前两段合并，跳过后面的第 4 列。条带尾 [2098670,2098743)，文件尾探测 [2082451,2098835) 与所读区间有重叠。
- `wide_dictionary` 的 15 行均为 262,144 个 Z，字典只有一个条目。字典索引、长度、内容共 262,151 字节。`zero_stream` 的 BINARY 长度为 0，显式 DATA 也为 0。
- `binary_change` 长 80,200。两段各一行，第一列首段为直接编码的 A，次段误用索引 0 的字典。第二列每行是 40,000 个 Q。两段起点为 3、40,056，条带尾为 [40010,40056)、[80065,80121)。首段所选流 [3,6)，冲突段的流不能单独发起读取。`nested_binary` 与 `nested_binary_v2` 在 STRUCT 的节点 2 重用原字典冲突，两版分别使用 RLEv1 和 RLEv2。独立的 LONG 根为 11。
- `present_*` 含九行 11 和 12。有效位字面量包 `fe ff 80` 有九个有效位，`ff ff` 只有八位，`fe ff` 宣称两字节却只有一个。另有省略枚举的默认值、流或编码为 99 和缺少列编码三类变体。未知流前保留实际 PRESENT。`empty_child_*` 的父结构首行有效、次行 NULL，空结构无自身有效位流或只有截断的包。`nested_decimal` 的物理节点 2 使用 (1234,3)。
- `zone_*` 的条带显式写入空串、Mars/Moon、UTC 或 Asia/Shanghai。两列 LONG 均为 11。前两种在构造 SDK 条带前拒绝。
- `block_good` 的 DOUBLE 数据由两个独立的 ZLIB 块 [3,42)、[42,81) 构成，每块含 1,024 行，展开后各 8,192 字节。前块全为 11，后块全为 12。`block_bad` 只把偏移 45 的字节改成 07，保留块头和外层长度。在第二块触发保留的 DEFLATE 块类型，第一批应可独立交付。

## 时间与日历

[stripes.py](stripes.py) 直接组装 RLEv1。DATA 是下表 S 减去 UTC 基准秒 1,420,070,400 后的有符号整数。SECONDARY 是 N 左移三位后的无符号整数，未压缩尾零。四个节点的 PRESENT 均为 `ff df`。节点 1 和 2 为 TIMESTAMP，3 和 4 为 TIMESTAMP_INSTANT。节点 1 和 3 标有 MICROS，2 和 4 标有 NANOS。

| 行号 | S | N | Trino 484 读取值，单位 ns |
|---|---|---|---|
| 0 | −1 | 0 | −1,000,000,000 |
| 1 | −1 | 1,000 | −1,999,999,000 |
| 2 | NULL | NULL | NULL |
| 3 | −1 | 1,000,000 | −1,999,000,000 |
| 4 | 0 | 1,000 | 1,000 |
| 5，MICROS | 10,413,792,000 | 123,456,000 | 10,413,792,000,123,456,000 |
| 5，NANOS | −2 | 1 | −2,999,999,999 |
| 6 | 1,583,650,799 | 0 | 1,583,650,799,000,000,000 |
| 7 | 1,583,650,800 | 0 | 1,583,650,800,000,000,000 |

- `time_missing`、`time_utc` 分别缺少条带时区或明确为 UTC，按上表读取。第 5 行的微秒列超过了 i64 纳秒范围。第 6、7 行跨过纽约夏令时切换。
- `time_local` 仅将时区改成 America/New_York，INSTANT 两列保持上表结果。无区列的 SDK 转换会丢失负秒修正前的时间，选中该列时拒绝。`time_empty` 的时区为空串，在 SDK 打开条带前拒绝。
- `time_nested` 两行，第一行根字段 NULL，第二行结构内的列表只有一个 Map，键为 DATE 第 1 天，值为无区时间 (−1, 1,000)。
- `time_unmarked`、`time_hybrid`、`time_proleptic` 的日历标记分别缺失、为 1、为 2。日期列和无区午夜时间列依次存储第 −141,427 天和前一天。前者是 1582-10-15，后者仅在明确使用延伸公历时按原日期读取。

## 条带统计对照

`pruning` 由 PyArrow 每两行写一条带，三段依次为 (-4, 1)、(5, 6)、(9, 10)。首段只移除整数统计下界。谓词 `id < 0` 必须读取第一段，离散集合 {-4, 10} 应保留首尾两段及其原始行号。

`large_tail` 的两个 order_id 闭区间是 [11,12] 和 [13,14]。从原始 StripeFooter 读取根、total、order_id 的索引区间，首段为 [3,11)、[68,91)、[91,111)，数据区间为 [126,132)、[132,136)。第二段的对应位置均加 262。默认合并后每段实读 133 字节，其中包含 72 字节间隙。每段另读 129 字节 StripeFooter。两个尾部请求合计 65984 字节。按实际请求累加，不重复加间隙。
