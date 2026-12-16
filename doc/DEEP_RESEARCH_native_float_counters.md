# Redis 3.2 浮点计数器与 DynamoDB native ADD 差分调研

日期：2026-12-16  
范围：`INCRBYFLOAT` / `HINCRBYFLOAT`；redimos `cas` 与 `native` 两种计数器模式；只修改 redimos，不修改 redimo。  
结论置信度：Redis 3.2.12 源码行为与 DynamoDB 数据域为 **High**；DynamoDB 云端在全部 38 位精度边角的 ADD 舍入细节为 **Medium**，因为公开文档没有给出完整算术词法。早期实证使用 DynamoDB Local，第 8 节另列真实 AWS 验收。

## 1. 结论

可以让 native 模式对常见、有限、非零浮点增量使用 DynamoDB 原生 `ADD`，同时保持以下 Redis 可见契约：

- 命令回复与后续 `GET` / `HGET` 使用同一十进制文本规则；
- `1.25 + 2.75` 返回并读取为 `4`，不是 DynamoDB 原始 scale 的 `4.00`；
- 小于 17 位小数显示精度的值按 redimos 现有 Redis 适配规则处理，例如 `1e-20 → 0`；
- Hash 新字段仍由 `UPDATED_OLD` 精确判定，HLEN/meta.cnt 不多算或漏算；
- 浮点 Number 不会被整数 native ADD 在未校验前修改；
- Binary、零/非有限增量、Number 范围或精度错误仍走已有 CAS 行为。

不能承诺所有边角逐位等价。Redis 3.2 使用平台相关的 C `long double`，CAS 路径使用 Go `float64`，native 快路径使用 DynamoDB 十进制 Number；三者的表示、范围和舍入不同。[1][2][6][9] 因而采用“尽最大努力原生加速，不能对齐的算术边角保留差异”的方案，而不是宣称完整等价。

## 2. 研究问题与方法

研究拆成四组：

1. Redis 3.2.12 的浮点解析、计算、回复与存储规则；
2. String 与 Hash 在 NaN/Inf 等特殊情况上的差异；
3. DynamoDB Number、ADD、UPDATED_OLD、原子性及非幂等限制；
4. 可落地设计、并发正确性、模式互切和不可对齐边界。

证据以 Redis 3.2.12 标签源码和 AWS 官方文档为主，官方命令文档用于交叉验证；平台差异由 Redis issue 补充。随后用本地 Redis 3.2.12、DynamoDB Local 和真实 redimos 命令路径做实证。引用核验代理逐条回读来源，标出官方当前文档与 3.2.12 源码之间的措辞差异。

## 3. Redis 3.2.12 的权威行为

### 3.1 解析和算术

Redis 3.2.12 `getLongDoubleFromObject` 直接调用 `strtold`，并检查完整消费、范围和 NaN。[1] 因此 Redis 的实际精度与范围取决于构建平台的 `long double`，不是语言层面固定的“80 位浮点”。常见 x86-64 环境是扩展精度，其他 ABI 可能不同；Redis 自身也有跨平台输出差异报告。[9]

### 3.2 回复与存储文本

`createStringObjectFromLongDouble` 的 human-friendly 分支使用 `%.17Lf`，再删除小数尾部 `0` 和尾部 `.`。[1] 这里的 17 是**小数点后位数**，不是 17 位有效数字。

String `INCRBYFLOAT` 只创建一次格式化 String object，同一个对象用于数据库写入和命令回复，所以回复与 `GET` 文本一致。[2] 官方命令文档同样明确“新值被存储并作为字符串返回”，并描述去尾零规则。[4] `HINCRBYFLOAT` 官方文档将精确行为交叉引用到 `INCRBYFLOAT`。[5]

这解释了为什么不能只做“回复格式化”：若 `1e-20` 回复为 `0`，但物理 Number 仍是 `0.00000000000000000001`，后续读取和后续累加就会与 Redis 分叉。native 实现必须在需要时规范化存储，而不只是修改返回包。

### 3.3 String 与 Hash 的非有限结果不同

Redis 3.2.12 `incrbyfloatCommand` 在加法后检查 `isnan(value) || isinf(value)`，拒绝产生 NaN/Infinity 的结果。[2]

同版本 `hincrbyfloatCommand` 没有这个结果检查，直接格式化、写 Hash 并回复。[3] 所以 Hash 可以保存 `inf`、`-inf` 或 NaN 格式化文本，而 String 不可以。共享解析函数拒绝 NaN **输入**，并不等价于拒绝加法产生的所有非有限结果。

DynamoDB Number 不能表示这些特殊值，因此 native 实现不能把 Hash 的所有路径都强制写成 Number；非有限结果继续走 Binary CAS。[6]

## 4. DynamoDB 能提供什么

### 4.1 Number 数据域

AWS 官方规定 Number 最多 38 位精度；正数范围约为 `1E-130` 到 `9.999...E+125`，负数对称，超出精度或范围会抛异常。[6] 它既不是 binary64，也不是 Redis 的 long double。

因此 `4.00` 与 `4` 的转换本身不是障碍，真正困难是：

- 十进制 scale 与 Redis 文本规范化；
- 38 位精度下的 ADD 舍入；
- 与 float64/long double 不同的多次累加结果；
- DynamoDB 更小的数值范围及无 NaN/Inf。

### 4.2 ADD 与 UPDATED_OLD

`ADD` 对 Number 执行数学加法，负增量相当于减法；item 或属性不存在时从零开始。`UPDATED_OLD` 返回更新前、且被更新的属性，可用来取得精确旧 Number 和 Hash 字段是否存在。[7]

ADD 是原子的，但**不是幂等操作**。网络失败后的客户端重试可能重复应用增量。[7] native 模式没有改变这一运维风险，调用方仍不能把“未收到回复”解释为“未写入”。

### 4.3 DynamoDB Local 不是最终云端证明

AWS 明确列出 Local 与 Web Service 的行为差异。[8] 本轮 Local 实证可以验证表达式、条件、物理 B/N、UPDATED_OLD 和 redimos 差分，但不能替代真 AWS 上对 38 位舍入、超时重试和云端 Number 规范化的最终验收。

## 5. 方案比较

| 方案 | 优点 | 缺点 | 决策 |
|---|---|---|---|
| 全部浮点保持 Binary CAS | 行为最稳定，改动最小 | 热浮点计数器仍有 CAS 争用；无法利用已确认的 Number ADD | 保留为默认 `cas` 和不支持边角的回退 |
| 直接 ADD，原样返回 DynamoDB 新值 | 请求最少 | `4.00`、`1e-20` 等与 Redis 文本不一致；还需额外读才能取得旧值和 Hash isNew | 否决 |
| ADD + UPDATED_OLD + Redis 格式化 | 一次写取得精确前态，可对齐常见文本 | 只改回复会让物理值与回复不一致 | 不足 |
| ADD + UPDATED_OLD + 条件规范化 + CAS 回退 | 常见路径原生化，回复/读取一致，保留 Hash 计数和特殊值行为 | 某些值多一次 best-effort SET；十进制累加仍有末位差异 | **采用** |

## 6. 落地设计

### 6.1 原生浮点 ADD

native 对有限非零 delta、absent/Number 值执行：

```text
SET #nf = :marker ADD #val :delta
Condition: attribute_not_exists(#val) OR attribute_type(#val, :number)
ReturnValues: UPDATED_OLD
```

旧 Number 与十进制 delta 用 `big.Rat` 求精确和，再通过 redimos 现有 float64/Redis 格式化器生成回复。Hash 的 `isNew = !existed`，不增加无保护预读。

### 6.2 条件规范化

若格式化文本转回有理数后等于精确和，无需第二写。否则执行：

```text
SET #val = :newVal
Condition: #val = :exactSum AND #nf = :marker
```

`marker` 必须与本次 ADD 写入的随机代次相同。只匹配精确和存在 ABA 漏洞：后续写可以把数值改走再改回同一精确和，旧规范化随后仍会成功并覆盖这些已经完成的更新。浮点 Number 写会替换 `nf`，整数 CAS 回退会移除 `nf`，所以旧规范化即使看到相同数值也无法通过代次条件。

规范化错误被忽略，因为 ADD 已提交，不能把一个已成功的命令改成失败后让客户端重试。此时物理值可能保留原始十进制 scale/精度，但 GET/HGET 仍走统一文本格式化。

### 6.3 `nf` 整数隔离与写代次

每次浮点 Number 写生成新的 16 字节随机 Binary `nf`。它同时承担两个职责：隔离整数 ADD，以及标识本次浮点写代次。整数 native ADD 只允许 absent 或“Number 且没有 `nf` 且在 int64 安全边界内”的值。带 `nf` 的值进入严格 CAS：若规范化文本是合法整数可继续自增，否则在修改前返回 Redis 非整数错误。

native 整数 CAS 成功时执行 `SET #val = :newVal REMOVE #nf`，条件仍是比较读到的原始 AttributeValue。这样既使所有旧浮点规范化失效，也让后续整数重新进入原生 ADD；不是把 `nf` 永久保留在已经变成整数的值上。

### 6.4 Binary 与模式互切

首次 Binary 浮点 CAS 成功时，native 用原始 AttributeValue 条件把值写成 Number + `nf`，后续可进入 ADD。转换若因 Number 域失败，则重新用 Binary CAS。

两种模式都能读取 B/N；CAS 条件始终使用读到的原始 AttributeValue。合法 int64 Number 保留精确原文，避免大整数经 float64 读取后丢失精度；其他 Number 使用统一 Redis 浮点格式化。

## 7. 实证结果

| 场景 | Redis 3.2 / redimos 目标 | native 实测 |
|---|---|---|
| `1.25 + 2.75` | 回复和读取 `4` | Number 物理值可为 `4.00`，GET/HGET 为 `4` |
| `0.1 + 0.2` | `0.3` | `0.3` |
| `1e-20` | `0` | 条件规范化后存储/读取 `0`，后续 INCR 得 `1` |
| 浮点 `4` 后 INCR | `5` | 经严格 CAS 得 `5` |
| 浮点 `4.5` 后 INCR/HINCRBY | 非整数错误且值不变 | 通过；HLEN 保持 `1` |
| String/Hash 各 8 并发 × 16 次 `0.1` | 不丢已确认更新 | 最终十进制 `12.8`，Hash HLEN=`1` |
| String/Hash 浮点 ADD 后暂停规范化，插入两次整数或浮点写并令数值回到精确和 | 旧规范化不得覆盖后续写 | 四组可控 ABA 单测通过，最终值与代次均由最后一次写决定 |
| CAS 同样的 128 次累加 | float64 逐步舍入 | `12.79999999999997`，作为文档化模式差异 |

专项 Redis 3.2 差分覆盖 String/Hash 的 scale 规范化、极小值、浮点后整数命令、错误后值保持及 HLEN，CAS/native 均通过。完整验证结果以仓库测试记录和最终交付摘要为准。

## 8. 真实 AWS 验收（2026-12-16）

使用 `aws-3` 在 `ap-east-1` 的独立按量临时表执行，未使用账号已有表。redimos 契约断言与直接 DynamoDB Number 探针分开记录；后者只记 INFO，不根据自设舍入预期判失败。

### 8.1 正确性与 Number 域

15 项 redimos 正确性断言全部通过，覆盖 scale 与跨模式读取、极小值、17 位小数、Number 上下溢回退、String/Hash 非有限值，以及 String/Hash 的 Binary↔Number 双向模式互切。

直接 Number 探针实测：38 位整数可写，39 位有效数字被拒绝；`9.999…E125` 可写而 `1E126` 溢出；`1E-130` 可写而 `1E-131` 下溢；`-0` 和 `4.00` 读取分别为 `0` 和 `4`。38 个 9 加 1 得到 `1E38` 的展开十进制文本；38 位小数再加 `1E-39` 返回 ValidationException，该结果仅作为云端词法证据保留。

### 8.2 故障注入

| 注入点 | 实测结果 |
|---|---|
| native ADD 成功、响应丢失、SDK 不重试 | 命令返回后端错误，但 GET 为 `1`，证明结果处于“错误但已写入”的模糊状态 |
| native ADD 成功、首次响应丢失、SDK 自动重试 | 单次逻辑 INCR 返回并最终存储 `2`，证明非幂等重放会重复计数 |
| CAS 首次条件写成功、响应丢失、SDK 自动重试 | 重试条件失败后重新读取并再次自增，最终同样为 `2`；该风险不是 native 独有 |
| 浮点 ADD 成功、规范化请求未到达 | 回复和 GET 均为 `0`，物理值暂存 `1e-20`，后续 INCR 正确得到 `1` |
| 规范化已生效、响应丢失 | 回复、GET 和物理值均为 `0`，后续 INCR 正确得到 `1` |

五项注入断言全部通过。默认 go-redis 的 3 秒读超时和 3 次重试在真实 CAS 热键探索中还出现了 `i/o timeout` 与额外已提交增量；这与上述重放风险一致，不能把带模糊错误请求的总数当作存储丢失更新。

### 8.3 native/CAS 混合并发

存储原子性验收禁用 go-redis 自动重放并把读超时提高到 60 秒，避免客户端模糊重试干扰断言。String/Hash 各执行 8 客户端 × 12 次：纯整数最终值均为 `96`；保持整数的浮点增量与整数增量混合后最终值均为 `144`，Hash HLEN 均为 `1`，四项全部通过。初值均为 Binary，执行中由 native/CAS 客户端共同读写，覆盖 B/N 表示互切。

### 8.4 有界性能观测

CAS/native × String/Hash × integer/float/normalize × 并发 1/8/32 共 36 组已完成；每客户端固定 8 次请求，客户端禁用自动重放、读超时 60 秒。下表列出 32 并发结果。延迟是所有尝试（含冲突失败）的 P50；成功吞吐只计成功命令，不将失败请求算作有效吞吐。基准不设未约定的 SLA，全部按 INFO 解读。

| 模式 | 族 | 类型 | 成功/尝试 | 成功吞吐（ops/s） | 错误 | 尝试 P50（ms） |
|---|---|---|---:|---:|---:|---:|
| CAS | String | integer | 249/256 | 2.51 | 7 | 5772 |
| CAS | String | float | 247/256 | 2.56 | 9 | 5994 |
| CAS | String | normalize | 256/256 | 17.25 | 0 | 1708 |
| CAS | Hash | integer | 250/256 | 2.50 | 6 | 5959 |
| CAS | Hash | float | 249/256 | 2.52 | 7 | 5978 |
| CAS | Hash | normalize | 256/256 | 26.56 | 0 | 1027 |
| native | String | integer | 256/256 | 40.42 | 0 | 685 |
| native | String | float | 256/256 | 21.70 | 0 | 1378 |
| native | String | normalize | 256/256 | 18.06 | 0 | 1710 |
| native | Hash | integer | 256/256 | 40.56 | 0 | 682 |
| native | Hash | float | 256/256 | 40.51 | 0 | 684 |
| native | Hash | normalize | 256/256 | 27.99 | 0 | 1029 |

CAS 的 29 次错误均为既有有界 `RetryCAS` 在 32 并发普通热键上的重试耗尽；native 18 组均无错误。并发 1 每档只有 8 个样本，P95/P99 退化为最大值，不作统计显著性结论；完整 1/8/32 数据保留在 JSONL 证据中。

### 8.5 根包与完整 Redis 3.2 套件

真实 AWS 根包测试在禁用 go-redis 模糊重放、读写超时 60 秒后以 **546.256 秒**通过。Redis 3.2 差分清单实际包含 **248 个顶层测试**；CAS/native 使用独立临时表和独立 Redis 3.2.12 oracle，两种模式均完成整个清单。整包 115 分钟超时后从指定测试逐项续跑，因此没有把未执行的后半程计为通过。

首轮及续跑中的剩余失败全部完成定向复跑：CAS 的 `CaseInsensitive`、`ScanMatch_Keyspace`、`ExpiryActuallyExpires`、`SetBoundary` 四项以 **740.410 秒**通过；native 的上述 TTL 两项、`IncrOverExpiredCollection`、`MsetOverMixedTypes`、`SetBoundary` 五项以 **757.883 秒**通过。复跑显式设置每命令截止 20 分钟、TTL 时序余量 10 秒；RESP 客户端在读写错误后关闭并于下一条命令前重连，且绝不自动重放出错命令。

首轮 CAS SCAN 的一次 backend error 和 native 过期集合浮点写后的一次 GET nil 均未在独立复跑中出现，没有据此修改产品代码。后者仍须结合本文档既有的异步成员回收非原子边界理解，不能宣称该通用删除竞态已被计数器功能修复。大集合和 MSET 的旧失败包含客户端超时后复用连接造成的迟到回复错位，不是存储计数或类型内容错误证据。最终口径是“248 项完整分段执行，剩余失败项定向复跑全通过”，不是一次不间断的全绿整包运行。

验收结束后已删除三张测试临时表、两个 Redis 3.2 容器、两个代理进程和本地验收二进制；账号原有 `tether-relay-RelayTable-OII536QEEUAE` 未修改。正确性、故障、并发、基准和集成日志继续保留在 `W:\QoderCN\redimos-aws-acceptance\`。

## 9. 明确保留的差异与风险

1. **多次累加末位**：native 十进制 ADD、CAS float64、Redis long double 不保证一致。
2. **38 位以外舍入**：AWS 未完整公开 ADD 的所有算术词法；精确和 + 代次条件在云端舍入后可能不匹配，此时只保留 best-effort 语义。
3. **范围**：DynamoDB Number 域远小于 long double；不支持时回退 CAS，但 CAS 本身也有既有 float64 域限制。
4. **非有限值**：String 拒绝结果、Hash 可写特殊文本的规则保留在 CAS/Binary 路径。
5. **第二写失败**：ADD 已成功时不能安全回滚；物理值可能未规范化，但读取文本统一，条件写不会覆盖并发新值。
6. **重试重复 ADD**：原生计数器非幂等，超时后的自动重放可能重复计数。
7. **外部 Number**：不承诺任意外部写入的 Number 与 Redis 完全等价。
8. **Local/云端差异**：本次已在真实 AWS 覆盖高精度、范围边界、条件规范化和超时重试；其他区域或新的外部 Number 词法仍应以目标环境复验为准。

## 10. 来源

[1] Redis 3.2.12 — `src/object.c`（Tier 1）  
https://github.com/redis/redis/blob/3.2.12/src/object.c

[2] Redis 3.2.12 — `src/t_string.c`（Tier 1）  
https://github.com/redis/redis/blob/3.2.12/src/t_string.c

[3] Redis 3.2.12 — `src/t_hash.c`（Tier 1）  
https://github.com/redis/redis/blob/3.2.12/src/t_hash.c

[4] Redis — `INCRBYFLOAT` 官方命令文档（Tier 1）  
https://redis.io/docs/latest/commands/incrbyfloat/

[5] Redis — `HINCRBYFLOAT` 官方命令文档（Tier 1）  
https://redis.io/docs/latest/commands/hincrbyfloat/

[6] AWS — DynamoDB 数据类型与 Number（Tier 1）  
https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.NamingRulesDataTypes.html#HowItWorks.DataTypes.Number

[7] AWS — `UpdateItem` 与 Atomic Counters（Tier 1）  
https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateItem.html  
https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/WorkingWithItems.html#WorkingWithItems.AtomicCounters

[8] AWS — DynamoDB Local 与 Web Service 差异（Tier 1）  
https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html

[9] Redis — issue #12651，平台相关 long double 输出差异（Tier 2，项目问题跟踪）  
https://github.com/redis/redis/issues/12651

引用核验说明：[4] 当前页面使用“double precision”措辞且未重复 `long double`，因此 long-double 结论以 [1][2][3] 的版本固定源码为权威；[9] 支持“不同平台输出可能不同”，不单独作为所有 ABI 细节的规范来源。
