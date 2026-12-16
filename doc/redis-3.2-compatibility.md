# redimos × Redis 3.2 兼容性

本文档记录 redimos（RESP2 代理，后端 DynamoDB，存储层为 redimo/v2）对 **Redis 3.2** 的兼容状态：已对齐的部分、已知差异、并发原子性、字符/字节安全，以及待办项。随代码提交更新。

配套文档：

- [`command-reference.md`](command-reference.md) — Redis 3.2 全部 174 条命令 × redimos 处置（是否经 redimo）的逐条对照表。
- [`gen/`](gen/) — 上表的生成脚本与数据（`redisCommandTable` 解析 + redimos 处置交叉映射）。
- [`pika-migrate.md`](pika-migrate.md) — redimos 作为 **pika-migrate** 迁移目标的真机实测验证（真实 Pika v3.2.2 → redimos，全量 523 键逐字节一致、增量确定性命令一致、零拒绝；含操作步骤与非确定性命令 `SPOP` 限制）。

对照口径以 **`redis/redis` @ branch `3.2` 的 `src/server.c`**（`redisCommandTable`）为权威来源，而非仅看 redimos 代码。

---

## 1. 结论速览

| 维度 | 状态 |
|---|---|
| 命令覆盖 | 174 条中 **114 条经 redimo 存储支持**（含 GEO+`_ro`、BIT、HLL+`PFDEBUG`）；**42 条代理拒绝**（专属错误消息）；**14 条连接/桩**（含 SAVE/BGSAVE/…/WAIT/ROLE/PFSELFTEST 固定回复桩）；**4 条连接层**。**未知命令路径清零**：174 条真实 3.2 命令**全部显式处理**（v1.18.0 起，连 `dump`/`restore`/`migrate`/`sync`/`psync`/`slaveof` 等实现不了的也注册为代理拒绝而非未知命令） |
| **字符/字节安全** | ✅ **完全对齐**：key、string 值、hash 字段名/值、set/zset 成员、list 元素对 0x00–0xff 全部 256 个字节值与 Redis 一致，无碰撞（v2.0.1 起） |
| **并发原子性** | ⚠️ **部分等同**：单项读改写（INCR/HINCRBY/APPEND…）、分值自增、**SET NX/SETNX（v1.9.0 起）**已原子；**SCARD/HLEN/ZCARD 计数并发下精确（redimo v2.9.0 条件写）**；其余多项/多步写（S\*STORE、Z\*STORE、SMOVE、RPOPLPUSH、列表整表 RMW 的 LLEN）**非原子**——受 DynamoDB 单事务 100 项上限所限，大结果集无法完全等同 Redis 单线程模型 |
| 差分（单连接） | 大量命令字节一致；残余差异见 §4 |

一句话：**单连接 / 无争用下 redimos 与 Redis 3.2 高度兼容（命令语义 A–P + 线级协议 Q + 并发 AC + 被拒命令 S 共 ~20 维对真 `redis:3.2` 逐字节实测全绿）；并发下最后一个「可完全修 + 有真实影响」的分歧——cnt 计数漂移——已于 redimo v2.9.0 根治（SCARD/HLEN/ZCARD 现精确）；其余残余差异均为来自 DynamoDB 后端 / 代理设计 / redcon 的结构性分歧,已充分刻画并决定接受不修——完整清单见 §4「已知残余差异」、决策见 §6。** **2026-07-06 又做了一轮深入对抗式再评估（6-finder 工作流 + 反方律师质疑「平台受限是否真不可修」），逼出并修了 6 个「可修·非平台受限」的对齐分歧（v1.42.0，见 §2）——证明此前尚未真正到极限；修完后 8-lens 挑战确认 §4 残余为真·平台/架构受限。** 至此测试维度覆盖到底、可修项清零,达到「兼容性地板」。

---

## 2. 版本与修复历程

| 版本 | 内容 |
|---|---|
| redimo **v2.0.0** | 模块升 v2 大版本（`github.com/aura-studio/redimo/v2`），与 v1 不兼容；含 meta/TTL/count 层、scan/sweep、list 修复 |
| redimo **v2.0.1** | **二进制安全**：pk/sk 由 DynamoDB String 改 Binary；`encodeSK/decodeSK` 保留前缀方案修掉空排序键哨兵碰撞；list 元素值改 Binary 存储 |
| redimos **v1.0.x** | 首发 / CI / Dockerfile 依赖收敛 |
| redimos **v1.1.0** | 迁移到 redimo/v2 |
| redimos **v1.2.0** | HINCRBY/HINCRBYFLOAT 原子化（CAS+HSETCAS）、GET 非 String 键回 WRONGTYPE、HMGET 去重；SET/SETEX/PSETEX 类型无关覆盖；LINDEX/LSET 先查存在性；错误文本对齐（部分） |
| redimos **v1.3.0** | 依赖升 redimo/v2 v2.0.1（二进制安全） |
| redimos **v1.4.0** | 新增 MSETNX/SUBSTR/TOUCH/ZLEXCOUNT/ZREMRANGEBYLEX；zset 等分值字典序；ZRANGEBYLEX `LIMIT`；MSET 类型无关覆盖；`invalid expire time in <cmd>` / `invalid cursor` 对齐 3.2 |
| redimos **v1.5.0** | 新增 **GEO 家族**（GEOADD/GEODIST/GEOPOS/GEOHASH/GEORADIUS/GEORADIUSBYMEMBER，功能版）接到 redimo 的 GEO 原语 |
| redimos **v1.5.1** | FLUSHALL/FLUSHDB 从「不支持」改为「代理拒绝」（专属拒绝消息） |
| redimos **v1.6.0** | 新增 **BIT 家族**（SETBIT/GETBIT/BITCOUNT/BITPOS/BITOP/BITFIELD），纯命令层，单键字节兼容 |
| redimos **v1.7.0** | 新增 **HLL 家族**（PFADD/PFCOUNT/PFMERGE），纯命令层,Redis 3.2 hll.c 忠实移植 |
| redimos **v1.8.0** | **GEO 改为字节兼容版**：在 zset 之上重写（member.score = 52-bit geohash，与 Redis 同构），弃用 redimo 的 S2 seam；GEOPOS/GEOHASH/GEODIST/WITHHASH 与 Redis 3.2 **逐字节一致**（实测 265/265 差分通过） |
| redimo **v2.0.2** | 新增 `CreateTypeIfAbsent`：SETNX/SET NX 的原子占位原语（条件 meta 写） |
| redimos **v1.9.0** | **SET NX / SETNX 原子化**：改用 redimo v2.0.2 `CreateTypeIfAbsent` 单条条件 meta 写占位，消除 check-then-set 竞态（实测 30×50 并发每轮恰好一个 `:1`） |
| redimos **v1.10.0** | **处置重分类**：发布订阅 / Lua / 事务 / 阻塞四家族由「不支持（未知命令）」改为 **代理拒绝**（专属消息，因这些命令在 Redis 3.2 里真实存在）；新增 **GEORADIUS_RO / GEORADIUSBYMEMBER_RO**（只读变体，别名到已实现 GEO，实测 9/9 差分一致）。经 redimo 113 / 代理拒绝 22 / 不支持 28 |
| redimos **v1.11.0** | 按 §11 评估逐步扩充代理拒绝：**SHUTDOWN**（会终止多租户共享进程）、**ASKING**（Cluster 槽迁移一次性标志，非 cluster 代理无意义）由「不支持」改为**代理拒绝**（实测拒绝且代理存活）。代理拒绝 24 / 不支持 26 |
| redimos **v1.12.0** | **READONLY** → 代理拒绝（Cluster replica 只读服务开关，非 cluster 代理无 replica/slot 可切换；standalone Redis 3.2 原版回 `ERR This instance has cluster support disabled`，redimos 用统一代理风格消息）。代理拒绝 25 / 不支持 25 |
| redimos **v1.13.0** | **READWRITE**（READONLY 的反向，清除只读标志）、**REPLCONF**（master↔replica 复制子协议）→ 代理拒绝。注：REPLCONF 属 §11「架构上不可能实现」档，但仍**注册专属拒绝**而非落未知命令——处置(拒绝) 与 可实现性(不可能) 是两码事。代理拒绝 27 / 不支持 23 |
| redimos **v1.14.0** | **RANDOMKEY / MOVE / SORT / OBJECT / MONITOR / CLUSTER / LATENCY / DEBUG** → 代理拒绝（各带专属消息）。至此 §11「宜代理拒绝」桶 12 条**全部落地**。代理拒绝 35 / 不支持 15 |
| redimos **v1.15.0** | **7 个固定回复桩**（`SAVE`→+OK / `BGSAVE` / `BGREWRITEAOF` / `LASTSAVE`→当前秒 / `ROLE`→master 形态 / `WAIT`→:0 / `PFSELFTEST`→+OK，实测与 3.2 稳态一致）+ **实现 `PFDEBUG`**（GETREG/ENCODING/TODENSE/DECODE；**GETREG 实测字节兼容**：N=20 稀疏、N=5000 稠密两端 md5 一致）。经 redimo 114 / 桩 14 / 不支持仅剩 7（全是架构不可能项） |
| redimos **v1.16.0** | **内部 pk 前缀统一为 `{n}:`**（db0=`0:`、db1=`1:`、…，去掉旧的 db0=`0:`/dbN=`d{n}:` 不对称）；纯内部、Redis 协议不可见、无碰撞、对迁移零影响 |
| redimo **v2.0.3** | **修复 SCAN**：`ScanMetaKeys` 的过滤把排序键 `#sk = :meta` 当 String 比，但 sk 自 v2.0.1 起是 Binary，导致真实 DynamoDB 上 **SCAN 恒空**（GET 等不受影响）。改用 Binary `encodeSK(MetaSK)` 匹配 |
| redimos **v1.17.0** | 升级 redimo v2.0.3，**SCAN 现在能用了**（实测真 DynamoDB：db0 与多 db 均正确按库返回 + MATCH 过滤）。KEYS 代理拒绝时提示的「用 SCAN」至此名副其实 |
| redimos **v1.18.0** | 最后 7 条「架构不可能」命令 **DUMP/RESTORE/RESTORE-ASKING/MIGRATE/SYNC/PSYNC/SLAVEOF** → 代理拒绝（各带专属消息）。**未知命令路径清零**：174 条真实 Redis 3.2 命令全部显式处理。代理拒绝 42 / 不支持 0 |
| redimos **v1.19.0** | **移除内置 Pika 迁移子系统**（`internal/migrate`：dual-write / shadow-read / fallback / importer + `--dual-write`/`--pika-addr`/`--shadow-read`/`--fallback`/`--migrate-prefixes` 等 flag）。该子系统此前仅在 main.go 构造并打日志、**从未接入读写请求路径**（router 拿的是裸 store），属死脚手架；迁移改用外部 pika-migrate 工具，与本项目无关，故清除 |
| redimo **v2.1.0** | **结构一致性清理（未上线，破坏性）**：删 streams.go/geo.go(S2)/composite.go（~1750 行）+ 裁 `golang/geo`/`geohash`/`oklog/ulid` 依赖；去掉 set 成员的随机 skN（纯死写、污染 LSI、使 SADD 属性层非幂等）；list 元素改二进制容忍（`valueBytes`,去掉会 panic 的 `e.(StringValue)` 断言）+ index skN 由 float 格式改 int 格式（与 ParseInt 读路径一致）；修 `CreateProvisionedTable` 成功误报 nil-`%w` bug。redimo 全测试绿 |
| redimos **v1.20.0** | 升 redimo v2.1.0（list 元素改传 `BytesValue`,与 string/hash 统一）；**新增内置集成测试 `test/integration/`**：差分一致性(74 命令 vs 3.2 逐字节)/命令原子性(SETNX 恰好一个赢家 + INCR 计数==已确认)/全字符集(256 字节全类型往返),见 §10.1 |
| redimo **v2.2.0** | **List 结构收敛**:把头/尾 index 计数器从独立 `_redimo/<key>` 分区折进 list 自己的 `#meta` 项(保留属性 `il`/`ir`,原子 `ADD`+`RETURN UPDATED_NEW`)。**至此每种类型都是"单分区(data+#meta)"**,删 list 不再留孤儿分区。顺带修 `lLen` 既有 off-by-one(改走 skN LSI 计数,结构性排除 `#meta`)。redimo 全测试绿(含并发 list) |
| redimos **v1.21.0** | 升 redimo v2.2.0（纯依赖升级,list index 机制全在 redimo 内部,redimos 侧零改动）；集成测试 + list 头尾顺序/删后重建 差分复验全绿 |
| redimo **v2.3.0** | **`#meta` 专属排序键前缀（未上线,破坏性）**：保留项从"把字符串 `#meta` 走成员前缀 `0x01` 编码"改为专属前缀字节 `skPrefixMeta=0x02`。此前一个名叫 `#meta` 的用户成员/字段/键会编码成与 meta 项相同的字节,**静默覆盖** `t/exp/cnt/il/ir`（数据损坏）；现改按前缀字节判定（`isMetaItem`）而非解码后比字符串,真正的 `#meta` 成员得以正确存取。顺带把 `conditionFailureError` 从子串匹配错误文本改为 `errors.As` 命中 SDK 类型化异常并逐项检查 `CancellationReasons`——被限流/冲突的事务不再被误判为丢 CAS（原会耗尽 RMW 重试）。全测试绿 |
| redimo **v2.4.0** | **正确性修复 + 去重 + 请求级 context（未改存储格式）**。修 6 个库级 bug（均新增回归测试并对 v2.3.0 反证失败）：LREM 头/尾选取按十进制字符串比 skN（`"10"<"2"`）导致删错项→改按解析 int64 序；SRANDMEMBER 不过滤 `#meta`（可泄漏为随机成员）；`zGeneralRange` 词法路径/`zGeneralCount` 词法路径在无界 `- +` 时含 `#meta`；HLEN/SCARD/ZCARD 用 `Select=Count` 把 `#meta` 多算 1；LSET 再插失败时吞错误还报 `ok=true`。清理：删 `SweepOrphans` 恒假分支；抽 `doIncr`（INCR*/HINCR* 共用）；三个近同的 list 分页循环合并为 `pagedListItems`。新增 `Client.WithContext(ctx)` 把请求级 context 贯穿所有 DynamoDB 调用（替换硬编码 `context.TODO()`,默认 `Background()`）。全测试绿(含 `-race`) |
| redimos **v1.22.0** | 升 redimo **v2.4.0**（跨越 v2.3.0 的 `#meta` 前缀破坏性变更,未上线故无迁移成本）。代理端零改动：容量(SCARD/HLEN/ZCARD/LLEN)读 `meta.cnt`、词法/秩范围与 LSET/LTRIM/LREM/LINSERT 由代理自实现,故多数 v2.4.0 库级修复对代理为潜伏改善（redimo 库测试已覆盖）。**差分套件扩到 83 命令**（新增 LREM 高位下标数值序、ZRANGEBYLEX/ZREVRANGEBYLEX `- +`、ZLEXCOUNT `- +`/有界）——逐字节 vs Redis 3.2 全绿,复验代理路径经 v2.3.0 前缀变更后仍 `#meta` 安全。单元 + 集成(原子性/字符集/差分) 全绿 |
| redimo **v2.5.0** | **`go` 指令 1.14→1.25 + 现代化**（无存储/API 语义变更）：`interface{}`→`any`(全包)、`HScanPage`/`ZScanPage` 抽泛型 `collectNonMetaItems[T]`(1.14 时因无泛型而搁置的去重现补上)、ZUNIONSTORE/ZINTERSTORE 的 MIN/MAX 累加器改用内置 `min`/`max`。`go mod tidy` 拆分 direct/indirect。全测试绿 |
| redimos **v1.23.0** | **`go` 指令 1.24→1.25** + 升 redimo **v2.5.0**；`interface{}`→`any`(store.go)。纯现代化/依赖升级,零行为变更；单元 + 集成(原子性/字符集/差分 83 命令) 全绿 |
| redimo **v2.6.0** | 多角度改进:**原子性**——`EnsureType` 用 `ALL_NEW` 回传加后 cnt(+ delta=0 时省 `ADD #cnt`)、新增条件删 `DeleteMetaIfEmpty`(`#cnt<=0` 才删),让代理关掉清空竞态;**成本**——LPUSH/RPUSH 一次范围 `ADD` 分配 N 个下标 + `BatchWriteItem`(替 2N 次 UpdateItem),SADD/SREM 一次 `BatchGetItem` 快照 + `BatchWriteItem`,LREM 批量删;**正确性**——LSET 不再 panic(解析失败回错)+ 收 `any`,`ReturnValue.IntE` 溢出报错。全测试绿(含 -race) |
| redimos **v1.24.0** | 升 redimo **v2.6.0** + 多角度改进:**#1 原子性**——`adjustCount` 改用 `EnsureType` 同一次原子写回传的 cnt + `DeleteMetaIfEmpty` 条件删,**关闭 load-then-delete TOCTOU**(并发 add 撑起 cnt 时条件删失败,不再把新成员遗留在被删 meta 下);**#2 安全**——`writeStoreError` 默认分支不再回显裸后端/DynamoDB 错误(改通用可重试 `ERR` + 服务端日志),`ErrRMWMaxRetries` 显式保留原义;**#3 安全**——新增 `--max-collection-result` 上限,HGETALL/HKEYS/HVALS/SMEMBERS 读后端前按 `meta.cnt` 预判超限即拒,挡单命令 OOM;**#6 可观测**——惰性删除 丢弃/失败/队列深度、孤儿清扫 运行/回收/失败、RMW 重试耗尽 全部接入 Prometheus;**#7 运维**——`validateConfig` 启动期校验 flag 边界(delete-batch∈[1,25]/consistency 等)快速失败;**#8**——两仓 CI 加 `-race`。单元 + 集成(原子性/字符集/差分 83 命令) 全绿 |
| redimos **v1.25.0** | P2 收尾 5 项:**#19 属性测试**(list 顺序/set 唯一/zset 分值序,随机序列 vs 参照模型,走真代理→DDB)——**抓到并修复一个真实 bug**:清空集合后 `DeleteMetaIfEmpty` 曾**遗留了 pk 异步删成员的入队**,若在惰性删除跑之前重建键,会把新成员一并抹掉;改为**不入队**(空集合无成员可回收,遗留仅由周清扫兜底)。**#20** `/readyz` 就绪探针(输出后台回收/争用快照)+ 关停分阶段计时;**#21** deleter/sweeper 结构化日志 `Logger` 接缝(`StdLogger`,OnError 回退);**#18** BIT/HLL 命令族 wire 测试(SETBIT/GETBIT/BITCOUNT/BITOP、PFADD/PFCOUNT/PFMERGE);**#14** `--scan-timeout`(经 `WithContext` 真下传取消到 DynamoDB Scan)+ `--max-command-bytes` 超大命令拒收。单元 + 集成(含 3 项属性测试)全绿 |

**收官说明**:22 项方案共落地 17 项;主动跳过 5 项并说明理由——#12(库 LLEN 读 cnt 对其真实调用方反更慢)、#13(游标循环容量远小于 2⁶⁴,实际恒 O(1))、#15/#16(类型化 Args / Register 返错各 ~100/200 处机械大改,价值最低风险最高)、#22(IsExpired 边界是有意的 Pika 对齐)。

| 版本 | 变更 |
|---|---|
| redimos **v1.26.0** | **对齐检测从 3 维扩到 13 维**(见 §10.2):新增 A 错误/arity/WRONGTYPE、B 数值/浮点/溢出、C 回复形状、D 边界/索引、E TTL/过期、F 无序集合等价、G SCAN 不变量、H 多 DB 隔离、I 单键寄存器安全、J 命令覆盖扫射——纯新增测试(无生产码改动),全部对真 Redis 3.2 实测通过。**实测刻画并记录两处平台/设计所限的分歧**:浮点累加(long double vs float64)、TTL 亚秒精度(秒级/Pika 对齐)。集成套件共 26 个测试函数全绿 |
| redimos **v1.28.0** | **真 AWS DynamoDB 端到端实测 + 修一个真后端才现的 bug**(见 §10.3):在 EC2 上把代理指向 us-east-1 真 DynamoDB 跑 13 维集成——Porcupine 线性化在真后端逮到 **DEL→重建惰性删除竞态**(`DEL k;SET k v;GET k` 可返回 nil),已由 **redimo v2.6.1**(`DeleteMembers` 先查 `#meta`、键被重建则跳过)修复,真 DynamoDB 上 3/3 通过。另记录第三处平台分歧:DynamoDB Number **负零归一化**(`-0`→`0`,Redis 保留 `-0`)。升 redimo v2.6.1 |
| redimos **v1.27.0** | **补齐先前推迟的 A 组 5 项**:**#16** `Table.Register` 由 panic 改**返错**(可单测 + 聚合报告所有坏注册,`finishRegistration` 汇总失败)；**#15** 给 `args.go` 补 `ParseFloat`/`ParseFloatReply`/`WriteNotFloat` 浮点三件套(对齐已有 `ParseInt` 三件套)+ 新增索引式类型访问器 `Args`(委托规范解析器、零逻辑重复),并把散落的 `parseFloatArg`/`parseScore` 收敛到 `ParseFloat`；**#20** BITFIELD wire 测试(SET/GET/INCRBY×WRAP/SAT/FAIL×有/无符号+错误路径)；**#21** 用 **Porcupine** 做**完整线性化检查**(单键 SET/GET/DEL 480 并发操作历史,实测可线性化);redimo 侧 **#19** 补 `DeleteMembers`/`ScanMetaKeys`/`SweepOrphans` 库级测试。全单元 + 全集成(含 Porcupine)全绿 |
| redimos **v1.29.0** | **修正 v1.28.0 的 DEL-重建修复放错层导致的回归**(见 §10.3):v1.28.0 把重建守卫塞进 **redimo `DeleteMembers`** 本身——但该原语被**同步的** `LReplaceAll`(LSET/LTRIM/LREM/LINSERT 重写活列表时先清空)复用,守卫让「清空活列表」变成 no-op,列表改写后新旧元素**拼接**(真 DynamoDB 上属性测试逮到 `LRANGE=[旧… 新…]`)。根因:重建守卫不该住在被同步/异步两条路复用的原语里。**redimo v2.6.2 把 `DeleteMembers` revert 回无条件删**;重建守卫改到 **redimos 惰性删除器**(`DeleterConfig.IsLive` 回调,仅异步惰性删除路走它,`LReplaceAll` 不经删除器故不受影响),`cmd/redimos` 用 `store.LoadMeta` 接线。新增删除器单测覆盖守卫(活键跳过/孤儿回收)。真 DynamoDB 上全 13 维 + Porcupine + 列表属性测试全绿。升 redimo v2.6.2 |
| redimos **v1.31.0** | **事务 fence 实测被否、revert 回非事务 `IsLive`;寄存器线性化诚实化**(见 §10.3):v1.29.0 的 `IsLive` 守卫非原子仍偶发丢写,遂在 v1.30.0 试过 `redimo v2.6.4 DeleteMembersIfDead`(把死活检查+删成员放进同一 `TransactWriteItems`)。逻辑上消除丢写,但**真 DynamoDB 上引入更糟回归**:事务锁令并发/顺序 `SET` 的 `UpdateItem` 撞 `TransactionConflictException` 而失败(压测 151 次),`SET` 报错对 Redis 代理不可接受。故 **revert**:redimo 回无条件 `DeleteMembers`,异步删除器保留非事务 `IsLive` 尽力守卫(不让 `SET` 失败、比无条件删少抹,但不能消除 DEL-then-SET 丢写——彻底修需 per-incarnation epoch,超范围)。深挖确认**架构性分歧**:string 分体存储 + SET 非原子写 + 读路径非快照双读 ⇒ **并发/顺序 DEL+SET 下单键寄存器既不可线性化也不保证不丢写**,与既有「redimos 并发原子性 ≠ Redis 3.2」一致。诚实化:`TestRegisterLinearizable` 只跑 SET/GET(硬断言线性化,实测通过);DEL+SET 丢写不作断言、仅记录;`IsLive` 跳活由单测覆盖。回到 redimo v2.6.2 |
| redimos **v1.32.0** | **一致性检测再扩 6 维(K–P)+ 修 ZADD 标志缺口**(见 §10.2):新增 K 键生命周期/空即删、L 变更返回值/幂等、M SCAN MATCH 通配语义、N 位操作对拍、O 编码阈值不变性(兼分页压测)、P 类型覆盖/建键语义,全部对真 Redis 3.2 逐字节实测通过。维度 L **逮到真兼容缺口**:`ZADD` 不支持 `NX/XX/CH/INCR`(回 `-ERR syntax error`);已在 `handleZAdd` 实现四标志(NX/XX 门控、CH 计变更、INCR 返新分值/门控 nil、错误串对齐、重复成员按 Redis 顺序逐对计数),无标志走原快路径,`zadd_flags_test.go` 锁定。全集成 + 全单元全绿,无生产码回归 |
| redimo **v2.7.0** | **16-agent 审查 P1/P2 修复**:`pagedListItems`/`zGeneralRange` 负 `Query` Limit 下溢(>1MB list 的 LRANGE 全废)、ZINTERSTORE 首源 WEIGHT 未乘、`ZRANGE(start>0,stop<0)` 等分超返 + ZREMRANGEBYRANK 超删、ZRANK 返等分**最大**名次(改按分值计「之前」+ 等分组内逐字典序定位)、`MGET` 缺失键并到空串键碰撞(改 `TransactGetItems` 按请求序 keyed)。全套测试绿(含 -race) |
| redimo **v2.8.0** | **审查成本/正确性收尾**:新增 `BatchGET`(`BatchGetItem`、100/批分块 + UnprocessedKeys 重试;代理 MGET 的真批量,替逐 `GET` 扇出,非事务 `MGET` 更省)、`ZPOPMIN/ZPOPMAX count<=0` 空弹(原走 `zGeneralRange` 无界会清空整集)、`SISMEMBER` 只投影分区键(存在性检查不再拉整成员项)。`TestBatchGET` 真 DynamoDB 覆盖 present/missing/dup/>100 分块 |
| redimo **v2.8.1** / redimos **v1.34.0** | **结构性可读性重构(纯代码搬迁,零行为/API 变更)**。redimo:`sorted_sets.go`→`z_types/z_ranges/z_writes/z_aggregate.go`、`lists.go`(854)→`lists_encoding/paging/reads/writes.go`、`hashes.go`→`hashes_get/write.go`、`redimo.go`→`keys_encoding.go`(keyDef/itemDef/encodeSK/decodeSK/parseKey/parseItem)+`keys_expression.go`(expressionBuilder)、`members.go`→`members_batch.go`;抽出 `zBuildRangeCondition`(zGeneralCount/zGeneralRange 共享的 min/max 条件构造,逐字节一致)、`doBatchWrites`(batchDeleteKeys/batchPutItems 共享的 BatchWriteItem UnprocessedItems 重试环)、`dedupStrings`→`helpers.go`。redimos:`store.go`(2128)→按数据类型 8 文件(store_core/strings/hashes/sets/zsets/lists/scan.go)、`zsets.go`(1656)→zsets_add/rank/score/lex/store/remove.go、`strings.go`(1103)→strings.go+strings_rmw.go+strings_parse.go、`metrics.go`→+slowlog.go、`main.go`→+assembly.go;抽出 `loadMetaState`(4 个逐字节相同的 *State meta 加载器合一,四个改一行包装)+`writeScanReply`(S/H/Z-SCAN 回复合一)。**未合**:bit `byteRange`(闭区间)/`rangeBounds`(半开、且钳 end)/`rangeResultCount`(计数)返回形状与空哨兵不同 → 保留(合并有行为风险)。全程 16-agent 工作流(先分析后执行,两模块并行、每包 gofmt+build+vet 自检)。验证:两模块 build+vet;redimo 全数据结构/原语/dedup/audit 测试绿(排除运行时并发套件);redimos 全单元绿;**重构后代理对真 Redis 3.2 全差分套 A–P 逐字节全过(1024s)** |
| redimos **v1.33.0** | **升 redimo v2.8.0 + 52 条审查项收尾**(全量 16-agent 对抗审查,见 [[redimo-redimos-audit-2026-07]]):**P1 崩溃/DoS**——BITFIELD `#idx` 溢出 panic + 巨偏移 OOM、SETBIT 537MB 才拒、SRANDMEMBER 负 count 40GB 分配/panic(全加封顶 + 写前 `CheckValueSize`);per-command metrics + slowlog 接了线却从不记录(`ObservedDispatcher` 计时/计错/慢查询)。**P2 正确性**——SETRANGE 空值跳 WRONGTYPE、AUTH 常量时间比较、SET/SETNX 覆盖异类型**孤儿泄漏**(异步删除器 `IsLive` 守卫 + `SweepOrphans` 一见新 meta 即当活,故同步回收旧成员)、LRANGE/ZRANGE 集合 cap 按有效区间。**P2 成本**——LRANGE 走 redimo 有界 `LRANGE`、ZRANK 走有界 `ZRANK`、MGetStrings 走 `BatchGET`(zset 区间/计数因排他/±inf/等分序保留整集读,已注释权衡)。**P2 生命周期**——优雅关停 `server.Drain` 等在途命令(不丢在途 lazy-delete 入队)、sweeper 加抖动 `InitialDelay`(频繁重启也每生命周期扫一次)、deleter `IsLive` 错误计数 + metric、metrics 端口绑定失败改启动期致命。**P3**——EXPIRE/PEXPIRE 溢出不再删键、LINSERT 类型检查先于尺寸、INCRBYFLOAT/HINCRBYFLOAT 拒无穷增量、HMSET 奇参用 Redis 专属串、SINTER 按键序空短路。CI Go 钉 1.25.5 + 加真 Redis 3.2 集成 job;terraform 表 schema 修为 B 键 + skN LSI。全单元 + 差分套(LRANGE/MGET/ZRANK/list/encoding/zset 边界)对真 Redis 3.2 实测通过 |
| redimo **v2.8.2** / redimos **v1.35.0** | **R1:可观测性/韧性深化 + 测试 DX + 代码质量**("还能改进什么"路线图第一档,8 维分析后落地)。**ctx 贯穿**:每 store 方法经 redimo `WithContext(ctx)` 把取消/截止传到 DynamoDB(此前 ctx 被吞)。**指标深化**:命令指标加 `family`(string/hash/…,命令名的函数,零基数增)+ 错误计数加 `error_class`(WRONGTYPE/ERR/NOAUTH,连接层捕获错误码)。**每命令超时** `-command-timeout`:后端卡住的命令被取消而非挂住连接。**后端启动校验**(哨兵 GetItem 快速失败)+ **`/readyz` 反映后端健康**(缓存探针不健康返 503,LB 摘流量;`/healthz` 恒 200)。**DynamoDB 遥测**:新 `internal/ddbobs` AWS SDK 中间件 + `metrics.DynamoObserver` —— 每操作 SDK 尝试次数直方图(耗尽前的节流早警)、节流重试计数、消耗读/写容量单位(超 CloudWatch 表级的按操作归因)。**PII 安全结构化请求日志** `-request-log`(仅记命令名/参数数/大小/延迟/结果类,不记键值字节)。**负载卸载熔断** `-circuit-breaker-threshold`(选入):节流风暴时对后端命令快速失败(豁免 PING/AUTH/INFO)。**redimo**:zGeneralRange/zGeneralCount 分解为命名 helper、`doBatchWrites` UnprocessedItems 重试测试(hermetic smithy 中间件)、`doc.go` 包文档、13 个慢并发测试加 `-short`(全套 ~30s)。**redimos**:handleZAdd 分解(parseZAddFlags/fastPath/flagPath,行为保持)、集成测试 skip-vs-fail 门(`REDIMOS_REQUIRE_INTEGRATION=1` 令 CI 缺 env 时红,`-short` 快跳)、5 个 fuzz 目标(glob/ParseInt/ParseFloat/parseScore/parseScoreBound,不变量=不 panic)。验证:两模块 build+vet;全单元绿;**升级后代理对真 Redis 3.2 全差分套 A–P 逐字节全过**。**未做(留作 R1b 独立发版,依赖较重)**:OpenTelemetry 分布式追踪(命令 span + otelaws 后端子 span) |
| redimos **v1.36.0** | **全面维度审计后修补 A–P 维度不足**(把深化后的差分套跑全量、逐条闭真分歧):SETRANGE int64 偏移溢出崩溃、SELECT 绑定 [0,databases)、INCRBYFLOAT 字面 ±inf 视为合法增量(错在结果)、MSET/MSETNX 奇参回裸大写 `MSET`、SMOVE 源缺失先回 :0 再查 dest、LREM 负 count 幅值饱和、BITFIELD OVERFLOW FAIL 零填、GEOHASH/GEOPOS 缺失键回空数组、ZADD/ZINCRBY 非有限分数 `storeScore` 拒、parseScore 空串→0.0、**新实现 ZRANGEBYSCORE/ZREVRANGEBYSCORE `LIMIT`**。全套对真 Redis 3.2 全绿 3× |
| redimo **v2.9.0** / redimos **v1.41.0** | **🔑 幻影空成员根治(on-disk 编码分离)**。根因:值项 `sk=0x00` 与集合空成员 `encodeSK("")` 碰撞同一字节,SET-over-集合→DEL→重建时残留值项被读成幻影 `""` 成员。改法:`encodeSK("")`→`0x01`(空成员)、新 `valueItemKey()`→`0x00`(值项专属,仿 metaItemKey)、9 个集合读加 `isValueItem` 过滤、删/回收路径改按 raw 存储键删(`decodeSK(0x00)` 不再回编到 0x00,顺带修好 `#meta 0x02` 也漏删的潜伏 bug + 重写 DEL)。旧 String 数据不动(值项仍 0x00),唯一 on-disk 变动=空成员 0x00→0x01。**⚠️版本说明:此改动最初短暂发布为 redimo /v3(v3.0.0)+ redimos v1.37.0;因 v2 尚未发布、on-disk 无已部署数据需迁移,已按用户决定回并到 v2 线(redimo v2.9.0),不再升 v3——模块路径不影响 on-disk 格式,回并纯属版本号变更**。对抗 5-lens 验证 ship 零缺陷;redimos 撤掉 v1.36 的 handleDel 同步回收兜底,全 A–P 差分全绿 3× |
| redimos **v1.38.0** | **新维度 Q(RESP2 线级协议)+ 补 A–P 深度缺口**(纯测试,docker 3× 全绿)。Q:inline 命令、pipelining 回包序、零长 bulk vs 空 bulk、命令名+选项大小写不敏感、unknown-command 回文、协议错误帧(harness 加 `respConn.raw/rawReplies` + `eqRaw/eqPipeline/eqRawFresh`)。深度:E(TTL 跨命令保留/清除)、L(变更返回值)、A(纯字符串命令 WRONGTYPE 先于操作)、B(非整数解析)、C(MGET 混合态)、D(int64/反转区间)、H(逐命令多 DB 隔离)、P(类型覆盖)、F/G/N(空集合/二进制/位运算边)、S(21 条被拒命令契约:一等错误 + 连接存活)。**逼出 §4.4 的 redcon 超大帧 DoS** |
| redimos **v1.39.0** | **新维度 AC(原子性/并发)——重测当前版本的真实并发保证**(纯测试,docker 2×+全绿)。确认原子路径精确(不同成员 SADD/HSET/RPUSH、INCR);**HINCRBY 重测=现完全原子**(DynamoDB `ADD`,32 并发不丢,推翻早期「丢 87%」老版数);刻画既定分歧(§4.2):并发同成员 SADD → SCARD(cnt) 高于真实基数(存储 SET 仍对)、并发 list RMW → LLEN vs 实际元素背离。净结论:**存储内容并发下正确,O(1) 计数 cnt 是近似的** |
| redimo **v2.9.0** / redimos **v1.41.0** | **🔑 cnt 计数漂移根治——AC 维度里唯一「可完全修 + 有真实影响」的项收口**。根因:`SADD`/`SREM` 从**写前 BatchGetItem 存在性快照**推「新增/删除数」(redimos 据此对 `meta.cnt` 做原子 `ADD`),并发**同元素**下多连接各读陈旧快照、各记一次 → `SCARD` 高于(SADD)/低于(SREM)真值;存储内容一直正确,仅计数漂移。修:**每个单元素计数写改条件写**——SADD=`PutItem attribute_not_exists`、SREM/HDEL/ZREM=`DeleteItem attribute_exists`,DynamoDB 原子+串行判定,恰一个赢(其余 `ConditionalCheckFailed`);HSET/ZADD 早已用 `ReturnValue ALL_OLD` 精确故不动。`*STORE` 走新 `saddUncounted` 保留批量写快路;删掉旧 `membersPresent` 快照。**为何用条件写而非 ALL_OLD 删**:条件判定在真 DynamoDB 与 DynamoDB Local 同分区高争用(#meta 计数器)下都原子,而 ALL_OLD 在本地模拟器会被 race(实测 48 并发同成员 SREM 有 12 个各报删一次)。on-disk 项形态不变、无迁移。**实测 48 并发同成员 SADD/SREM/HDEL/ZADD/ZREM 均 winners=1、SCARD/HLEN/ZCARD=1**,redimo 全测 + redimos 全差分(docker)全绿 |
| redimos **v1.42.0**(redimo 不动 v2.9.0) | **🔍 深入对抗式再评估找出并修 6 个「可修·非平台受限」的对齐分歧**(6-finder 工作流,含一个专门质疑「§4 平台受限是否真不可修」的反方律师;逐条对真 `redis:3.2` docker 实证):**①亚秒 TTL 瞬时删键**——`PEXPIRE 200`/`PSETEX 200`/`SET PX 300` 曾整秒截断到 0→键立即消失,现 `msDeadlineToSec` 把正的亚秒 deadline 抬到 `now+1`(键存活;PTTL 仍秒粒度);**②过期异类型键误回 WRONGTYPE**——对逻辑过期但未回收的键做 `SADD`/`INCR` 等裸 `EnsureType` 写曾回 WRONGTYPE,现 `ensureTypeExpiring` 把逻辑过期键当不存在(WRONGTYPE 时 Load+IsExpired→清理重建),对齐 Redis expire-if-needed;**③ZADD 超 Number 域撕裂写**——有限但 >DynamoDB Number 域(1e126..1e308)的分数曾穿透后端回误导性 `backend error` + 多对 ZADD 撕裂(成员落库但 ZCARD=0),现 `storeScore` 提前确定性拒(`errScoreOutOfRange`,无撕裂,兑现 §4.1 承诺);**④GEORADIUS COUNT 非最近-N**——带 COUNT 无 ASC/DESC 曾返回 geohash 序任意 N,现强制距离升序=最近 N(对齐 redis geo.c);**⑤SMOVE src==dst 丢 TTL**——同键曾走 SREM+SADD 删/重建、丢 TTL,现短路 no-op 保 TTL;**⑥SET EX/PX 溢出造 bogus 键**——超大过期时间曾 int64 溢出→bogus 永久/负 TTL 键,现 `sec/msExpiryEpoch` 溢出→确定性即刻过期(不复刻 Redis C-UB wrap,见 §4.6)。修复触及 redimos 命令层(redimo 不动)。全绿:redimos 全单元(+新 `ttl_subsecond_test`)+ 全 A–P/Q/AC/S 差分 + 新 `alignment_fixes_test`(docker)。**结论:此前尚未达平台极限;这 6 项修完后,8-lens 对抗挑战确认 §4 残余分歧为真·平台/架构受限**(仅新增 2 条 redcon inline 线级分歧,见 §4.4) |
| redimo **v2.10.0** / redimos **v1.43.0** | **🔧 过期键接管做「对」+ 补 v1.42.0 ② 漏掉的同类型分支(在 redimo v2 线上,不升 v3)**。发现 v1.42.0 的 ②（过期异类型键→WRONGTYPE）**只修了「异类型」一半**:它靠「EnsureType 回 WRONGTYPE 时再 Load 清理重建」,而**过期的同类型键** EnsureType 因 `#t=:expected` **成功**(不看 exp)、根本不回 WRONGTYPE→恢复逻辑不触发,结果**写被吞**（实测:SET 过期后 `SADD` 之→`SCARD` 仍 0，Redis 该起新集合=1）。**根治=redimo 新增原子原语 `EnsureTypeExpiring`**：一条条件写走快路 `attribute_not_exists(#t) OR (#t=:expected AND (attribute_not_exists(#exp) OR #exp>:now))`（不存在/存活同类型→建或加），条件失败（同类型已过期 or 异类型）回退 `CreateTypeIfAbsent`（`#exp<=:now` 原子夺取、重置 cnt/exp），返回 `tookOverExpired`。redimos `ensureTypeExpiring` 改调它 + 夺取时 `DeleteMembers` 回收旧化身残留成员——**热路径零额外 Load，异类型与同类型过期两种都原子对齐 Redis expire-if-needed**。**这是 redimo 改动、落在 v2 线（v2.10.0），非 v3**。测试:redimo 新增 `TestEnsureTypeExpiring`(6 例:不存在/存活同类型/存活异类型/存活异类型+未来 TTL/过期异类型/过期同类型)、redimos 集成 `TestFixExpiredKeyTypeTakeover` 补同类型分支。redimo 全测 + redimos 全差分 docker 全绿 |
| redimos **v1.44.0**(redimo 不动 v2.10.0) | **🔍 第三轮深评:6-finder 工作流找出并修 7 个边角对齐分歧(含前几轮修复的「完整性漏网」)**,逐条对真 `redis:3.2` docker 实证:**①浮点解析 strtod 兼容**——Go `strconv.ParseFloat` 接受下划线分隔符 `1_000`(Redis 拒)、拒十六进制整数 `0x10`(Redis 受,=16);现 `ParseFloat` 与存储侧 `parseStoredFloat` 都:含 `_` 即拒 + `0x` 无 `p` 指数补 `p0` 后解析(命令实参与已存值两个入口都修);**②EXPIRE/PEXPIRE/EXPIREAT 溢出**——`fix⑥` 之前只修了 SET EX/PX/SETEX,EXPIRE 家族仍用 `addExpiryClamp` 钳到远期→键永不过期(与 Redis 反),现改走 `secExpiryEpoch`/`msExpiryEpoch`(ms 域溢出→即刻删,对齐 Redis;`addExpiryClamp` 已删);**④BITPOS 缺失键 vs 空串**——缺失键=NULL 对象在最前 `bit==0?0:-1`(忽略 start/end),存在的空串走空范围回 -1(两个症状都修);**⑤glob `[` 类末尾裸反斜杠**——不再误命中字面 `\`(`[a\` 对成员 `\` 回不匹配,对齐 stringmatchlen);**⑥SPOP 负 count 文案**——回 3.2 的 `index out of range`(非 5.0+ 措辞)。测试:新增 `round3_fixes_test.go` + `ttl` 单测更新。**未修(记录)**:ZINCRBY/ZADD-INCR 的**累加结果**超 Number 域(如 9e125+9e125=1.8e126)回通用 backend-error 而非确定性拒——超边界 ultra-edge(§4.1);**GETRANGE 双负越界**(`-100 -200`→"" vs redimos "h")——Redis 3.2 该处 C 代码对「两端都极负」的结果不自洽(`0 -200`→"h" 但 `-100 -200`→""、`0 <MinInt64>`→"h",同样钳到 [0,0] 却结果不同),无法干净复刻(试修会破坏差分已测的 `0 MinInt64` 例),记录不修,`storeScore` 只校验输入分数域,结果域留后端;多字段 HSET 是 §4.6 有意超集不改。redimos 全单元 + 全差分(docker)全绿 |
| redimos **v1.45.0**(redimo 不动 v2.10.0) | **🔍 第四轮深评:18+7-lens 对抗验证工作流(finder→怀疑式 cull→真 `redis:3.2` oracle 逐条字节实证)找出并修 22 个可修·非平台受限分歧。** ①**整数解析 strtod/string2ll**——SCAN/HSCAN/SSCAN/ZSCAN 的 `COUNT`、BITCOUNT/BITPOS 的 start/end、SETBIT/GETBIT/BITFIELD 的 bit 偏移、BITFIELD 的 SET/INCRBY 值与类型位宽,全从 `strconv.Atoi`/`ParseInt`/`big.Int.SetString` 换成 `ParseInt`(string2ll):拒前导 `+`、拒前导零、拒 int64 溢出(旧代码静默回绕);②**LPUSHX/RPUSHX arity** −3→3(3.2 只收单值,多值→wrong-number-of-arguments,非多推);③**SET 重复标志松散循环**——重复 `NX`/`XX` 幂等接受、重复 `EX`/`PX` 末值胜、EX/PX 值只在循环后校验一次(`EX abc EX 10`→OK)、真正 EX↔PX 冲突才 syntax error;④**ZADD XX/类型检查序**——`XX`(及 `XX INCR`)在活异类型键回 WRONGTYPE(类型检查先于 XX-on-missing 短路,分数解析仍先于类型错以保 Redis 优先级);⑤**分数区间前导空白**——`ZRANGEBYSCORE " 1" 5` 按 strtod 跳前导空白视 1.0(而 ZADD 分数走 getDoubleFromObject 仍拒前导空白;尾随/全空白仍拒);⑥**错误文案/解析序**——GEO(负半径 `radius cannot be negative`、`COUNT must be > 0`、`need numeric radius`、`inf` 坐标按 C `%f` 非 Go `+Inf`、GEOADD 奇三元组提示、**GEORADIUS(BYMEMBER) 查表优先**:缺失键→`*0`、活异类型→WRONGTYPE 均先于任何坐标/半径解析)、ZUNIONSTORE/ZINTERSTORE `WEIGHTS` 非浮点回 `weight value is not a float`、ZRANGEBYLEX `LIMIT` 非整回 not-integer、CONFIG 未知子命令回子命令错(保留 CONFIG GET 探针桩)、PFDEBUG 拆「未知子命令」与「参数数错」两文案、BITPOS 非整 bit 参回 not-integer、BITCOUNT 参数数校验移到查表后(缺失键→:0、异类型→WRONGTYPE 优先于 syntax);⑦**类型检查先于解析**——INCRBYFLOAT 活异类型键先回 WRONGTYPE(readCurrentString 非创建式检查;HINCRBYFLOAT 经查证 3.2 本就解析先于查表,故不动)、HSCAN/SSCAN/ZSCAN 类型检查移到选项解析之前;⑧**超大成员 no-op**——SISMEMBER/SREM/SMOVE 对无法存储(sort key>1024B)的成员回 :0(不再让超限 SK 抵达后端回误导性 backend-error);⑨**幻影 `#meta` 字段/成员根治**——`store_hashes.HGetAll`/`store_sets.SMembers` 曾按**解码后字符串** `field==redimo.MetaSK` 二次过滤,而 fork 早已按 **sort-key 前缀 0x02** 排除真 meta 项→用户字面 `#meta` 字段/成员被误删(HGET 能取但 HGETALL/HKEYS/SMEMBERS 丢,数据丢失级);删掉冗余字符串过滤即根治;⑩**PFCOUNT/PFMERGE 估计器**——从 Ertl-2017(`hllSigma`/`hllTau`,Redis 4.0 才引入)换回 **Redis 3.2 遗留估计器**(调和均值 + LINEARCOUNTING + 偏差修正多项式,截断非四舍五入),对同寄存器各基数逐一与 `redis:3.2` 相等(旧版 N=1000 差 1);⑪**ZADD `NX XX` 无对**——对数校验先于 NX/XX 冲突→回 syntax error。测试:新增 `round4_fixes_test.go`+`round4b_fixes_test.go`(逐字节对 oracle)+`zsets_score_domain_test.go`(域拒单测)。**未修(记录,均对齐地板/平台)**:**INCRBYFLOAT 长双精度域**——3.2 用 80-bit long double(strtold,域达 ~1.19e4932),`1e309`/`1e400` 被接受;redimos float64(域 ~1.8e308)拒为 `not a valid float`——见 §4.1(需 big.Float + 复刻 long-double 舍入,成本高、纯 ultra-edge,接受不修);**glob `[^c]*` 匹配空串**——Redis 3.2 stringmatchlen 对空串**不自洽**:`[^c]*` 匹配 `""` 但 `[a-z]*`/`?*` 不匹配(负类+星特例,同 GETRANGE 属 C 控制流意外),无法干净复刻,记录不修——见 §4.5。redimos 全单元 + 全差分(docker)全绿,3 轮 |
| redimos **v1.46.0**(redimo 不动 v2.10.0) | **🔍 第五轮深评:11-lens 对抗验证工作流(含专门的「round-4 修复回归审计」lens)找出并修 8 个可修分歧——其中 2 个正是**前轮修复自身的完整性漏网**。** ①**十六进制小数浮点 `0x1.8`**——round4 的十六进制救援 `parseHexNoExp`/`parseHexNoExpStored` 只救**整数**(`0x10`→16)、遇 `.` 即 bail,而 glibc strtod 也接受**无 `p` 指数的十六进制小数**(`0x1.8`→1.5、`0x.8`→0.5);现两处只在已含 `p`/`P` 时 bail,否则补 `p0` 再解析——覆盖每个浮点入口(ZADD/ZINCRBY 分数、ZRANGEBYSCORE/ZCOUNT 界、INCRBYFLOAT/HINCRBYFLOAT 增量+已存值、GEO 坐标/半径、WEIGHTS);②**分数区间界溢出 `1e400`**——区间界**从不落库**,Redis zslParseRange 用 strtod 把超 float64 域的量级**饱和成 ±inf** 并接受(`ZRANGEBYSCORE z 1 1e400`→全返、`ZCOUNT z -inf 1e400`→全计),redimos 曾回 `min or max is not a float`;`parseScoreBound` 现在 parseScore 失败后用 `saturateOutOfRangeFloat`(strconv 的 ErrRange 饱和值)恢复——而 **ZADD 存分数 1e400 仍确定性拒**(§4.1 平台域,两侧一致);③**列表元素大小上限**——列表元素存 DynamoDB **value 属性**(位置在 `skN`),redimo 里 `element=listElement(items[0][vk])`,故上限应是 value 域(~390KB)而非成员名域(1KB);RPUSH/LPUSH/LPUSHX/RPUSHX/LSET/LINSERT 的 `guard.CheckWrite` 从「元素当成员名槽」改到「元素当值槽」→2KB 元素现可存(对齐 Redis);④**BITCOUNT 空串+非整界**——`SET E ""; BITCOUNT E 0 abc` 曾短路 :0(空串检查在解析前),现**先解析两个界**(非整→not-integer)再判空;⑤**BITCOUNT 双负钳位**——`BITCOUNT k -100 -200` 曾钳到 [0,0] 计 byte0=:4,现加 Redis 的**预钳守卫** `if start<0 && end<0 && start>end → :0`;⑥**AUTH 失败去认证**——AUTH 密码错时 `SetAuthed(false)`(Redis authCommand 置 `authenticated=0`):**已认证会话遇错误 AUTH 会被撤销**(后续命令回 NOAUTH),非仅拒本条;⑦**NOAUTH 门序**——`Router.Dispatch` 重构对齐 processCommand:**QUIT 特判**(先于查表/arity/auth,任意参数数回 +OK 并关连)→**查表+arity**(未知命令/参数数错先于 NOAUTH 上报)→**NOAUTH 门**;⑧**QUIT 额外参数**——`QUIT foo`→+OK 并关连(特判在 arity 之前),非 arity 错。测试:新增 `round5_fixes_test.go`(逐字节对 oracle)+ `connection_test.go` 三个 auth 序单测(用 requirepass 场景);auth 三项另用真 requirepass `redis:3.2`(:6391)+ requirepass 代理(:6381)raw-RESP 逐条实证。**未修(平台)**:SADD/HSET/ZADD 存**>1023B 成员/字段**——DynamoDB sort key 上限 1024B、成员=前缀1B+名,故 Redis 能存 2KB 成员而 redimos 不能(§4.1 SK 域,写路径平台限;no-op 读已回 :0)。redimos 全单元 + 全差分(docker)全绿。**趋势:round5 收成(8)少于 round4(22)、且 2/8 是「修复的完整性漏网」——长尾在收窄,但「回归审计」这一 lens 证明每轮修复仍会留缝,值得每轮自审** |
| redimos **v1.47.0**(redimo 不动 v2.10.0) | **🔍 第六轮深评:11-lens(含「round-5 修复回归审计」lens)找出并修 10 个分歧——回归审计又逮到 1 个前轮修复的漏网(HELLO)、超大成员 no-op 补齐哈希/zset 两族。** ①**INCRBYFLOAT/HINCRBYFLOAT 回复格式**——`formatRedisFloat` 曾用 Go 最短往返形式(`'f',-1`),微小量级打出 >17 位小数(`1e-20`→`0.00000000000000000001`);Redis 3.2 用 `ld2string(LD_STR_HUMAN)`=`%.17Lf`+去尾零(**17 位固定小数**,非最短):`1e-20`→`0`、`9e-18`→`0.00000000000000001`;改为 `%.17f`+trim(回复与落库值一致);②**HELLO 在 requirepass 下(round-5 漏网)**——round-5 的 NOAUTH 门序重构假设「查表命中的都是真 3.2 命令」,但 HELLO 是**唯一注册了却不存在于 3.2** 的命令(注册只为伪造 unknown-command 回复给 go-redis v9/redis-py 做 RESP2 回退信号);unauth+requirepass 下 HELLO 曾回 NOAUTH 吞掉了该信号,现豁免于门(真 3.2 lookupCommand 对 HELLO 返 NULL、unknown-command 先于 auth 检查);③**超大字段/成员 no-op 补齐哈希/zset**——round-4 的 `memberStorable` 短路只盖了 set 族;HGET/HMGET/HDEL/HEXISTS/HSTRLEN、ZSCORE/ZRANK/ZREVRANK/ZREM 对 >1023B 字段/成员曾把超限 SK 打到后端回 backend-error,现回 nil/:0(Redis「不存在」);④**成员写守卫差一修正**——`MaxNameSize=1024` 曾放行恰 1024B 成员→SK=1025B>DynamoDB 上限→误导性 backend-error;新增 `guard.MaxMemberNameSize=1023`(键名仍 1024,分区键预算充足),恰 1024B 成员现回干净确定性的 `value exceeds backend limit`(**与 Redis 能存仍属 §4.1 平台分歧,但错误可判**);⑤**类型检查先于大小守卫**——LPUSH/RPUSH(`ensureTypeExpiring` 提前)、APPEND/SETRANGE(`rmwString` 曾丢弃读回的 wrongType 标志、compute 回调里的大小守卫先跑,现 wrongType 先行返回 `meta.ErrWrongType`):活异类型键+超大值现回 WRONGTYPE 非 size 错;⑥**探针桩子命令错误对齐**——SLOWLOG(未知子命令或 GET/LEN/RESET 参数数错→`Unknown SLOWLOG subcommand or wrong # of args. Try GET, RESET, LEN.`,含 per-子命令 arity)、COMMAND(未知子命令/COUNT 带多余参→`Unknown subcommand or wrong number of arguments.`;bare/COUNT/INFO/GETKEYS 保留良性桩)、CLIENT(未知子命令如 5.0+ 的 ID、GETNAME/SETNAME 参数数错→`Syntax error, try CLIENT (LIST | KILL | GETNAME | SETNAME | PAUSE | REPLY)`;SETNAME 名字含空格/控制字符→`Client names cannot contain spaces, newlines or special characters.`,字符集校验 `'!'..'~'`;LIST/KILL/PAUSE/REPLY 保留 +OK 桩)、CONFIG(per-子命令 arity 对齐 configCommand badarity:GET=3/SET=4/RESETSTAT·REWRITE=2,错→`Wrong number of arguments for CONFIG <sub>` 原样回显子命令)。测试:新增 `round6_fixes_test.go`(逐字节对 oracle)+ `TestHelloUnauthGetsUnknownCommand` 单测 + guard 边界测试改 `MaxMemberNameSize` + SLOWLOG 单测更新。全单元 + 全差分(docker)全绿。**趋势:round6 收成(10)与 round5(8)持平,其中回归审计 1 个、「同根因跨族补齐」4 个(哈希/zset no-op)、探针桩 4 个——功能面新 bug 已断流,产出集中在「前轮修复的完整半径」与「有意桩的错误路径」** |
| redimos **v1.48.0**(redimo 不动 v2.10.0) | **🔍 第七轮深评:11-lens(含「round-6 修复回归审计」lens)修 12 个分歧,并**首次补齐一个真功能缺口(GEO STORE)**。** ①**🌟 GEORADIUS/GEORADIUSBYMEMBER STORE/STOREDIST 实现**——3.2 本就支持(此前 redimos 回 syntax error 属功能缺口):STORE 把命中成员按 geohash 分值写目标 zset、STOREDIST 写距离(按查询单位),回写入数;空结果删目标回 :0;STORE 与 WITHCOORD/WITHDIST/WITHHASH 互斥→`STORE option ... not compatible ...`;`GEORADIUS_RO`/`GEORADIUSBYMEMBER_RO` 禁 STORE→syntax error;逐字节对 oracle 验(STORE 分值精确;STOREDIST 分值差 17 位=float64-vs-long-double 精度地板 §4.1)。②**LINSERT/LSET no-op 先于大小守卫**——LINSERT 先扫 pivot(缺失回 :-1)、LSET 先判索引域(越界回 index out of range),再判值大小;超大值+缺失 pivot/越界索引现回 :-1/index-error 非 size 错。③**BITFIELD 类型检查先于大小守卫**——把 `CheckValueSize` 移进 rmwString 回调(在 WRONGTYPE 检查之后):活异类型键+超上限偏移回 WRONGTYPE。④**BITFIELD 偏移界改为「仅偏移<2^32」**(非 offset+width)——`GET u8 4294967295`/`#`形式在 2^32 前最后 width 位现有效(读越界回 0),对齐 getBitOffsetFromArgument(超上限写仍被值大小守卫拦=平台)。⑤**ZUNIONSTORE/ZINTERSTORE 源类型检查先于 WEIGHTS/AGGREGATE 解析**——异类型源+坏 WEIGHTS 回 WRONGTYPE 非 weight-not-a-float。⑥**GEO 成员读 no-op 补齐**(round-6 跨族补齐的延伸)——GEODIST/GEOPOS/GEOHASH/GEORADIUSBYMEMBER 对 >1023B 成员经 `memberPos` 回 nil/decode-fail(曾 backend-error)。⑦**ZADD NX/XX/CH flag 路径超大成员**(v1.47④ 漏网,只修了 fast/incr 路径)——把 `guard.CheckWrite` 提到 ZScore 循环前:超大成员回确定性 `value exceeds backend limit`(而非 backend-error;与 Redis 能存仍属 §4.1 member-SK 平台分歧)。⑧**CLIENT LIST/KILL/PAUSE/REPLY arity 门**(round-6 桩修 ⑥ 漏网)——按子命令 argc 门控:LIST==2/PAUSE==3(超时须整数,否则 timeout-not-int)/REPLY==3(on/off/skip,否则 syntax error)/KILL>=3;错则回 CLIENT 语法错(有效 LIST 仍 +OK 桩=§4.5)。⑨**未知命令回显 CRLF 净化**——`ErrUnknownCommand` 把命令名里的 `\r`/`\n` 映射为空格(对齐 Redis sdsmapchars),防注入客户端字节破坏 RESP 单行错误帧。测试:新增 `round7_fixes_test.go`(逐字节对 oracle,含 GEO STORE 全套)。**未修(平台,§4.1)**:超大**键名**(>~2046B,超 DynamoDB 分区键上限)的 EXISTS/TYPE/DEL/TTL 等回 backend-error 而非 absent——与成员-SK 同类平台限,但键>2046B 极病态、涉 8 个 handler,记录不修。**趋势:round7 收成(12)略高于 round6(10),因含 GEO STORE 这个真功能补齐 + 回归审计又逮 3 个前轮漏网(ZADD flag/CLIENT arity/LINSERT-LSET)——回归审计 lens 连续第 3 轮是最高产角** |
| redimos **v1.49.0**(redimo 不动 v2.10.0) | **🔍 第八轮深评:9-lens(含「round-7 修复回归审计」+ 新增「命令表完整性」lens)修 5 个可修分歧,并首次逮到「前轮修复方向本身过度」的过修回归。** ①**🌟 HSET arity −4→4(命令表完整性缺口,类似上轮 GEO STORE)**——Redis 3.2 `HSET` 精确 arity 4(单 field/value 对),多字段 `HSET k f1 v1 f2 v2` 是 4.0+ 扩展;redimos 曾注册 -4、静默多写并回计数(一个应报错的命令写入了数据),现精确 4→多字段一律 arity 错误(两个 finder 独立命中、均已 live 对拍)。②**INCRBYFLOAT/HINCRBYFLOAT 格式回归修正(round-6 的 `%.17f` 过度纠偏)**——round-6 为对齐 long-double `%.17Lf` 把格式从最短往返改 `%.17f`,但 **float64 的 `%.17f` 在第 17 位打出二进制噪声**(`0.1`→`0.10000000000000001`、`3.3`→`3.29999999999999982`、`100.001`→`100.00100000000000477`),而 Redis 的 long-double 误差落在 17 位小数之外、去尾零得干净短形式;改为**混合策略**——最短往返形式优先(复刻所有常用人类小数),**仅当最短形式小数位 >17(亚 1e-17 量级)才退回 `%.17f`+trim**(保 `1e-20`→`0`、`9e-18`→`0.00000000000000001` 的 17 位舍入);逐字节对 oracle 验常用小数(0.1/0.3/3.3/100.001/3.14159/-0.1/HINCRBYFLOAT)全对。残留仅 3 个真 float64-vs-long-double 地板(§4.1):`5e-18`(17/18 位小数舍入边界,long double→`0` vs float64→`0.00000000000000001`)、**累加漂移**(`0.1×3`=float64 `0.30000000000000004` vs long double `0.3`)、**>17 有效位噪声**(`1234.5678`→long double `...79999999999999997`)。③**DECRBY key −9223372036854775808 值相关判定 + 去自造文案**——redimos 曾对 decrement=MinInt64 无条件回**自造** `ERR decrement would overflow`(3.2 根本无此文案);Redis 3.2 把 decrement 取负(C 里 `-MinInt64` 回绕成 MinInt64)=`INCRBY MinInt64`,据**当前值**判(`0`→MinInt64、`5`→…803、`-1`→`increment or decrement would overflow`);删特判、直接 `incrBy(-n)`(Go 一元负回绕同 C),值判定与 INCRBY 精确一致;删 `resp.ErrDecrOverflow` 常量。④**CLIENT PAUSE 负超时(round-7 ③ 漏网)**——round-7 只校验整数性,负值被当合法超时回 +OK;现负毫秒回 `ERR timeout is negative`(对齐 getTimeoutFromObjectOrReply)。⑤**CLIENT KILL 空参(argc2)文案(round-7 arity 门副作用)**——round-7 把 kill 门设为 `argc>=3`,`CLIENT KILL`(argc2)落到 default 回了 CLIENT 用法长文案;3.2 clientCommand KILL 分支 argc==2 回通用 `ERR syntax error`,现 argc==2 短路回 `resp.ErrSyntax`。**⚖️ 验证驳回 2 个 finder 误报**(体现「幸存者须 oracle 实证」的价值):finder 另报 `OBJECT` arity 3→-2、`DEBUG` arity -1→-2,经真 `redis:3.2` 逐字节实证**均驳回**——OBJECT 的 2-token/4-token 在 3.2 objectCommand 本就回 arity 风格错误(`wrong number of arguments for 'object'`),redimos 现 arity=3 已逐字节对齐,改 -2 反会把它们送进 `errObjectUnsupported` 造**新**分歧;`DEBUG`(bare)在 3.2 回 `You must specify a subcommand for DEBUG...`(非 arity 错),改 arity 也不对齐,且 DEBUG 整体属 §4.5 拒绝命令。测试:新增 `round8_fixes_test.go`(逐字节对 oracle)+ 单测更新(HSET 单字段/多字段拒、DECRBY MinInt64 值判定)。全单元 + 全差分(docker,55.7s)全绿,零回归。**趋势:round8 收成(5)少于 round7(12);构成=1 个命令表完整性缺口(HSET arity)+ 1 个前轮修复的过度纠偏(round-6 INCRBYFLOAT 格式)+ 2 个 round-7 CLIENT 漏网 + 1 个自造文案。回归审计 lens 连续第 4 轮高产,且**首次逮到的不是「漏网(修少了)」而是「过修(修过头)」**——修复的方向性错误也在回归审计射程内** |
| redimos **v1.50.0**(redimo 不动 v2.10.0) | **🔍 第九轮深评:8-lens(**新增全命令表 arity 审计** lens——round-8 的 HSET −4→4 就是这条线,系统扫尽)修 4 个可修分歧。arity 审计对 173 条已注册命令逐条比对 3.2 命令表,**审计基本干净**(仅带出 WAIT 桩的参数校验缺失)——说明 round-8 的 HSET 修复后 arity 面已基本对齐。** ①**🌟 HINCRBYFLOAT inf/-inf 被误拒(3.2 真实语义不对称)**——Redis 3.2 的 hincrbyfloatCommand **缺少** incrbyfloatCommand 那条 `isnan/isinf` 结果守卫,故 `HINCRBYFLOAT k f inf`→存 `inf`、`-inf`→`-inf`、`inf+(-inf)`→存 `-nan`(哈希字段值本就以字符串存,可无损往返);而 INCRBYFLOAT 确实拒 inf(两端一致)。redimos 曾在 store_hashes 复用了 INCRBYFLOAT 的守卫误拒——现仅 HINCRBYFLOAT 去守卫 + `formatRedisFloat` 补非有限值(`+Inf`→`inf`/`-Inf`→`-inf`/`NaN`→`-nan`);`parseStoredFloat` 仍拒读回 nan(镜像 3.2 string2ld,故对 `-nan` 字段再 HINCRBYFLOAT 两端都错),INCRBYFLOAT 守卫保留。②**GETRANGE 双负越界(推翻 v1.44.0「不可修」结论)**——`GETRANGE "hello" -100 -200`→3.2 回 `""`(getrangeCommand 的前置守卫 `start<0 && end<0 && start>end` 在归一化前触发),redimos 曾 clamp-then-compare 回 `"h"`。v1.44.0 试修破坏 `0 <MinInt64>` 是因用了 clamp-based;**正确修法是照抄 Redis 的前置守卫**——它以 `start<0` 为条件,provably 不碰任何 `start>=0`(`0 -200`→h、`0 MinInt64`→h)或 `start<=end`(`MinInt64 MinInt64`→h、`MinInt64 -1`→hello)用例,逐字节对 oracle 8 例验证通过。③**WAIT 参数校验缺失**——stub 曾丢弃两参一律回 `:0`;3.2 waitCommand 先校验 numreplicas(非整→`value is not an integer or out of range`)再校验 timeout(非整→整数错、负→`timeout is negative`);现补前置校验(桩仍回 `:0`,与 round-8 CLIENT PAUSE 同模式)。④**SCAN 游标前导 `+`**——`SCAN +0` 曾回 `invalid cursor`;3.2 parseScanCursorOrReply 用 strtoul 容忍单个前导 `+`(`+0`==`0`);新增共享 `parseScanCursor` helper(容忍 `+`、仍拒前导空白/裸符号/负数)统一 SCAN/HSCAN/SSCAN/ZSCAN 四处(负游标回绕受不透明游标平台限,不复刻)。**deferred/未修**:ZINCRBY/ZADD INCR 的**结果**超 Number 域(如 `9e125+9e125`)时泄漏 `backend error` 而非 ZADD 那样的干净 `value is out of range`——值本身是 §4.1 域限(oracle 回 `1.8e+126`、proxy 存不下,修了也不 byte-match),纯 ultra-edge 错误形状,保持 §4.1 记录;COMMAND COUNT 桩回 `:0`(返 173≠3.2 的 176,§4.5 桩)。测试:新增 `round9_fixes_test.go`(HINCRBYFLOAT/WAIT/GETRANGE 逐字节)+ `scan_cursor_test.go`(parseScanCursor 单测)。全单元 + 全差分(docker,67.3s)全绿,零回归。**趋势:round9 收成(4)≈round8(5);arity 审计 lens 首轮即证 arity 面已基本干净(HSET 后无新 arity 缺口),产出转向 3.2 的**语义不对称**(HINCRBYFLOAT vs INCRBYFLOAT 对 inf)与**推翻旧「不可修」结论**(GETRANGE,证明「平台地板」标签也需定期用真源码复核)** |
| redimos **v1.51.0**(redimo 不动 v2.10.0) | **🔍 第十轮深评:6-lens,**新增 pika-migrate 迁移兼容维度**(3 lens:被拒写命令 / 命令形态回归 / Pika-vs-3.2 语义)+ round-9 回归 + 2 边角。修 3 个代码分歧 + 大批 stale 文档纠正与迁移限制文档化。** ①**ZINCRBY/ZADD INCR 结果超 Number 域(重估 round-9 的 defer,用户点名)**——超域时曾泄漏 `backend error, retry later`(把**永久性**域违规误报成**可重试**→带重试逻辑的客户端死循环),而 ZADD 直接路径 round-7 已回干净 `value is out of range`。修:`store.ZIncrBy` **复用它本就会做的那次 `ZSCORE`**(此前把分数丢弃只留 found),留下旧分数、预检 `old+delta` 域、超域在原生 ADD 前回 `ErrScoreOutOfRange`(**零额外 I/O**),旧分数保留无撕裂,与 ZADD 路径一致。②**🌟 空串浮点解析(pika 维度逼出的跨维度共享真 bug)**——Redis strtod 把空串 `""` 当 `0.0`;redimos 的 `parseScore` 早已补空串→0,但**共享的** `ParseFloat`(args.go)与存储层 `parseStoredFloat` 没跟上→`INCRBYFLOAT`/`HINCRBYFLOAT`/`GEOADD`/`GEORADIUS` 对空串报错。两处根修(仅 exact `""`→0;单空格与整数路径 `INCRBY`/`HINCRBY` 仍拒,与 string2ll 一致)。**pika 维度真影响**:全量 `SET k ""` 后 binlog 转发的 `INCRBYFLOAT k <delta>` 曾被静默丢→迁移计数漂移,现零丢失。③**SCAN `-0` 游标(round-9 漏网)**——round-9 的 `parseScanCursor` 只剥前导 `+`;3.2 strtoull 也收前导 `-`,`-0`/`-00` 回绕为 0=合法起始/终止游标,现接受;`-1`/`-N` 仍拒(映射非零不透明游标,平台限)。统一 SCAN/HSCAN/SSCAN/ZSCAN 四处。**⚖️ 记录不修**:TTL `SET EX`/`SETEX` 溢出(`SET EX 9223372036854775` 秒 3.2 保留、redimos 删)——是 Redis **C-UB 区**(实测 `SET EX 9300000000000000` oracle 竟 `EXISTS 1`,与 finder 阈值模型矛盾),且 round-2/v1.42.0 已**有意**决定 SET-EX 溢出=确定性即刻过期(§4.6),redimos 删是一致行为、不追随 C-UB;`COMMAND COUNT`=`:0`(命令集结构性不同、返 173≠176 似是而非,入 §4.5 有意不做)。**pika-migrate 兼容维度产出=以「真实迁移负载视角」复核**:多为**迁移限制文档**而非代码 bug(印证 redimos 对 pika 正常转发命令面覆盖良好)。`doc/pika-migrate.md` 加 §4.1「迁移完整性边界」:被拒写(`SORT STORE`/`MOVE`/`RESTORE`→静默丢)、超大值/成员/键名 guard 拒、批量 cap flag 须默认 0、`pksetexat`→`SETEX` TTL 漂移、多步浮点累加漂移、空串浮点(v1.51.0 已修零丢失)。**纠正多处 stale 文档**:§4.6 删「多字段 HSET 超集」+「DECRBY 判溢出拒」(round-8 均已对齐 3.2)、§4.5 拒绝清单删 `RENAME`/`RENAMENX`/`KEYS`/`FLUSHDB`/`FLUSHALL`(**⚠️此项被 round-11 判为误改并已还原**:它们是「`r.reg` 注册但仍拒绝」非「功能实现」,见 v1.51.1)、hashes.go `HINCRBYFLOAT` 注释更正。测试:新增 `round10_fixes_test.go`(空串浮点逐字节)+ `storage.TestScoreOutOfDomain` + `parseScanCursor` -0 用例 + `TestParseFloat` 空串。全单元 + 全差分(docker,116s)全绿,零回归。**趋势:pika 维度首轮——兼容审计的价值是逼出 1 个跨维度共享真 bug(空串浮点=既 3.2 对齐又迁移丢数)+ 系统刻画迁移真实边界(多为源侧用了 redimos 有意不支持的写);3 代码修 + 大量 stale 文档纠正,长尾继续收窄** |
| redimos **v1.51.1**(文档-only,redimo 不动 v2.10.0) | **🔍 第十一轮深评:6-lens(解析入口一致性审计[核心] + round-10 回归 + reply-shape/binary/keyspace/string-list 边角)。代码零改——parse-consistency 审计**干净**(空串→0/hex 无 p/下划线拒/前导空白/inf 取舍/string2ll 整数,各解析入口经 round-1~10 已一致),reply-shape/binary/string-list 三 lens 各 0 候选,是「已挖到底」的强收敛信号。** **唯一产出=回归审计逮到 round-10 我自己的文档误改**:round-10 用 `grep 'r.reg("RENAME"'` 看到注册就把 `RENAME`/`RENAMENX`/`KEYS`/`FLUSHDB`/`FLUSHALL` 当「功能已实现」从 §4.5 拒绝清单删除——但它们其实是「`r.reg` 注册了专用 handler、handler 无条件回 tailored 拒绝错误」(RENAME→`is not supported`(非原子整集合重写)、FLUSHDB/FLUSHALL→`disabled`(会擦全表)),**从用户视角仍是拒绝命令**(实测 proxy 逐条确认);只有 `PERSIST` 是真实现(清 TTL→`TTL -1`)。已还原 §4.5 拒绝清单 + 纠正 v1.51.0 行 + pika doc + memory。**教训:「已注册(r.reg)」≠「功能已实现」——判定命令是否可用必须看 handler 是否真做事、或直接对 proxy 实测,不能只 grep 注册**。平台受限复核(均 §4.1 已列):ZINCRBY 超域(round-10 已改干净错误)、SETBIT/SETRANGE >390KB guard。全差分 docker 全绿(无代码改)。**趋势:round11 零代码修——parse-consistency 这条系统线已挖尽,本轮价值=自纠一个文档回归 + 确认收敛。回归审计 lens 连续第 N 轮证明「每轮修/改都可能留缝」,包括**文档**的改** |
| redimos **v1.52.0**(redimo 不动 v2.10.0) | **🔍 用户点名核验「任何命令的空串是否兼容 / 多 DB 是否兼容」→ 62 例综合差分对 redis:3.2 实测,修 1 个空串游标漏网。** **空串全面兼容(61/62 逐字节一致 + 修 1)**:空串作**键**(GET/EXISTS/TYPE/HGET/…)、**值**(GET→`$0:`、APPEND/GETSET/SETRANGE)、**成员**(SADD `""`→:1、SMEMBERS→`[""]`、ZSCORE/ZRANK/SPOP,含幻影空成员根治)、**字段**(HGET/HKEYS/HEXISTS/HINCRBY)、**分数**(ZADD `""` m→score 0)、**pattern**(HSCAN MATCH `""`)——全部对齐;整数路径(INCR/INCRBY/EXPIRE/SETEX/SETBIT/GETRANGE/LSET/SET EX 的空串参数)两端都拒(string2ll 一致),仅浮点 INCRBYFLOAT/GEO 的空串=0(round-10 已修)。**唯一漏网并已修=SCAN/HSCAN/SSCAN/ZSCAN 空串游标 `SCAN ""`**——Redis `strtoull("")`→0、当游标 0 接受,redimos 曾回 `invalid cursor`;`parseScanCursor` 加 `len==0→(0,true)` 短路(与 round-10 的 `-0`/round-9 的 `+0` 同一 helper;单空格 ` ` 仍拒)。**多 DB 全面兼容(需 `-multi-db` 启动)**:`SELECT 0..15` 正常、**隔离真实**(DB1 键不见于 DB0、各 DB 保留自己的值——proxy 靠 pk `{db}:key` 编码天然隔离)、`SELECT 16`/`-1`/`""`/非整 越界错误逐字节一致(`invalid DB index`);注意 `DBSIZE`=:0 桩(§4.5)、`MOVE`/跨-DB 命令被拒(§4.5)、pika-migrate 只用 DB0。测试:`scan_cursor_test` 补 `""`/` ` 用例。全单元 + 全差分(docker,132.6s)全绿,零回归 |
| redimos **v1.52.1**(文档-only,redimo 不动 v2.10.0) | **🔍 第十二轮:补上「值 × 位置矩阵」维度**(对抗采样一直漏的正交轴,见 v1.52.0 空串漏网的教训)——**穷举**而非采样:整数边界值 {MinInt64, MaxInt64, MaxInt64+1(溢出), 0, -1} × 位置 {count(SPOP/SRANDMEMBER/SCAN COUNT), index(LINDEX/LSET/LRANGE/LTRIM/LREM), offset(SETRANGE/GETRANGE/SETBIT/GETBIT/BITCOUNT/BITPOS), TTL(EXPIRE/PEXPIRE/SETEX/SET EX/EXPIREAT), bit-value, increment(INCRBY/HINCRBY/ZADD score), DB(SELECT)} + 二进制键/成员(`\x00`/`\xff`/嵌入`\x00`) + inf/nan,共 76 格逐格对 redis:3.2 差分。**代码零改——0 个新可修缺口**:所有边界要么逐字节一致(如 SETBIT/GETBIT 超 2^32 偏移两端都回 `bit offset out of range`、SETRANGE/LINDEX 溢出偏移两端都 `not an integer`、EXPIRE 负/0 秒两端都即刻删),要么是**已文档化平台**(`SELECT MinInt64`→Redis `(int)INT64_MIN==0` 回 +OK 的 C-UB=§4.6、`ZADD/ZINCRBY inf`=§4.1 Number 域)。**唯一「意外」是正向的**:`SRANDMEMBER key <负巨值>` redimos 封顶(v1.33.0)、真 Redis 3.2 OOM 挂死(差分时把 oracle 拖 OOM 了)→§4.6 新增「redimos 更 robust」行 + 记基建注意。**结论:穷举边界矩阵证明 boundary 处理扎实、无采样漏网**(空串矩阵 v1.52.0 逮到 1 个 SCAN 漏,整数边界矩阵逮到 0)。基建:rawcmp 加 socket 超时版 `rawcmp_t.py`(防 oracle OOM 时挂死),Python 输出须 `-u` 免块缓冲丢结果 |
| redimos **v1.53.0**(redimo 不动 v2.10.0) | **🔍 第十三轮:全维度综合扫(11-lens:round-8~12 回归审计[star] + A 错误/arity、C 回复形状、E TTL/键空间、AC 原子性、M SCAN-glob、Q 协议、bitops、geo-hll、zset、string-hash-set)。** 修 1 个真缺口。**过程**:synth 分类阶段 API 连接中断挂了→从各 agent transcript **恢复 41 个原始候选**自行逐条对 oracle 实证(反而更可靠——抓到一个 finder 幻觉)。①**GEODIST 缺失键回复形状 `$-1`→`$0`**——Redis 3.2 `geodistCommand` 用 `lookupKeyReadOrReply(...emptybulk)`:**缺失键**回**空 bulk `$0`**(`""`),而**缺失成员**(键存在)才回 `$-1`(nil);redimos 曾把两者都当 `$-1`。改 `handleGeoDist` 按 `live` 分支(与 GEOPOS/GEOHASH 一致:`!live`→`BulkString("")`)。逐字节 0/12 diverge。**⚖️ 验证驳回 1 个 finder 误报**:GEO 距离单位大小写不敏感——finder 称 Redis 收 `KM`/`Mi`/`FT`(HIGH),但实测 oracle **两端都回同一 `unsupported unit` 错误**——Redis 3.2 GEO 单位**本就大小写敏感**,redimos 已匹配(纯 finder 对 Redis 行为的幻觉,被 oracle 验证当场抓掉)。**其余 ~39 候选**:regression lens 确认 round-8~12 修复**完好无回归**;平台/已文档(均 round-13 实测后归档):inline NUL/LF-only/TAB=**§4.4**(redcon;NUL/LF redimos 反而更 robust/更正确、TAB 更差)、**BITFIELD `i64` WRAP/SAT 溢出=§4.6**(redimos 回正确 2's-complement、**Redis 3.2 有符号溢出 UB 回错值** `-1`/`-2`、4.0+ 已修)、SETRANGE/SETBIT 超大 offset 撑大 >390KB=**§4.1**(redimos 干净拒、Redis 3.2 巨额分配崩连)、FLUSHDB/FLUSHALL 拒=§4.5;⚠️`GEOADD nan` 坐标经实测**两端都回 not-a-valid-float、非分歧**(又一 finder 幻觉))。测试:新增 `round13_fixes_test.go`。全单元 + 全差分(docker)全绿,零回归。**趋势:收成 round10(3)→11(0)→12(0)→13(1)**;regression-all 又是最高产角(10 候选,全"已覆盖"确认 + 逼出这 1 个 GEODIST 漏)。**工程教训**:synth 是单点故障,它挂了差点丢整轮 22 候选——靠 workflow 把每个 agent 输出落盘才从 transcript 恢复;**下轮应把 synth 做成可容错(或跳过 synth、直接对 finder 原始候选做 oracle 实证)** |
| redimos **v1.54.0**（测试维度扩充，redimo 不动 v2.10.0） | **➕ 新增「大小写敏感」维度 + 把 3 个横切矩阵固化为常规测试文件。** ①**大小写敏感维度(新)**：命令名 mixed-case + 所有选项关键字/子命令 mixed-case（SET `Ex`/`nX`、ZADD `Nx`/`cH`/`InCr`、`WiThScOrEs`/`LiMiT`/`WeIgHtS`/`AgGrEgAtE`、BITOP `aNd`、BITFIELD `GeT`/`oVeRfLoW`/`wRaP`、LINSERT `BeFoRe`、HSCAN `MaTcH`/`CoUnT`、GEORADIUS `WiThCoOrD`/`aSc`、CLIENT/CONFIG 子命令）逐条对 oracle 实测→**全部与 Redis 3.2 一致**：命令名/关键字**大小写不敏感**（strcasecmp），而 **GEO 距离单位 `km`/`mi`/`ft`/`m` 大小写敏感**（3.2 手写 lowercase-only 检查，`Km`/`KM` 两端都拒），redimos 精确匹配（**0 分歧，无需改码**）。②**把 round-8~13 期间用 rawcmp 反复跑的 3 个横切矩阵固化为常规 `test/integration/` 文件**（同 `differ` 双端框架，纳入标准 `go test` 差分套）：`casesensitivity_test.go`、`emptystring_test.go`（空串作键/值/成员/字段/分数/数值参数/游标逐角色）、`boundarymatrix_test.go`（整数边界 {MinInt64/MaxInt64/溢出/0/-1} × 位置 {count/index/offset/TTL/bit-value/increment/DB} + 二进制键成员 + inf；排除已文档化平台项 `SELECT MinInt64`=§4.6、`inf`=§4.1、及会 OOM 真 Redis 的 `SRANDMEMBER 负巨值`=§4.6）。**意义**：这 3 个是**正交于命令族/关注点的「横切值」轴**——采样式检测天然漏（`SCAN ""` 游标 11 轮才现），穷举矩阵才系统覆盖；现固化为回归测试，永久防倒退。见 §10.2。全单元 + 全差分（docker，integration 317s）全绿，零回归 |

---

## 3. 字符 / 字节安全（已对齐）

Redis 的 key 与 value 是任意字节串（0x00–0xff）。redimos 各"位置"的对齐（逐字节实测 vs 真 Redis 3.2）：

| 位置 | 存储 | 字节对齐 |
|---|---|---|
| string 值 / hash 字段值 | DynamoDB Binary / Number（`val`；普通写仍为 Binary，native 数值计数器可写 Number） | ✅ 256/256（Binary 原字节，Number 返回规范化十进制文本） |
| **key（pk）** | DynamoDB Binary | ✅ 256/256（v2.0.1 前仅 128/256 且碰撞） |
| **hash 字段名 / set·zset 成员（sk）** | DynamoDB Binary + 保留前缀编码 | ✅ 256/256 |
| **list 元素值** | DynamoDB Binary | ✅ 256/256 |

要点：

- Binary 排序键按**无符号字节序**排序，等于 Redis 的字典序（顺带保证 zset 等分值 tie-break、ZRANGEBYLEX 顺序正确）。
- 空排序键（仅 String 值项用 `sk=""`）编码为保留标记 `0x00`，成员编码为 `0x01‖原始字节`；真实成员永不与该标记冲突，`""` 与 `/` 不再碰撞。
- 两种计数器模式都读取 String/Hash 的 B/N：B 返回原字节；合法 int64 N 保留精确十进制文本，其他 N 按 Redis 浮点规则规范化（`4.00→4`、`1e-20→0`）。CAS 重试保留读到的原始 AttributeValue 作条件，不会把 N 错重建为 B；普通 `SET`/`HSET`/`GETSET`/`APPEND`/`SETRANGE` 仍写 B，native 的整数及有限浮点快路径和对应 CAS 回退写 N，浮点项以内部 `nf` 标记与整数 ADD 隔离。

---

## 4. 已知残余差异（发现但决定不修的兼容性地板）

单连接 / 无争用下 redimos 与 Redis 3.2 高度一致（A–P 语义 + Q 线级 + AC 并发 + S 被拒共 ~20 个维度对真 `redis:3.2` 逐字节实测全绿）。本节列出**所有已发现、且经评估决定不修**的分歧——它们都是**结构性的**（来自 DynamoDB 后端、代理设计、或第三方 wire 库 redcon），不是实现疏漏。**每条给出「原理」（为什么会这样——底层机制）与「成本」（彻底修需付出什么、为何决定不修）**。这是 redimos 与 Redis 3.2 的**权威分歧清单**。

> 曾是分歧、**现已修复**的项（幻影空成员、cnt 计数漂移、HINCRBY 原子性、SET NX/SETNX 原子性、二进制安全）不在本清单——见 §2 版本历程与 §6 决策记录。
> 记法：❌ = 决定接受不修；⚙️ = 可修但低优先/未定。

### 4.1 存储域固有（DynamoDB 后端所限）

| 分歧 | redimos 行为 | 原理（底层机制） | 成本（为何不修） |
|---|---|---|---|
| ❌ **值大小上限 ~390KB** | string/bitmap/HLL/**列表元素**值超过 ~390KB 即拒（`CheckValueSize`/`CheckValue`）；Redis 上限 512MB。**含 offset 撑大的情形**：`SETRANGE k <极大 offset> x` / `SETBIT k <极大 offset> 1`（结果串 >390KB）也走此拒回 `value exceeds backend limit`——而 **Redis 3.2 对同样输入会尝试巨额分配 →「Server closed the connection」/被 OOM killer 杀**（round-13 实测,故此类**勿发 oracle**),redimos 干净拒绝反而更 robust | DynamoDB **单项硬上限 400KB**（含 pk/sk/属性名开销后净值 ~390KB）；一个 string 值 / 一个列表元素就是一个 DynamoDB item 的 `val` 属性 | 突破须把大值**分片跨多 item** 存 + 读时重组，且 APPEND/SETRANGE/GETRANGE/BITCOUNT/BITPOS 等全部要改成跨片操作、丧失单项原子——大改。平台硬限，不修。（v1.46.0 已修一个**误判**：列表元素曾被当成员名按 1KB 卡，现按 value 域 390KB） |
| ❌ **集合/哈希/zset 成员名上限 ~1023B**（写路径） | `SADD`/`HSET`/`ZADD` 存 name 超 1023B 的成员/字段回 `value exceeds backend limit`（v1.47.0 起写守卫按 `MaxMemberNameSize=1023` 判，恰 1024B 也回该确定性错误、不再穿透成 backend-error；v1.48.0 补 ZADD NX/XX/CH flag 路径同样确定性拒）；Redis 可存到 512MB | 成员/字段名是 DynamoDB **sort key** 的一部分（`0x01`前缀 + name），DynamoDB **sort key 硬上限 1024B**，故可存 name ≤1023B | 突破须改成员编码（把长 name 移出 sk、另存 value 并加二级索引查找），破坏 ZRANGEBYLEX/SSCAN 的 sk 有序扫描——大改。平台硬限，不修；**no-op 读**已全族对齐 Redis「不存在」：SISMEMBER/SREM/SMOVE（v1.45.0）+ HGET/HMGET/HDEL/HEXISTS/HSTRLEN/ZSCORE/ZRANK/ZREVRANK/ZREM（v1.47.0）+ GEODIST/GEOPOS/GEOHASH/GEORADIUSBYMEMBER（v1.48.0）回 nil/:0/decode-fail |
| ⚙️ **键名上限 ~2046B**（超大键 read/no-op 回 backend-error 而非 absent） | 对 name 超 ~2046B 的键，`EXISTS`/`TYPE`/`DEL`/`TOUCH`/`TTL`/`PTTL` 等回 `ERR backend error, retry later`；Redis 视为不存在回 :0/none/:-2 | 键名进 DynamoDB **分区键**（`{db}:` 前缀 + name），分区键**硬上限 2048B**，故超 ~2046B 的键 GetItem/Query 直接 ValidationException | 与成员-SK 同类平台限。但 >2046B 的键极病态（真实客户端几乎不会用）、且要在 8+ 个 key-命令 handler 各加 `keyStorable` 短路，价值/成本不划算，**记录不修**（如需可仿 `memberStorable` 加 `keyStorable` 短路） |
| ❌ **浮点精度 float64 vs long double** | zset 分数 / INCRBYFLOAT 用 Go `float64`（IEEE754 双精，~15–17 位有效）；Redis 用 80-bit x87 long double（~18–19 位）→ ZSCORE 回读第 17 位后可不同、多次累加漂移。**INCRBYFLOAT/HINCRBYFLOAT 回复格式**自 v1.49.0 起用**混合策略**（最短往返形式优先，仅亚 1e-17 量级退回 `%.17f`+trim），常用人类小数（0.1/0.3/3.3/100.001/3.14159/-0.1）逐字节对齐 Redis；残留仅 3 个真地板：`5e-18`（17/18 位小数舍入边界）、累加漂移（`0.1×3`）、`>17` 有效位噪声（`1234.5678`） | Redis 分数是 long double；redimos 的分数**必须落 DynamoDB Number 属性**并进 `skN` 数值索引排序，Go 侧用 float64 承载 | 「换 `big.Float`」只治精度、**不治范围**（Number 域仍限 1e-130..1e125，见下），且 `big.Float` 无法进 DynamoDB 数值 LSI 排序。差分已用 `eqFloatClose` 容忍累加漂移；第 17 位差异现实无感知，**低价值**，不修 |
| ❌ **native 浮点十进制累加 vs Redis/CAS** | native 的有限非零 `INCRBYFLOAT`/`HINCRBYFLOAT` 在 absent/Number 上用 DynamoDB 十进制 `ADD`，而 CAS 每次用 Go float64、Redis 用 long double；多次累加末位可不同。例如 128 次 `0.1`，native 为 `12.8`，CAS 为 `12.79999999999997`。回复/读取仍统一按 Redis 文本规则规范化，`4.00→4`、亚 1e-17 量级舍入和浮点后整数错误已对齐；DynamoDB 范围/精度不支持时回退 CAS | Redis long double、Go binary64 与 DynamoDB 38 位十进制采用不同表示及舍入；原子 ADD 无法在服务端复刻客户端每次 float64/long-double 格式化后再舍入的完整序列 | 要逐位一致只能放弃该快路径、全部读改写 CAS；用户已授权 native 下尽最大努力对齐并放弃剩余边角。常用小数、回复与存储一致性保留，累加算术末位差异记录不修 |
| ❌ **INCRBYFLOAT 长双精度域**（float64 vs long double 的**范围**，非精度） | 字符串 `INCRBYFLOAT`/`HINCRBYFLOAT` 的增量或已存值若有限但超 `float64` 域（`1e309`/`1e400`，介于 ~1.8e308 与 ~1.19e4932 之间）→ redimos 回 `ERR value is not a valid float`；Redis 3.2 **接受并返回该 ~1e400 十进制**（v1.45.0 起明确记录:此前 `parseFloatArg` 注释误称 Redis 也拒 1e400，实为把 double 的 `HUGE_VAL` 误当 long double 的 `HUGE_VALL`) | Redis 用 `strtold` 解析进 **80-bit x87 long double**（域达 ~1.19e4932），仅 `errno==ERANGE` 才拒;redimos 的 `ParseFloat`=`strconv.ParseFloat(s,64)`,任何超 float64 max 的量级都回 `(+Inf, ErrRange)`→拒,且 `IncrByFloat` 算术是 float64（`1e308+1e308=+Inf`） | 与 §4.1 精度行同源:彻底修需把增量+已存值都换 `big.Float`（或 long double 仿真）解析、算术、并**复刻 Redis long-double 的舍入与十进制格式化**——成本高;且真实边界是 ~1.19e4932（`1e4900` 收、`1e4933` 两端都拒），纯 ultra-edge。**接受不修** |
| ❌ **数值域 DynamoDB Number** | ZADD/ZINCRBY 的 ±inf/NaN/超大分值不落库：`storeScore` **确定性拒**——±inf→`ERR ... not a finite number`，**有限但 >Number 域（1e126..1e308，含 1e400）→`ERR value is out of range`**（v1.42.0：此前这些有限超域值会穿透后端回误导性 `backend error` 且多对 ZADD **撕裂写**成员落库但 ZCARD=0；现写前拒、无撕裂）；`-0` 归一化为 `0`（Redis 保留 `-0`）。⚙️ **残留 ultra-edge**：`storeScore` 只校验**输入分数**域，而 `ZINCRBY`/`ZADD INCR` 是 DynamoDB 原生 `ADD`——两个各自合法的输入**累加结果**超域（如 `9e125 + 9e125 = 1.8e126`）时后端 Number-overflow 透传成通用 `backend error`（非确定性 out-of-range），旧值不变。修需在 `ZIncrBy` 写前读回并预判结果域（有界成本，但纯 ultra-edge，暂记录不修） | zset 分数存 DynamoDB **Number** 并进 `skN` LSI 做区间/排序；Number 域 = 1e-130..1e125、38 位精度、**无 inf/NaN/-0** | 分数不进 Number 就无法用 DynamoDB 原生排序做 `ZRANGEBYSCORE`，只能全量取到内存排序（丧失索引下推、大 zset 爆内存）。**能存的范围**是平台域不修；**输入边界的确定性拒 + 无撕裂**已修，累加结果域的 ultra-edge 记录不修 |
| ❌ **TTL 秒精度**（`PTTL` 返秒的整数倍） | `PEXPIRE`/`PSETEX`/`PTTL` 精度截断到整秒（`PEXPIRE k 1500`→`PTTL` 返 1000 的整数倍）。**v1.42.0 修掉两个可修子案**：①正的亚秒 TTL 不再**瞬时删键**（曾 floor 到 0s→即过期；现抬到 `now+1`，键存活）；②超大过期时间不再 int64 溢出成 bogus 永久/负 TTL 键（现确定性即刻过期，见 §4.6） | `meta.exp` 存 epoch **秒** + 挂 DynamoDB 原生 TTL（本身秒粒度、后台删有 ~48h 延迟，读路径 lazy-expire 兜准时性）；当初亦**有意对齐 Pika v3.2.2** | 亚秒**精度**须脱离 DynamoDB 原生 TTL、自存毫秒 exp 且纯靠读路径 lazy-expire——放弃原生后台回收后冷键永不清理→堆存储。架构改，**精度本身用户拍板不修** |
| ❌ **HLL 始终 dense 编码** | HyperLogLog 内部 blob 始终 dense；`GET` 一个 HLL 键拿到的原始字节、`PFDEBUG ENCODING` 恒回 `dense`，与 Redis（**从 sparse 起、超阈值才转 dense**）不同 | 寄存器（p=14→16384×6bit、MurmurHash64A）与 Redis 3.2 hll.c **逐位一致**，且估计器用 **Redis 3.2 遗留算法**（调和均值 + LINEARCOUNTING + 偏差修正多项式,截断非四舍五入——v1.45.0 从错用的 Ertl-2017 `hllSigma`/`hllTau`(Redis 4.0 才引入)换回,现 `PFCOUNT` 对同寄存器逐基数与 `redis:3.2` 相等),故 `PFCOUNT` 估值完全相同；只是省掉了 sparse 表示 | `PFCOUNT`（唯一有语义的输出）已精确等价；复刻 sparse→dense 转换只影响不透明 blob 字节与 `PFDEBUG`，无实际价值，不修 |
| ❌ **计数/匹配类无 LIMIT 下推（读全量到内存）** | `LREM`/部分区间与匹配操作须把候选**全部读进内存**再处理，不能在 DynamoDB 侧下推 `LIMIT`/早停 | DynamoDB 的 Query 只能按 sk 区间取，无法表达「第 N 次出现即停」这类 Redis 语义；列表元素编码也不支持该下推 | 下推须换列表/成员的存储编码（大改），且大 key 才有意义；已标 deferred，功能正确（仅内存/延迟代价），不修 |

### 4.2 并发原子性（多步写 + 无版本守卫）

Redis 单线程串行、每命令原子；redimos 把一条命令映射为多次 DynamoDB 调用。**存储内容在并发下始终正确**（SMEMBERS/LRANGE/HGETALL 是真值），**计数 SCARD/HLEN/ZCARD 现也精确**（cnt 漂移已修，见 §6）。以下**原子性 / 线性化**仍弱于 Redis：

| 分歧 | redimos 行为 | 原理（底层机制） | 成本（为何不修） |
|---|---|---|---|
| ❌ **多键/多步复合写非原子** | `S*STORE`/`Z*STORE`/`SMOVE`/`RPOPLPUSH`/`BITOP` 的 dest 清空-重填不在一个事务里，中间态可被并发读观察；且 `RPOPLPUSH`=先 RPOP 源再 LPUSH 目标两步，**中途崩溃/网络失败会令弹出元素既没进目标也回不到源（元素丢失）**；`LSET`=删旧 item→写新 item，删成功而写失败会正确上报错误 | 这些命令要动「meta + 多个 data item」跨多个 DynamoDB item，未包 `TransactWriteItems`；DynamoDB 事务上限 **100 项 / 4MB**，而集合/zset 可含百万成员 | 大结果集**本质无法**单事务原子（>100 项须分片，分片即跨片非原子）——平台天花板，非实现取舍。成员数有界者（SMOVE/RPOPLPUSH/MSETNX≤50）可用事务收口但价值有限，不修 |
| ❌ **列表整表 RMW 非原子（LLEN 背离）** | `LSET`/`LTRIM`/`LREM` 读整表→改→重写整表、无版本守卫；并发 RPUSH 交错时 **LLEN(meta.cnt) 与实际元素背离**（实测 24 并发 LLEN=5 vs LRANGE=90）；列表结构仍有效、不腐坏 | 整表 RMW 的「读快照」与「写回」之间无 fence，并发 push 落在两者之间就被覆盖/漏计。这是 **cnt 计数修复后唯一残留的计数分歧**（集合/哈希/zset 计数已精确，仅列表 RMW 例外） | 根治需 **per-incarnation epoch**（每 key 一个世代号，RMW 条件于世代未变才写、变了重试）；而整表原子重写对大列表又撞 100 项事务上限。架构改，**用户拍板不修** |
| ❌ **DEL+重建单键寄存器非线性化** | 顺序/并发 `DEL k; SET k v; GET k` 可返回 nil 或旧值；Porcupine 实测确认不可线性化、且不保证不丢写 | string 值**分体存储**（meta 项 + value 项）+ SET **非快照双写**（先改 meta 再改 value，两次 UpdateItem）+ DEL 只删 meta、value 异步回收 → GET 可能读到「新 meta 配旧滞留 value」，或异步回收器在 DEL 与 SET 之间抹掉刚建的 value | 根治需 per-incarnation epoch fence（读按当前世代过滤、回收按世代条件删）。**v1.30 试过用 `TransactWriteItems` 做回收 fence，反令并发/顺序普通 `SET` 撞 `TransactionConflictException` 失败 151 次（已 revert）**——热路径铺事务会让普通写失败，代价不可接受。架构改，**用户拍板不修** |
| ❌ **DEL 异步回收 best-effort（残留 orphan 靠周扫兜底）** | DEL 同步只删 `#meta`（键立即逻辑消失、O(1)），数据成员由后台懒删器限速异步回收；懒删失败/积压会残留「有成员无 meta」的 orphan（占存储，读路径永远读不到），靠每周 `SweepOrphans` 全表最终一致扫兜底 | 删一个 pk 下全部 item 需 Query 分页 + BatchWriteItem（25/批）多轮，是 O(size) 且可能被限流/失败的操作，无法在一次 O(1) DEL 里同步完成——解耦「逻辑删（删 meta）」与「物理回收」是刻意设计，orphan 是其固有副产物 | 根除须让 DEL 同步回收全部成员（牺牲 O(1)、长键卡 DEL、受限流），或引入强一致分布式回收账本。**客户端可见行为与 Redis 一致（键即刻消失）**，仅存储短暂浪费，明确标 best-effort，不修 |

### 4.3 SCAN 游标设计

| 分歧 | redimos 行为 | 原理（底层机制） | 成本（为何不修） |
|---|---|---|---|
| ❌ **不透明 server-minted 游标** | SCAN/HSCAN/SSCAN/ZSCAN 返回代理签发的游标 token；客户端传入一个**非代理签发**的数字游标（负数、任意 uint64）→ `ERR invalid cursor`（Redis 的 `strtoul` 会接受并绕成大 uint64 返数据） | Redis 游标是**无状态 reverse-binary 位置**（可任意构造、跨实例复用）；redimos 底层是 DynamoDB `LastEvaluatedKey` 分页，无法编码成 Redis 那种位置数，只能签发 opaque token 由注册表映射 | 要复刻 Redis 无状态游标须自建「把 DynamoDB pk/sk 双射到单调 uint64 位置」的编码，复杂且脆弱（rehash 语义对不上）。真实客户端都是回传上一页游标、不构造游标，影响小。设计分歧，不修 |

### 4.4 线级协议（继承第三方 wire 库 redcon v1.6.2）

| 分歧 | redimos 行为 | 原理（底层机制） | 成本（为何不修） |
|---|---|---|---|
| ❌ **无 bulk/multibulk 长度上界（DoS-adjacent）** | 声明超大长度的帧（如 `$629145600`，~15 字节）会让代理**等待/缓冲**声明的字节，而非像 Redis 立即回 `invalid bulk length` | redcon 的 parseInt 只拒负数/零/非数字，**不设** Redis 的 512MB(bulk)/1048576(multibulk count) 上界；帧永不成型 → 到不了 handler，命令层拦不住 | 修需 **fork 或替换 redcon**（在 wire 解析器加长度上界）；非 fork 只能包 `net.Conn` 加读超时 + 累计字节上限堵 DoS，但回不出 Redis 精确错误文本。**用户拍板成本太高，不修** |
| ❌ **空 multibulk `*0`** | redcon 拒 `*0`；Redis 3.2 忽略之并把后续字节当新命令解析 | 同上，redcon 对 count≤0 一律 `invalid multibulk length` | 同属 wire 库继承，fork 才能改，不修 |
| ❌ **inline 命令转义/引号/分隔/终止符处理** | inline（非 RESP 数组）命令里 redcon 的 tokenizer 与 Redis 3.2 的 `sdssplitargs`/`processInlineBuffer` 多处有别（round-13 逐条实测）：①`\xNN` 转义、`\n\r\t\a\b\f\v` 处理、**未闭合引号**错误文本；②**嵌入 NUL**（`SET k\x00v 1`）：redimos 执行并回 `+OK`，**Redis 3.2 的 `strchr` 在 NUL 处停→无回复/挂住**（redimos 更 robust）；③**LF-only 终止符**（`PING\nPING\n`，无 CR）：redimos 正确逐行解析回两个 `+PONG`，**Redis 3.2 `processInlineBuffer` off-by-one→回 `+PONG` 后把 `ING` 当命令回 `unknown command 'ING'`**（redimos 更正确）；④**TAB 分隔**（`ECHO\thi`）：Redis `sdssplitargs` 按任意空白（含 `\t`）分词→`ECHO` + `hi`，redcon 只按空格分→整体一个 token→`unknown command 'ECHO\thi'`（此处 redimos 更差） | redimos 的 inline 解析继承第三方 wire 库 redcon，其 inline tokenizer 非 Redis 的 sdssplitargs/processInlineBuffer 逐字节移植（②③ 恰好 redimos 更对/更 robust，④ 更差） | 属 §4.4 同源（redcon 继承）；inline + 这些转义/NUL/LF/TAB 都是极罕见路径（真实客户端几乎都发 RESP 数组），修需 fork/换 redcon，不修 |

### 4.5 错误文本风格 / 未实现命令

| 分歧 | redimos 行为 | 原理（底层机制） | 成本（为何不修） |
|---|---|---|---|
| ❌ **一批命令代理拒绝** | `SORT`/`RENAME`/`RENAMENX`/`MOVE`/`KEYS`/`FLUSHDB`/`FLUSHALL`/`RANDOMKEY`/`OBJECT`/`DUMP`/`RESTORE`/`MIGRATE`/`MULTI`/`EXEC`/`DISCARD`/`WATCH`/`SUBSCRIBE`/`PUBLISH`/`BLPOP`/`BRPOP`/`BRPOPLPUSH`/`EVAL`/`SCRIPT`/`SYNC`/`PSYNC`/`SLAVEOF`/`REPLCONF`/… 回一等专属错误（非「未知命令」） | **故意的功能边界**：无脚本/事务/阻塞/发布订阅/序列化/复制/集群/全表擦除，或与「无状态代理 + 共享 DynamoDB 表」模型冲突。`RENAME`/`RENAMENX`（整集合成员在新 pk 下重写 + 原子搬 meta/TTL，非原子、与 `MOVE` 同类）、`KEYS`/`FLUSHDB`/`FLUSHALL`（全表 Scan / 会擦掉整张多租户共享表）等**以专用 handler 回 tailored 错误**（`r.reg` 注册但仍拒绝，非 `registerReject`），从用户视角=拒绝 | 逐个实现代价极高且部分与架构根本冲突（阻塞/事务/复制/全表操作在共享表上是反模式）。有意不做，由 S 维度验证「拒得干净且连接存活」。见 `command-reference.md`。**注**：`PERSIST` 是**真实现**（清 TTL 后 `TTL`→-1）；⚠️v1.51.0 曾误把「`r.reg` 已注册」当「功能已实现」而从本列删除 `RENAME`/`RENAMENX`/`KEYS`/`FLUSHDB`/`FLUSHALL`，v1.51.1（round-11 回归审计）已纠正——它们**仍是拒绝命令**，只是拒绝错误来自专用 handler |
| ⚙️ **少数错误文本的现代引号风格** | 极少数错误用现代 `... for 'get' command` 风格，Redis 3.2 是裸大写 | 3.2 错误文本是历史风格；redimos 个别串沿用了更现代的 go-redis 风格 | 高频命令已按 live oracle 逐字对齐；剩余是系统性风格差、纯文本无语义影响，按需再统一（低优先，非硬不修） |
| ⚙️ **超值上限的错误文本** | 值超上限时 redimos 回 `ERR value exceeds backend limit (400KB)`，Redis 3.2 回 `ERR string exceeds maximum allowed size (512MB)` | redimos 的真实上限是 ~390KB（§4.1），不是 512MB | **有意不对齐**：照抄 Redis 的 `(512MB)` 会**误导**（客户端以为 500KB 能存，实则不能）；redimos 保留诚实反映真实上限的文本。文本对齐与分片解耦、可改但会降低正确性，故不改（如需可去掉括号数字折中） |
| ❌ **DBSIZE 恒返 `:0`（及若干客户端探针桩）** | `DBSIZE` 总回 `:0`；`COMMAND`/`CLIENT`/`CONFIG GET`/`TIME`/`WAIT`/`ROLE` 等为固定桩回复（供客户端握手/探针，不反映真实状态） | 真实 DBSIZE 要数「共享 DynamoDB 表里属于当前逻辑 DB 的全部键」= 一次全表 `Scan`（O(表)、跨多租户逻辑 DB、且代价随全库线性增长）；桩化让客户端探针在无后端/大库时都能秒回 | 精确 DBSIZE 须全表扫或维护一个全局键计数器（并发写热点）；与「无状态代理 + 共享表」模型冲突、价值低，桩回 `:0`，不修 |
| ❌ **`COMMAND COUNT` 恒返 `:0`（命令表内省，有意不对齐 176）** | `COMMAND COUNT` 回 `:0`（不返 redimos 真实注册数 ~173）；Redis 3.2 回 `:176` | redimos 的命令集**本就不等于** Redis 3.2 的 176 条命令表：①**少了** Redis 的安全/集群桩——`POST`/`HOST:`（Redis 用来检测并回警告、断连以防浏览器/HTTP 跨协议攻击的伪命令，非数据命令）、`RESTORE-ASKING`（Cluster 槽迁移内部命令）；②**多了**握手补充——`HELLO`（仅为对现代客户端回一句干净的 `unknown command` 做 RESP3 握手回退信号）、`QUIT`（真 Redis 在 processCommand 特判、不入命令表，redimos 显式注册）；另 ~20 条被 `registerReject` 的命令仍占注册槽 | **命令集结构性不同 → 没有任何整数能同时「对 redimos 诚实」又「等于 Redis 的 176」**：返真实 173 仍 ≠176 且似是而非（客户端可能当成「像 Redis 但差一点」，比一眼看穿的桩更坑）；硬编码 176 假装是 3.2 则不诚实且脆弱。故返 `:0` = 误导最小的「不建模」信号（同 DBSIZE）。**有意不做** |
| ❌ **glob `[^c]*` 匹配空串**（Redis C 控制流不自洽的 ultra-edge） | SSCAN/KEYS 等的 `MATCH [^c]*` 在 Redis 3.2 匹配空成员 `""`,但 `[a-z]*`/`?*` **不**匹配 `""`(负类+尾星有特例);redimos globMatch 一致地不匹配空串 | Redis stringmatchlen 里**特定 C 控制流的意外产物**(负类星特例),非可表达的规则;redimos 取「负类星与正类星一致」的干净行为 | 复刻须逐字节仿 Redis 的 C 控制流分支;极畸形输入、真实客户端不触发,记录不修。（**注:同类的 GETRANGE 双负越界 `-100 -200`→"" 已在 v1.50.0/round-9 修复**——Redis 的守卫 `start<0 && end<0 && start>end` 以 start<0 为条件,provably 不碰 `0 <MinInt64>`;v1.44.0 试修破坏该例是因用了 clamp-based 而非此前置守卫,现逐字节对 oracle 验证通过） |

### 4.6 redimos 更严 / 超集（差异但非劣化）

这些是 redimos 与 Redis 3.2 **有差异但不是缺陷**——要么接受得更多，要么比 Redis 更正确。

| 分歧 | redimos 行为 | 原理（底层机制） | 立场 |
|---|---|---|---|
| **拒绝 Redis 的 C 未定义行为怪癖（`SELECT`）** | `SELECT -9223372036854775808`→Redis 因 `(int)INT64_MIN==0` 回 `+OK`，redimos 判越界拒 | Redis 依赖 C 的整型截断 UB；redimos 用 Go 正确判界 | 有意**比 Redis 更正确**，不追随其 UB |
| **TTL 溢出区确定性即刻过期（`SET EX`/`SETEX`/`EXPIRE` 家族，round-2/v1.42.0）** | 过期时间大到触及/溢出 int64 毫秒域（如 `SET EX 9223372036854775`）时，redimos **确定性即刻过期删键**（`EXISTS 0`/`TTL -2`）。Redis 3.2 在该区**自身不自洽**：`EXPIRE 9223372036854775`→删，但 `SET EX 9223372036854775`→**保留**（`TTL` 返原值），`SET EX 9300000000000000`（`sec×1000` 已溢出 int64）竟仍 `EXISTS 1`——SET-EX 与 EXPIRE 两条路径溢出点不同、同极值行为相反 | Redis 的过期时刻算术 `basetime + sec×1000` 依赖 C int64 溢出/UB，无自洽规则可仿；redimos 存 epoch 秒、在 ms 域溢出阈值统一判即刻过期 | 有意**确定性**、不追随 Redis 的 C-UB（该区无干净可复刻的规则）。TTL 达 ~2.9 亿年、纯 ultra-edge，真实客户端不触发（round-10 复核确认，记录不修） |
| **`SRANDMEMBER key <负巨值>` 封顶而非 OOM（v1.33.0 P1）** | `SRANDMEMBER k -9223372036854775808`（负 count → 带重复返 \|count\| 个成员）在 redimos 被**封顶**、快速返回少量成员；**真 Redis 3.2 会尝试构造 9.2×10¹⁸ 元素的回复 → OOM/挂死**（round-12 实测差分时正是这条把 oracle 拖 OOM 了） | Redis 负-count SRANDMEMBER 按 \|count\| 分配结果槽，无上界；redimos v1.33.0 的 DoS 封顶拦住 | 有意**比 Redis 更 robust**——该输入在真 Redis 上是自杀式 DoS，redimos 封顶是更安全的行为，不追随其 OOM。⚠️**测试基建注意**：差分时勿把此类 `SRANDMEMBER 负巨 count` 发给 oracle（会 OOM 真 Redis） |
| **`BITFIELD i64` WRAP/SAT 溢出算术更正确（round-13 实测）** | `BITFIELD k SET i64 0 <MAX> OVERFLOW WRAP INCRBY i64 0 1` → redimos 回正确的 2's-complement 环绕 `INT64_MIN`；`MIN`−1→`MAX`；`OVERFLOW SAT` 下溢正确钳到 `MIN`。**Redis 3.2 因有符号 int64 溢出 UB 回错值**：`MAX`+1→`-1`、`MIN`−1→`-2`、SAT 下溢也回 `-2`（本应钳 `MIN`）。redis:4.0+/7 已修此 bug、与 redimos 一致 | Redis 3.2 的 bitfieldCommand 对 `i64` 走 C 有符号溢出（UB）；redimos 用 Go 明确的无符号环绕算 2's-complement | 有意**比 Redis 3.2 更正确**（且与 4.0+/7 对齐），不追随其 `i64` 溢出 UB。仅最宽有符号 `i64` 触发；`i1..i63`/`u1..u63` 两端一致 |

> **v1.49.0(round-8)起两条旧「超集」项已回归对齐、不再是差异**：①多字段 `HSET k f1 v1 f2 v2` 现与 3.2 一样回 arity 错误（HSET arity 精确 4）；②`DECRBY k -9223372036854775808` 现与 3.2 一样按当前值判定（`0`→`INT64_MIN`），不再自行拒绝。

---

## 5. 并发原子性

> **权威版见 §4.2**（2026-07-06 在 redimo/v2 上以 AC 维度重测并修:**HINCRBY 现完全原子**、**cnt 计数漂移已根治**（redimo v2.9.0 把 SADD/SREM/HDEL/ZREM 的计数改条件写））。本节保留 SET NX 收口与事务上限的背景叙述。

Redis 单线程串行执行，每条命令原子。redimos 把命令映射为多次 DynamoDB 调用；能用单项/原生原子操作表达的已原子，需"多 item 一致"的则非原子。**净结论:存储内容在并发下正确;O(1) 计数 SCARD/HLEN/ZCARD 现也精确（redimo v2.9.0 每个单元素计数写用条件写,恰一个赢）,仅 LLEN 在列表整表 RMW（LTRIM/LSET/LREM）下仍会与实际元素背离（§4.2）。**

| 类别 | 命令 | 是否等同 Redis 3.2 |
|---|---|---|
| 整数单项自增 | INCR/DECR/INCRBY/DECRBY | ✅ 原子（默认 CAS；native 可用条件 ADD，Binary 回退 CAS） |
| 其他 String RMW | INCRBYFLOAT/APPEND/SETRANGE | ✅ 原子（默认 CAS；native 有限非零浮点可条件 ADD，其他路径 CAS；普通写仍 B） |
| hash 整数自增 | HINCRBY | ✅ 原子（CAS 或 native 条件 ADD；`UPDATED_OLD` 精确判定新字段） |
| hash 浮点自增 | HINCRBYFLOAT | ✅ 原子（默认 Binary CAS；native 有限非零增量可条件 ADD + `nf`，`UPDATED_OLD` 判定新字段） |
| zset 分值自增 | ZINCRBY | ✅ 原子（DynamoDB 原生 ADD） |
| 不同成员计数 | SADD/ZADD/HSET distinct | ✅ 稳态计数正确 |
| **NX 条件写** | SET NX / SETNX | ✅ **原子（v1.9.0 起）**：单条条件 meta 写占位，并发只有一个"赢" |
| **多步复合写** | S\*STORE / Z\*STORE / SMOVE / RPOPLPUSH 中间态 | ❌ 非原子（dest 清空-重填非事务） |
| **计数 cnt** | SCARD / HLEN / ZCARD（集合/哈希/zset） | ✅ **精确（redimo v2.9.0 条件写,并发同元素恰一个赢）** |
| 列表计数 | LLEN vs 实际元素（并发整表 RMW） | ❌ 背离（RMW 无版本守卫，非计数写问题） |
| 删除竞态 | delete-on-empty、DEL+重建 | ❌ 非原子（Load→DeleteMeta + 异步回收） |

**可选计数器**：`-counter-mode=cas|native` 与嵌入式 `Options.CounterMode` 控制该路径，默认/空值为 `cas`，非法值拒绝。native 整数 ADD 允许值不存在，或要求现有值为未带 `nf` 的 Number 且结果保持 int64 范围，不做旧值相等 CAS；有限非零浮点增量也可在 absent/Number 上 ADD 并设置 `nf`。Binary 和不支持的条件回退严格 CAS，native 下成功改写为 N；Hash 由 `UPDATED_OLD` 判定 `isNew`，仅新字段增加 HLEN/meta.cnt。零/非有限增量、DynamoDB 范围/精度错误、Binary 回退和其他 RMW 仍可能 CAS，不能理解为所有条件写都消失。

**浮点存储一致性**：native 用精确旧 Number + 十进制 delta 计算回复文本，再按 Redis 规则格式化；若格式化改变数值，追加同时匹配 `#val = 精确和` 与本次 `nf` 随机代次的 best-effort 规范化 SET，避免 `1e-20` 回复为 `0` 而后续 GET 又读到 `0.00000000000000000001`。每次浮点 Number 写生成新的 16 字节 `nf`，整数 CAS 回退则在同一条写中移除它；因此后续写即使让数值绕回同一精确和，旧规范化也无法覆盖新状态。规范化写错误被忽略，因为 ADD 已成功；此时可能保留未规范化的物理 Number，但读取文本仍按同一规则生成。

**上线/回滚**：先部署支持 N 的 `cas` 版本，再开启 native；产生 N 后只能回滚到 N-aware CAS 版本。native 快路径不承诺任意外部写入的 Number 与 Redis 完全等价。

**SET NX / SETNX（v1.9.0 已收口）**：改用 redimo v2.0.2 的 `CreateTypeIfAbsent` —— 一条条件 `UpdateItem`（`attribute_not_exists(#t) OR #exp <= :now`）原子占住 meta 项，把"存在性判断 + 建类型"并成一步，消除了原先 `keyLive` 读 → 写之间的 TOCTOU 窗口。**实测**：30 轮 × 50 并发 SETNX 打同一新鲜键 → 每轮恰好一个 `:1`（与真 Redis 3.2 一致）；新鲜/同类型/异类型/过期键 21 项差分逐字节一致。残留仅一个崩溃窗口（占位成功后、写 value 前进程死掉 → 一个"活着的空串键"），非并发正确性问题,且与所有 redimos 写共用惰性回收兜底。

**其余多步写的根因与天花板**：`meta + data + cnt` 跨多个 DynamoDB item 的写未用 `TransactWriteItems` 包裹。**关键约束**：DynamoDB 事务上限为 **单事务 100 项 / 4MB**，而 Redis 的 set/zset/list 可含百万成员。因此**大结果集的 `S*STORE`/`Z*STORE`、大 key 的 `DEL`、`SADD` 超过 100 成员**等本质上无法在单个事务里完成（必须分片 → 跨片非原子），**"完全等同 Redis 单线程原子性"在 DynamoDB 上不可达**——这不是实现取舍，而是平台天花板（redimo 自身的 `S*STORE` 也是"读 + 写两步"）。可原子化的是**成员数有界**的复合写（`SMOVE` ≤4 项、`RPOPLPUSH` 有界、`MSETNX` ≤50 键），设计上可用 `TransactWriteItems` 收口,SETNX 是这条路线上第一个落地的（且因为只动一个 meta 项,连事务都不需要）。

---

## 6. 决策记录（2026-07-06 平台期评估）

命令语义（A–P）、线级协议（Q）、并发（AC）、被拒命令（S）四层维度均已覆盖并对真 `redis:3.2` 全绿——**测试维度层面已到「兼容性地板」**。**曾经唯一「可完全修 + 有真实影响」的 cnt 计数漂移已修复**（redimo v2.9.0）。

**2026-07-06 深入对抗式再评估（回答「是否已达平台极限」）**：用 6-finder 工作流（含一个专门质疑 §4 平台受限项「是否有低成本可修子集」的反方律师）主动搜「还没覆盖、且可修」的分歧,逐条对真 `redis:3.2` docker 实证。**结论:此前尚未真正到极限——找出并修了 6 个「可修·非平台受限」的对齐分歧**（v1.42.0：亚秒 TTL 瞬删键 / 过期异类型键误 WRONGTYPE / ZADD 超域撕裂写 / GEORADIUS COUNT 非最近-N / SMOVE 同键丢 TTL / SET EX 溢出 bogus 键,详见 §2）。修完后,反方律师对 §4 每条的挑战均归于「真·平台/架构受限或已接受」,仅**新增 2 条 redcon inline 线级分歧**（§4.4）。**故当前 §4 清单即真实平台地板**;下面四项决策不变:

> 记法:此表是「决定不修」项;**已修**的 6 个 v1.42.0 分歧 + cnt + 幻影等见 §2/§4 的「已修」标注。

| 项 | 关掉的分歧 | 决策 | 理由 |
|---|---|---|---|
| **cnt 条件写** | §4.2 计数漂移（SCARD/HLEN/ZCARD 并发同元素偏差） | ✅ **已修复（redimo v2.9.0 / redimos v1.41.0）** | 四项里唯一可完全修 + 有真实可观测影响的。已把 SADD/SREM/HDEL/ZREM 的计数从写前快照改条件写（`attribute_not_exists`/`attribute_exists`,恰一个赢）;实测 48 并发同元素 winners=1 |
| 毫秒 TTL | §4.1 TTL 秒精度 | ❌ **接受不修** | 成本太高（存毫秒 + 脱离 DynamoDB 原生 TTL） |
| per-incarnation epoch | §4.2 多键/RMW/DEL+重建非线性化（含列表 LLEN 背离） | ❌ **接受不修** | 成本太高（加世代号 + 全 RMW/多键改条件写重试;整表原子重写又撞 100 项事务上限） |
| big.Float 分数 | §4.1 float64 精度 | ❌ **接受不修** | 半修（只关精度不关范围）、低价值（第 17 位、差分已 `eqFloatClose` 容忍） |
| redcon 长度上界 | §4.4 超大帧 DoS | ❌ **接受不修** | 成本太高（需 fork/换 redcon） |

**已完成的历史项**（不再是待办）:**cnt 计数漂移根治（redimo v2.9.0 条件写,见上）**、SET NX/SETNX 原子化（v1.9.0）、HINCRBY 原子化（DynamoDB `ADD`,2026-07 重测确认）、幻影空成员根治（redimo v2.9.0 编码分离,见 §2）、GEO 字节兼容（v1.8.0,仅余可选的 STORE/STOREDIST）、多数 arity 文本已按 oracle 对齐、ZADD NX/XX/CH/INCR 四标志（v1.32.0）、ZRANGEBYSCORE/ZREVRANGEBYSCORE `LIMIT`（v1.36.0）。

---

## 7. GEO（v1.8.0 字节兼容版）

Redis GEO 本质就是 zset（member 的 score 编码位置，`TYPE` 返回 `zset`）。**v1.8.0 按 Redis 自身的做法重写**：一个 GEO 键就是一个 zset，member 的 score = 该位置的 **52-bit geohash**（lat 限 Web-Mercator 区间 [-85.05, 85.05]，26 位 lat + 26 位 lon 交错，恰好可被 float64 精确表示）。6 个命令因此变成纯命令层逻辑，直接建在 zset store 之上——不再需要 redimo 的 GEO 原语，旧的 `storage.GeoStore`（S2）seam 已删除。

- **已实现**：GEOADD / GEODIST / GEOPOS / GEOHASH / GEORADIUS / GEORADIUSBYMEMBER；GEORADIUS[BYMEMBER] 支持 `WITHCOORD` / `WITHDIST` / `WITHHASH` / `COUNT` / `ASC` / `DESC`；单位 m/km/mi/ft；非 zset 键回 `WRONGTYPE`；GEOADD 维护 zset 的 meta/type + cnt，非法单位/越界坐标的错误文本对齐 Redis。
- **实现要点**：`internal/command/geohash.go` 忠实移植 Redis geohash 的 encode/decode/deinterleave 与 11 字符标准 geohash 串；`geo.go` 用 `ZAdd`/`ZScore`/`ZRangeByRank` 落地。GEOADD 存 `geohashEncode52(lat,lon)` 为 score；GEOPOS/GEOHASH/GEODIST 从 score 解码回坐标；GEORADIUS 读全部成员、用 haversine 精确距离过滤（与 Redis 用 geohash 邻格剪枝得到的**结果集完全相同**）。坐标格式复刻 Redis `%.17Lf` + 去尾零（`ld2string` humanfriendly）；距离用地球半径常量 `6372797.560856`。
- **与 Redis 3.2 的实测对拍**：官方 Palermo/Catania 样例 + 120 个随机点的模糊差分，覆盖 GEOADD/GEOPOS/GEOHASH/GEODIST（m/km/mi/ft）/GEORADIUS[BYMEMBER]（全 `WITH*` 组合/`COUNT`/`ASC`/`DESC`）以及全部错误路径（非法单位/越界/参数个数/WRONGTYPE/空键）→ **265/265 项逐字节一致**。

**未做**：仅 `STORE` / `STOREDIST` 两个可选项（把 GEORADIUS 结果写入另一个 zset）尚未实现；其余全部字节兼容。

> 备注：redimo 库自身仍保留基于 Google S2 的 GEO 原语（供其他使用方），redimos 只是不再走它——GEO 的字节兼容完全在 redimos 命令层达成，redimo 依赖版本不变（v2.0.1）。

---

## 8. BIT（v1.6.0 已支持）

位命令全部作用于 String 值的字节;redimos 的 String 本就按二进制存储,所以 BIT **纯在命令层实现,不动 redimo**:

- **已实现**:SETBIT / GETBIT / BITCOUNT / BITPOS / BITOP(AND/OR/XOR/NOT) / BITFIELD(GET/SET/INCRBY + OVERFLOW WRAP/SAT/FAIL + `#index` 偏移)。
- **实现要点**:命令层在 `internal/command/bit.go` 与 `bitfield.go`;SETBIT/BITFIELD 写复用 String 的 CAS 读改写循环 `rmwString`;GETBIT/BITCOUNT/BITPOS 用 `readCurrentString`;BITOP 读 N 个源写 dest;BITFIELD 的定宽整数用 `math/big` 保证各位宽(i1..i64 / u1..u63)的溢出边界精确。
- **实测对拍(真 Redis 3.2.12)**:SETBIT/GETBIT/BITCOUNT/BITPOS/BITOP/BITFIELD 在 set/read、字节范围、清位越界、缺键、AND/OR/XOR/NOT、OVERFLOW SAT/FAIL/#索引 上 **逐字节一致**。
- **约束**:值上限 390KB(DynamoDB item 限制)→ 最大 bit offset ≈ **319 万**(Redis 是 2^32),超大 offset 的增长写会被值大小错误拒绝。**BITOP 是多键写**,与 MSET/*STORE 一样**非原子**(单连接下字节正确)。

## 9. HLL / HyperLogLog（v1.7.0 已支持）

HyperLogLog 是存在 Redis String 里的 "HYLL" blob;和 BIT 一样 **纯命令层实现,不动 redimo**。

- **已实现**:PFADD / PFCOUNT / PFMERGE(`internal/command/hll.go`)。非 HLL 串回 `WRONGTYPE Key is not a valid HyperLogLog string value.`;TYPE 为 string。
- **实现要点**:Redis 3.2 `hll.c` 忠实移植——MurmurHash64A(seed `0xadc83b19`)、p=14 → 16384 个 6-bit 寄存器(稠密编码)、Ertl 2017 估计器(hllSigma/hllTau)。PFADD/PFMERGE 复用 String CAS 读改写。
- **实测对拍(真 Redis 3.2.12)**:PFADD(0/1)、PFMERGE、多键 PFCOUNT、TYPE、非 HLL WRONGTYPE **逐字节一致**;PFCOUNT 估计值在 **≤3000 基数完全一致**,更高基数在 HyperLogLog 固有误差(~0.81%)内(如 3 万时差 ~0.35%)——源于 Go float64 与 C long double 的估计器精度差,寄存器运算本身精确。
- **差异**:redimos 只写**稠密**编码,故存储 blob 与 Redis(从稀疏起)不逐字节相同(GET 一个 PF 键会不同);但 PFCOUNT/PFADD/PFMERGE 的语义与取值如上。`PFDEBUG GETREG` 的 16384 个寄存器值与 Redis 3.2 对拍;`PFDEBUG ENCODING/TODENSE/DECODE` 因只使用稠密编码而保留设计差异。`PFSELFTEST` 覆盖 `+OK` 健康检查。

## 10. 测试环境（Docker）

全部测试在 Docker 内跑（不用宿主）：真 Redis 3.2 作 oracle 与 redimos 代理同网,对拍字节级差分 + 并发原子性 + 逐字节字符对齐。详见仓库 `test/` 与差分框架 `test/difftest/`。

### 10.1 内置集成测试 `test/integration/`（真 redimo→DynamoDB 路径）

三条核心性质写成常规 Go 测试,走**真实 redimo→DynamoDB 路径**(非内存 fake),用环境变量 gate —— 裸 `go test ./...` 自动 skip,Docker harness 里跑:

- 环境:`REDIMOS_PROXY_ADDR`(必填,如 `rdms-proxy:6380`)、`REDIMOS_REDIS_ORACLE`(差分测试用,如 `redimos-redis32:6379`)。`REDIMOS_INTEGRATION_COMMAND_TIMEOUT` 设置单条命令读写截止（默认 10s）；真实 AWS 大集合用例可显式提高。`REDIMOS_INTEGRATION_TTL_TOLERANCE` 为 TTL/PTTL 比较及短过期用例增加云端时序余量（默认 0，不改变本地断言）。读写错误后测试客户端会关闭连接，并在下一条命令前重连，避免迟到回复被误记为下一条命令结果；出错的命令本身不会自动重放。
- **`charset_test.go`（全字符集）**:string 值/key 名、hash 字段+值、set/zset 成员、list 元素,全部对 **256 个单字节 + 0..255 全序列 + 内嵌 CRLF/NUL/RESP 注入样本** 做逐字节往返;实测全绿。
- **`atomicity_test.go`（命令原子性）**:SETNX 20 轮×40 并发**恰好一个 `:1`**;INCR 16 路并发下**计数器 == 已确认 INCR 数**(CAS 从不丢/重已确认的更新;高争用下少量 INCR 会耗尽有界重试返回可重试错误,与 Redis 单线程不同,已在日志中标注)。
- **`differential_test.go`（差分一致性）**:83 次 redimo 后端命令回复(string/key/hash/list/set/zset/BIT/HLL,只取顺序确定的)对真 Redis 3.2 **逐字节一致**。v1.22.0 起新增覆盖 LREM 高位下标数值序(重复项落在 `"10"<"2"` 字符串序边界)、ZRANGEBYLEX/ZREVRANGEBYLEX `- +`、ZLEXCOUNT `- +`/有界——复验代理的词法/秩范围路径经 redimo v2.3.0 `#meta` 前缀变更后仍与 Redis 逐字节一致且不泄漏/多算 `#meta`。

实测(vs redis:3.2.12)四项全绿。

2026-12-16 按 `router_storage.go` 注册表重新做命令级覆盖审计：114 条存储命令均有至少一条真 Redis 3.2 oracle 用例，补齐了 `TOUCH`、`GEORADIUS_RO`、`GEORADIUSBYMEMBER_RO` 成功路径和 `PFDEBUG GETREG`；42 条显式拒绝命令全部检查专属错误及拒绝后的连接可用性。`HMGET` 必须保持参数顺序和 nil 对应关系，不再使用无序比较；`HGETALL`/`WITHSCORES` 使用保持 field-value/member-score 配对的比较，null 与空数组/空串不再混同。

同一套 `test/integration/` 分别以 `-counter-mode cas` 和 `native` 启动两个独立表的代理执行，并要求 oracle `INFO server` 报告 `redis_version:3.2.x`。跨 DB String/Hash 整数计数器、Hash 计数器 TTL 保留，以及 `4.00→4`、极小值舍入、浮点后整数命令和 HLEN 的浮点存储规范化均纳入公共差分套件，因此两种模式都会执行。2026-12-16 真实 AWS 验收按当前清单对两种模式各执行完全部 **248 个顶层测试**；115 分钟整包超时后的剩余项逐测试续跑，首轮剩余失败项随后全部定向复跑通过。CAS 的 4 项复跑耗时 740.410 秒，native 的 5 项复跑耗时 757.883 秒。该结论是“完整分段覆盖 + 失败项复跑通过”，不伪装成一次不间断的 248/248 全绿运行。

服务器探测类命令按实际兼容目标区分：`PING/ECHO/SELECT/HELLO/AUTH/QUIT` 和可确定的持久化/复制回复做双端比较；`COMMAND`、`COMMAND COUNT`、`CLIENT LIST`、`DBSIZE`、`BGREWRITEAOF` 是文档化的客户端兜底 stub，测试分别锁定代理返回值和 Redis 3.2 的真实返回形状，不把它们误报为逐字节一致；`TIME/LASTSAVE/INFO` 使用值域、时间容差或必需字段断言。

### 10.2 对齐检测的十个维度(v1.26.0）

原三维(差分/原子/字符集)是必要地基但偏 happy-path/单命令/单线程。v1.26.0 补齐 **10 个对齐检测维度**(`test/integration/`,共享 `differ` 双端对拍框架:`eq` 逐字节 / `eqSorted` 无序集合 / `eqFloatClose` 数值容差 / `eqIntClose` 整数容差),全部对真 Redis 3.2 实测:

| 维度 | 文件 | 检测内容 | 结果 |
|---|---|---|---|
| **A 错误/arity/WRONGTYPE** | `errors_test.go` | 参数个数错/打错类型键/非法参数 的错误串,57 例 | ✅ 逐字节一致 |
| **B 数值/浮点/溢出** | `numeric_test.go` | ZADD/ZSCORE 分值格式化(含科学计数/负零)、INCR 溢出错误 | ✅ 直接格式化逐字节一致;**INCRBYFLOAT/ZINCRBY 累加**见下「已知分歧」 |
| **C 回复形状** | `shape_test.go` | 缺失/空/存在键的 `$-1`/`*0`/`$0`/`:N`/TYPE/TTL 形状,48 例 | ✅ 逐字节一致 |
| **D 边界/索引** | `boundary_test.go` | LRANGE/GETRANGE/ZRANGE 负索引/越界/`start>stop`、LSET 越界、`(`/`inf` 分值边界、词法边界 | ✅ 逐字节一致 |
| **E TTL/过期** | `ttl_test.go` | TTL/PTTL/PERSIST 哨兵、EXPIRE 后取值(±1s)、到期真消失 | ✅ 秒级一致;**亚秒精度**见下 |
| **F 无序回复集合等价** | `unordered_test.go` | SMEMBERS/HKEYS/HVALS/HGETALL/SUNION/SINTER/SDIFF 排序后比集合(补差分刻意跳过的洞) | ✅ 一致 |
| **G SCAN 家族不变量** | `scan_invariant_test.go` | SCAN/SSCAN/HSCAN/ZSCAN 从 0 迭代回 0 **全覆盖、不重复**,累积集 == 种子集 == oracle 累积集 | ✅ 一致 |
| **H 多 DB 隔离** | `multidb_test.go` | SELECT n 后键跨库不可见(pk 前缀隔离)对拍 | ✅ 逐字节一致(需 `-multi-db`) |
| **I 单键寄存器安全** | `linearizability_test.go` | 16×40 并发 SET/GET,每次 GET 必为某次真实写入值(无撕裂/幻读);可线性化子集 | ✅ 无违例(多项写非原子仍属已知、不在此检) |
| **J 命令覆盖扫射** | `coverage_sweep_test.go` | 二线命令(SETEX/GETSET/MSET/MSETNX/HMSET/HSETNX/HINCRBY/LINSERT/L{PUSH,POP}X/LTRIM/SMOVE/S*STORE/ZINCRBY/ZRANK/ZREVRANGE/ZREMRANGEBY*/EXISTS 多键/DEL 多键…)57 例广度对拍 | ✅ 一致 |

**再扩 6 个新维度(K–P,`test/integration/`,同一 `differ` 双端框架,全部对真 Redis 3.2 实测)**:

| 维度 | 文件 | 检测内容 | 结果 |
|---|---|---|---|
| **K 键生命周期/空即删** | `lifecycle_test.go` | 经 SREM/HDEL/ZREM/LPOP/RPOP/LREM/SPOP/LTRIM/ZREMRANGEBY{RANK,SCORE,LEX} 删到空后,`EXISTS=0`/`TYPE=none`/`TTL=-2`,且重建不带旧 TTL | ✅ 逐字节一致 |
| **L 变更返回值/幂等语义** | `mutation_return_test.go` | SADD 返「新增数非总数」、ZADD 新增 vs 更新、HSET 1新/0更、SMOVE/SETNX/PERSIST/EXPIRE 1/0、EXISTS 多键计数、L{INSERT,PUSHX} 缺键 | ✅ 一致(**逮到 ZADD 缺 NX/XX/CH/INCR,已修**) |
| **M SCAN MATCH 通配语义** | `scan_match_test.go` | `*`/`?`/`[abc]`/`[a-c]`/`[^a]` 否定/字面/`?????` 定长 在 SSCAN/HSCAN/ZSCAN/SCAN(nonce 前缀)上的匹配集 | ✅ 一致 |
| **N 位操作对拍** | `bitops_test.go` | SETBIT 零扩展、GETBIT 越界=0、BITCOUNT 字节范围、BITPOS 找 0/1 及全 1 串「越界返回下一位、带 end 返 -1」边角、BITOP AND/OR/XOR/NOT 不等长补零/缺键当零串 | ✅ 逐字节一致 |
| **O 编码阈值不变性** | `encoding_invariance_test.go` | 集合跨 Redis ziplist/intset/skiplist 阈值(150 元素)行为一致;兼作 redimos **DynamoDB 分页正确性**压测 | ✅ 一致 |
| **P 类型覆盖/建键语义** | `type_overwrite_test.go` | SET 无视旧类型覆盖为 string(旧集合被清)、各命令建键类型(HSET→hash…INCR/APPEND/SETRANGE/SETBIT→string)、GETSET 及错类型 WRONGTYPE | ✅ 逐字节一致 |

> **维度 L 逮到并修复的真兼容缺口**:`ZADD` 此前把 key 之后全部实参当 score/member 对,不解析 **`NX`/`XX`/`CH`/`INCR`** 标志(Redis 3.2 特性)——`ZADD k CH 1 a` 直接回 `-ERR syntax error`。已在 `handleZAdd` 实现四标志(含 NX/XX 门控、CH 计变更数、INCR 返新分值或门控 nil、`NX XX` 冲突与 `INCR` 多对错误串对齐 3.2、重复成员按 Redis 顺序语义逐对计数),无标志走原快路径;`zadd_flags_test.go` 全维锁定,真 Redis 3.2 全绿。

**再扩 3 个横切维度(round-8~13 深评期间用 rawcmp 反复跑的临时矩阵,v1.54.0 固化为常规 `test/integration/` 文件,同一 `differ` 双端框架,全部对真 Redis 3.2 实测)**:

| 维度 | 文件 | 检测内容 | 结果 |
|---|---|---|---|
| **大小写敏感** | `casesensitivity_test.go` | 命令名 mixed-case(`SeT`/`pInG`/…)+ 所有选项关键字/子命令 mixed-case(SET `Ex`/`nX`、ZADD `Nx`/`cH`/`InCr`、`WiThScOrEs`/`LiMiT`/`WeIgHtS`/`AgGrEgAtE`、BITOP `aNd`、BITFIELD `GeT`/`oVeRfLoW`/`wRaP`、LINSERT `BeFoRe`、HSCAN `MaTcH`/`CoUnT`、GEORADIUS `WiThCoOrD`/`aSc`、CLIENT/CONFIG 子命令)是否与 3.2 一致 | ✅ 逐字节一致——命令名/关键字**大小写不敏感**(strcasecmp);**GEO 距离单位 `km`/`mi`/`ft`/`m` 大小写敏感**(3.2 手写 lowercase-only 检查,`Km`/`KM` 两端都拒),redimos 精确匹配 |
| **空串横切** | `emptystring_test.go` | 空串 `""` 作**键/值/成员/字段/分数/数值参数/游标**逐角色:键(GET/EXISTS/TYPE/EXPIRE/DEL)、值(`$0` 往返/STRLEN/APPEND/GETSET/SETRANGE)、成员(SADD/SISMEMBER/SMEMBERS/ZADD/ZSCORE,含幻影空成员根治)、字段(HSET/HGET/HKEYS)、分数(`ZADD "" m`→0)、数值参数(浮点 `""`→0、整数路径仍拒、单空格拒)、游标(`SCAN ""`==游标 0) | ✅ 逐字节一致(round-8~12 逼出并修的 SCAN 空串游标、空串浮点在此锁定) |
| **值 × 位置矩阵** | `boundarymatrix_test.go` | 整数边界 {MinInt64, MaxInt64, MaxInt64+1(溢出), 0, -1} × 位置 {count(SPOP/SRANDMEMBER/SCAN COUNT)、index(LINDEX/LSET/LRANGE/LTRIM/LREM)、offset(GETRANGE/SETRANGE/SETBIT/GETBIT/BITCOUNT/BITPOS)、TTL(EXPIRE 族)、bit-value、increment(INCRBY/HINCRBY/ZADD)、DB(SELECT)} + 二进制键/成员(`\x00`/`\xff`/嵌入)+ inf/nan | ✅ 逐字节一致(**穷举**而非采样;已排除文档化平台项 `SELECT MinInt64`=§4.6、`ZADD/ZINCRBY inf`=§4.1,及会 OOM 真 Redis 的 `SRANDMEMBER 负巨值`=§4.6) |

> **这 3 个维度补的是「正交轴」**:A–P 按**命令族/关注点**切,而「大小写」「空串」「整数边界值」是**横切多个命令位置**的值——采样式检测天然漏(如 `SCAN ""` 游标 11 轮才被发现),须**穷举矩阵**覆盖。见 §2 v1.52.0/v1.52.1/v1.54.0。

**三处已知、经实测刻画的分歧(非 bug,平台/设计所限,均已记录)**:
1. **浮点累加精度**:Redis 用 C `long double`(常见 x86-64 为 80 位)做 INCRBYFLOAT/ZINCRBY/HINCRBYFLOAT 累加，CAS 用 Go `float64`，native 快路径用 DynamoDB 十进制 ADD，结果可在末位分叉(如 `5003.1` vs `5003.10000000000000009`；128 次 `0.1` 时 native `12.8` vs CAS `12.79999999999997`)。**直接分值存取及常用浮点回复/存储格式化逐字节一致**，累加算术差异保留；差分对已知漂移用 `eqFloatClose`，新 native 并发测试按十进制精确计数断言。
2. **TTL 亚秒精度**:redimos TTL 为**秒精度**(对齐 Pika v3.2.2),`PEXPIRE 200ms` 会向下取整、瞬时过期,与 Redis 毫秒精度不同。秒级过期两端一致。
3. **负零归一化**(真 DynamoDB 实测才现):DynamoDB 的 Number 类型把 `-0` 归一化为 `0`,而 Redis 保留 `-0`——`ZADD -0` 后 `ZSCORE` 代理回 `0`、Redis 回 `-0`。**本地模拟器不归一化,把这点藏了**;真后端暴露。极端边角,`numeric_test.go` 已排除 `-0` 并注明。

### 10.3 真 AWS DynamoDB 端到端实测

除本地 DynamoDB Local 外,把代理指向 **us-east-1 真 DynamoDB**(EC2 上,`consistency=strong` 走 LSI 强一致读),对真 Redis 3.2 跑同一套 13 维集成——**真后端抓到一个本地模拟器藏住的真实 bug**:

- **DEL→重建的惰性删除竞态 →「永久丢写」**(Porcupine 线性化检查在真 DynamoDB 上逮到):`DEL k` 入队异步 `DeleteMembers(pk)`;紧接着 `SET k v` 重建 value 项;惰性删除器随后把它一并抹掉(删 pk 下所有非 `#meta` 项,含新 string value 项)→ 之后 `GET k` 对**已确认的写永久**返回 nil。**真 DynamoDB 的网络延迟给了删除器 mid-test 运行的窗口,本地模拟器太快藏住了**。修复(**三轮**):
  - **redimo v2.6.1**:在 `DeleteMembers` 里加「`#meta` 复现则跳过」守卫——**放错了层**,`DeleteMembers` 也被**同步的** `LReplaceAll`(LSET/LTRIM/LREM/LINSERT 重写活列表)复用,守卫让「清空活列表」变 no-op,列表改写后新旧拼接(真 DynamoDB 列表属性测试逮到 `LRANGE=[旧… 新…]`)。
  - **redimos v1.29.0 / redimo v2.6.2**:`DeleteMembers` revert 回无条件删,重建守卫下移到只在异步路的 `DeleterConfig.IsLive` 回调(`LoadMeta`)——但 `LoadMeta` 查活与删除**非原子**,`SET` 落在两者之间仍被抹(全量跑 Porcupine 偶发)。
  - **redimos v1.30.0 / redimo v2.6.4:尝试事务 fence,实测被否**。新增 `DeleteMembersIfDead`——把「查 pk 死活」与「删成员」放进**同一个 `TransactWriteItems`**(首动作 `ConditionCheck(attribute_not_exists(#t) OR #exp <= :now)`)。逻辑上消除了丢写窗口,但**真 DynamoDB 上引入更糟的回归**:`TransactWriteItems` 对涉及项加短锁,**并发的非事务写**(`SET` 的 `UpdateItem`:EnsureType 改 `#meta`、SetString 改 value 项)撞上即 `TransactionConflictException` 失败——**连单连接顺序 `DEL;SET;GET` 都能让 `SET` 失败**(压测日志实测 151 次 `Transaction is ongoing for the item`,`GET` 读到上一轮的旧值)。事务锁换来的「不丢写」代价是「`SET` 报错」,对 Redis 代理不可接受。
  - **redimos v1.31.0(收敛):revert 回非事务 `IsLive` 尽力守卫**。redimo 回到无条件 `DeleteMembers`;异步删除器保留 `DeleterConfig.IsLive`(删前 `LoadMeta`,活键跳过)——非事务=**不会让 `SET` 失败**,且比无条件删**少抹**(删除器在 `SET` 之后跑到时会跳过)。但它**不能消除** DEL-then-SET 丢写:删除器可能在 `DEL` 与 `SET` 之间抢到入队项(`LoadMeta` 见 `#meta` 缺)、`DeleteMembers` 又在 `SET` 之后落地,抹掉刚写的 value 项。**彻底修需 per-incarnation epoch**(每项打代次戳、删除器按代次条件删)——一次大改,超出本轮范围。

- **结论:redimos 惰性删除架构下,单键寄存器在(并发,乃至紧凑顺序的)DEL+SET 下既不可线性化、也不保证不丢写**。根因是 string 的**分体存储**+ **非原子写**(`SET`=EnsureType 后 SetString)+ **非快照读**(`#meta` 与 value 两次独立读)+ **惰性回收滞留 value**。这与既有结论一致并强化之:**redimos 并发原子性 ≠ Redis 3.2**(见既往差分/并发原子性实测)。诚实化后测试**只断言 redimos 确实提供的保证**:`TestRegisterLinearizable` 跑 **SET/GET**(单项强一致=可线性化,实测通过);并发/顺序 `DEL+SET` 的丢写**不作断言**,仅在此**记录为架构性分歧**;`IsLive` 的跳活行为由单测 `TestDeleter_SkipsRecreatedKey` 覆盖。

> 这正是"在真测试环境更深入测试"的价值:`-0` 归一化、DEL 重建丢写、并发 DEL 寄存器不可线性化、以及**事务 fence 的 `TransactionConflictException` 回归**——全部**只在真 DynamoDB / 加压历史检查下现形**,本地模拟器把它们藏住了。`-0` 已修;丢写/不可线性化刻画为架构性分歧;事务方案实测被否、已 revert。

`I`(全量线性化)现拆为两断言:SET/GET 子集**必须**线性化(硬断言),并发 DEL 子集刻画为已记录的架构分歧;`DeleteMembersIfDead` 事务 fence 保证并发 DEL 下**不丢已确认写**。

---

## 11. 命令处置模型与剩余「不支持」可行性评估

### 11.1 三种处置的判据

| 处置 | 含义 | 判据 |
|---|---|---|
| **经 redimo** | 真正读写 DynamoDB | 数据/键状态命令，redimos 已实现 |
| **代理拒绝** | 注册 + 专属错误消息（一等公民拒绝） | 命令**存在于 Redis 3.2**，但代理明确不做——理由是无界成本 / 非原子多项写 / 语义在无状态代理上无意义。给专属消息而非「未知命令」，让客户端知道命令被识别但故意不可用 |
| **不支持（未知命令）** | 未注册 → `-ERR unknown command` | 只用于 **Redis 3.2 里本就不存在**的命令（如 Streams `X*`，5.0 才有）。此时「未知命令」正是与真 Redis 3.2 逐字节一致的回复 |

> v1.10.0 把发布订阅 / Lua / 事务 / 阻塞从「不支持」上移到「代理拒绝」，正是因为它们在 3.2 里真实存在，回「未知命令」会误导（暗示命令不存在）。

### 11.2 剩余 28 条「不支持」评估（多智能体对抗式评审结论）

对当前仍落在「未知命令」路径的 28 条命令逐条评估可实现性，判定分四档：

| 档 | 数量 | 命令 | 建议 |
|---|---|---|---|
| **真能实现** | 1 | ✅ `pfdebug`（v1.15.0） | 命令层解包 HYLL 的 16384×6-bit 寄存器。**GETREG 实测字节兼容**（Redis 稀疏/稠密两端一致）；ENCODING/TODENSE/DECODE 因 redimos 恒 DENSE 对 Redis 稀疏态 approx |
| **固定回复即正确（stub）** | 7（✅ **全部落地**，v1.15.0） | ✅ `save`→`+OK` · ✅ `bgsave`→`+Background saving started` · ✅ `bgrewriteaof`→`+Background append only file rewriting started` · ✅ `lastsave`→`:<当前秒>` · ✅ `role`→`[master,0,[]]` · ✅ `wait`→`:0` · ✅ `pfselftest`→`+OK`（均实测与 3.2 稳态一致） | 零 DynamoDB 交互、零并发隐患，让标准客户端/框架（写后 `WAIT`、连接自检等）不再撞未知命令 |
| **代理拒绝（3.2 里有但故意拒）** | 12（✅ **全部落地**） | ✅ `shutdown`（多租户 DoS，v1.11.0）· ✅ `asking`（Cluster 语义，v1.11.0）· ✅ `readonly`（v1.12.0）· ✅ `readwrite`（v1.13.0）· ✅ `randomkey`（无界全扫，同 KEYS）· ✅ `move`（整集合迁移非原子，同 RENAME）· ✅ `sort`（`BY/GET` 无界扇出 + `STORE` 非原子）· ✅ `object`（暴露 Redis 内部编码）· ✅ `monitor`（需跨连接命令总线）· ✅ `cluster`（纯 Cluster 语义）· ✅ `latency`（有状态进程内监控）· ✅ `debug`（多子命令，含 SEGFAULT 真崩）—— 均 v1.14.0 | 已全部注册专属拒绝错误（同 KEYS/RENAME/FLUSH），比未知命令更利于客户端识别 |
| **架构上不可能** | 8（✅ **全部代理拒绝**） | ✅ `replconf`（v1.13.0）· ✅ `dump`/`restore`/`restore-asking`（需 Redis 内部 RDB 序列化+CRC64）· ✅ `migrate`（需另一个真 Redis）· ✅ `sync`/`psync`（需数据集 dump 成 RDB blob 流式复制）· ✅ `slaveof`（需复制 backlog/主从链路）—— 后 7 条均 v1.18.0 | **可实现性 ≠ 处置**：这些实现不了，但已全部注册「代理拒绝」（专属消息）而非落未知命令 |

**一句话结论（v1.18.0 后）**：评估里的四类**已全部落地** —— pfdebug 实现、7 个 stub、12 条宜代理拒绝、8 条架构不可能（后者实现不了但也全部注册为代理拒绝）。**至此 174 条真实 Redis 3.2 命令没有一条落「未知命令」路径**：要么经 redimo 存储、要么固定回复桩、要么连接层、要么带专属消息的代理拒绝。那 8 条架构不可能项仍是 **DynamoDB 无状态代理的能力天花板**（要 RDB 内部格式 / 另一个真 Redis / 复制 backlog），只是现在拒得更友好、可识别。

> 评审方法：4 个评审 agent 分组给判定 + 4 个对抗 agent 逐条反驳「能实现/可 stub」的主张 + 1 个综合。`sort` 即被对抗评审从「能实现」下调为「代理拒绝」（裸 SORT 机械可拼，但 `BY/GET` 无界、`STORE` 非原子、byteCompat 仅 approx）。

> 本文档随后续提交更新；改了命令支持面后请重新生成 `command-reference.md`（见 `gen/README.md`）。
