# Changelog — oekit/nns-endpoint

由 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来。所有 notable 变更记录如下。

## [v0.7.4] — 2027-01-02

- registry/nacos 升至 v0.5.0、nns/nacos 升至 v0.3.2——跟随 nacosimpl 并回 registry/nacos/nacosimpl 子包，清掉旧模块 registry/nacosimpl 间接依赖（#456）

## [v0.7.3] — 2027-01-01

- 矩阵依赖地板对齐：concurrency v0.55.7 → v0.55.8、core v0.25.5 → v0.25.6、httpx v0.21.1 → v0.21.3、logx v0.20.1 → v0.20.2、metrics v0.8.3 → v0.8.4、nns v0.19.1 → v0.19.2、pkg v0.94.1 → v0.94.4、registry v0.12.3 → v0.12.4、registry/nacos v0.4.2 → v0.4.3、registry/nacosimpl v0.3.7 → v0.3.9；无 API 变更

## [v0.7.2] — 2026-12-30

- WithSelector 的 nil 守卫同判 typed-nil（#379）

关联问题单：nns-endpoint#379。

## [v0.7.1] — 2026-12-29

- HTTP/gRPC 端点闭包与 doRequest 入口对 nil ctx 兜底归一（#374）

关联问题单：nns-endpoint#374。

## [v0.7.0] — 2026-12-23

- fix: Acquire 失败与 HTTP 本地确定性错误标记 CallerFault；context.Canceled 归调用方错误不再污染熔断/p2c

## [v0.6.0] — 2026-12-22

- BREAKING: WithBreakerOptions 删除 legacy 槽位说明（concurrency v0.53.0 删除旧回调，工厂占用状态迁移事件槽位）；NewGRPCPool 改非变长参数（maxSize <= 0 构造期 panic，对齐 WithPoolMaxSize）；loadbalance 选点改用规范策略名（NormalizeSelectorName 别名删除）；Retry-After 解析迁 pkg/httpjson.ParseRetryAfter；适配 metrics v0.6.0 显式 caller + 地板波

## [v0.5.9] — 2026-12-22

- build: nns 地板抬至 v0.15.0 + nns/nacos v0.3.0（ProviderFunc BREAKING 三返回契约对齐，修复已发布 v0.5.8 与 nns v0.15.0 组合编译失败；PR #354）

## [v0.5.8] — 2026-12-10

- feat(api-lifecycle): 接入 API 生命周期清单与门禁（--check-compat-doc）（#319）; fix(http): 负值 Retry 钳 0 补对称 Warn（审计 P3-3，#320）; ci(security): 启用 CodeQL 定时扫描（oekit/oekit#388）; build: 矩阵依赖地板对齐（#311）

## [v0.5.7] — 2026-12-08

- fix(http): 换实例重试次数钳制上界 10、Retry-After 建议退避截断上界 30s 并记 Warn（#307）; fix(pool): GRPCPool LRU 淘汰新增 1s 最小年龄门槛保护刚经 Get 借出的在途连接（#308）

## [v0.5.6] — 2026-12-08

- 依赖地板追平：github.com/oekit/nns v0.14.1 + github.com/oekit/nns/nacos v0.2.0 + github.com/oekit/pkg v0.73.0——修掉已发布产物地板过旧、与 nns v0.14.x 组合编译失败（nns v0.14.0 起 ProviderFunc 的 sdkClosers 升格 []func() error，nns/nacos v0.1.0 仍是旧签名 ⇒ 下游 go get 直接编译不过）（matrix-tools#406）

关联问题单：matrix-tools#406。

## [v0.5.5] — 2026-12-01

- refactor: methodIdempotent 薄委托 retry.IdempotentMethod 单源（弹性族审计条目 4）；等待原语/权重归一（#276）同版携带；concurrency/registry 地板随 align 追平
## [v0.5.4] — 2026-11-30

- **BREAKING**（refactor）：三处 Close 对齐「Close(ctx) error + sync.Once」仓规（matrix-tools code_pattern_gate B1，oekit#262 台账项，2026-11-28 治理波存量燃尽）——`GRPCEndpointFactory.Close` / `HTTPEndpointFactory.Close` / `GRPCPool.Close` 从 `Close()` 改为 `Close(ctx context.Context) error`，组件方法体收编 sync.Once（重复调用首次之外立即返回；OffConfigChange/终态置位/关连接各子步本就幂等，行为等价），错误恒 nil。终态闸语义不变（closed 置位后存量端点闭包 / Get/Acquire 短路 ErrFactoryClosed / ErrPoolClosed）。迁移：调用点 `x.Close()` → `x.Close(ctx)`（无业务 ctx 用 context.Background()）。仓内调用点已同步（含测试）。注：工厂内部 `f.http.Close()`（httpx.Client）仍为现行签名，httpx 契约燃尽合并后随发版波切 `f.http.Close(ctx)`。

- **BREAKING**（refactor）：删除 sony/gobreaker 直接依赖——熔断统一 concurrency/breaker 规范引擎（nns-endpoint#267，治理审计「双引擎」项，与 httpx#312 同波；关联 nns-endpoint#267）。`WithBreakerSettings(tmpl gobreaker.Settings)` 改为 `WithBreakerOptions(opts ...breaker.BreakerOption)`，per-service 首建即 `breaker.NewBreaker(kind+":"+service, opts...)`。迁移对照：

  | gobreaker.Settings（旧） | breaker 选项（新） |
  |---|---|
  | `ReadyToTrip: counts.ConsecutiveFailures > 5`（缺省） | `WithConsecutiveFailures(6)`（缺省，数值语义逐字对齐） |
  | `Timeout`（open→half-open） | `WithCooldown(d)`（缺省 30s 不变） |
  | `Interval`（closed 计数窗） | 缺省即 canonical `DefaultWindow`=10s，无需显式选项；定制走 `WithBreakerWindow(size, interval)` |
  | `MaxRequests` | 无对应——canonical 半开同时只放一个挂起探测 |
  | `OnStateChange` | 模板里 `WithBreakerStateChangeHandler`（工厂占用 `WithBreakerStateChangeEvent` 槽位做迁移日志+指标） |
  | `IsSuccessful` | 无对应——失败判定固定 `breakerSuccessful`（4xx/调用方错误不计，#123/#124/#140 口径不变） |

- 行为面（随引擎统一）：① `rejectIfCircuitOpen` 收敛为 `errors.Is(err, breaker.ErrCircuitOpen)` 单判——canonical 引擎 open 与 half-open（探测在飞）拒绝返回同一哨兵，`ErrTooManyRequests` 概念退役；② 状态迁移打点改经 `resilience.CircuitStateFromBreakerValue` 单源桥（#39），gobreaker 序编译期钉子换 `BreakerValue*` 消费侧钉子（metrics/resilience/breaker_compat.go 头部范式）；③ 熔断 Execute → `DoWithAcceptable(ctx, fn, breakerSuccessful)`，熔断包重试的层次、拒绝哨兵 `ErrCircuitOpen`、#97 拒绝不回写节点 done 均不变。
- 附带：钉住的 httpx v0.15.0 仍携带 gobreaker（indirect），已随 httpx v0.16.0 发版 + 本版地板抬升彻底清出 go.sum。地板全量随迁：httpx v0.16.0（Close(ctx) 契约，f.http.Close 迁移）、nns v0.13.0 + nns/nacos v0.1.0（facade 测试缝 nnsnacos.New，nns#289）、pkg v0.65.0、concurrency v0.42.0、logx v0.14.0、registry v0.10.0。

## [v0.5.3] — 2026-11-29

- build: 矩阵依赖地板对齐（registry v0.9.0、core v0.19.0、tracing v0.5.0、pkg v0.62.0 等）——治理发版波连带，零行为变化。

## [v0.5.2] — 2026-11-23

- build: 依赖地板对齐（矩阵地板波次）——新地板：github.com/oekit/pkg v0.60.0 。零行为变化；已发布产物的 go.mod 地板此前滞后于矩阵登记版本，本版把新地板焊进已发布产物。

## [v0.5.1] — 2026-11-21

- 第三轮设计/缺陷审计（2026-11-21）nns-endpoint 修复：

- fix: 重试前按 HTTP 方法幂等门（GET/HEAD/PUT/DELETE/OPTIONS/TRACE；POST/PATCH 缺省不重试）+ HTTPRequest.Idempotent 显式开关——POST 5xx 不再缺省重放 3 次（#231）
- fix: 429 退避取 max(Retry-After, attemptBackoff)——不再 150ms 内重打限流窗口（#231）
- fix: 内层 HTTP 客户端读超时随请求动态设置（WithStream + 逐请求 ReadTimeout）——服务治理 45s/60s 超时不再被 30s 硬编码掐断（#231）
- feat: gRPC 池新增 WithPoolMaxSize/WithPoolIdleTTL + 满池 LRU 淘汰（lastUsed 最旧且 inFlight==0）——滚动发布 128 地址上限问题可调可解（#231）
- fix: selector 缓存引入 epoch（reset 递增、writeThrough 仅在 epoch 未变写入）——配置热更不再被首建竞态覆盖（#231）
- fix: HTTP 工厂 Close 置终态（存量端点 ErrFactoryClosed）+ 调内层 Close，与 gRPC 对齐（#231）

关联问题单：nns-endpoint#231。

## [v0.5.0] — 2026-11-20

- test(http): parseHostPort 26 行手写解析换标准库（url.Parse+SplitHostPort+Atoi，20 个调用点零改动）；containsAny 手搓 indexOfStr 换 strings.Contains——与 httpx#267 逐字节孪生成对清理（#222）

## [v0.4.3] — 2026-11-19

- - fix: grpc Acquire 失败不再回写 DoneInfo{Err} 惩罚无辜节点——失败面全是本地错误（池满/池关/拨号配置），与被选节点健康无关，裸写会让 p2c EWMA 给碰巧选中的节点加固定惩罚、流量分布被本地容量问题系统性拉偏；对齐同文件 nodeFaultErr 口径（#124/#97 同一红线），附假 done 断言回归（#215）

关联问题单：nns-endpoint#215。

## [v0.4.2] — 2026-11-18

- doRequest URL 拼接补前导斜杠归一,Path 无 / 不再拨出坏 URL(httpx#112 孪生)(#202);重试判定收敛 concurrency/retry/httpx 单源——429 按 Retry-After 可重试、父 ctx 取消不再紧循环白烧、attempt 间 50ms 退避(#203);balancer_cache 迁 concurrency/singleflight(ctx 透传)、错误体截断改 stringx.FirstN rune 安全(#204);URL 拼接薄委托 pathx.JoinURL(pkg v0.53.0 原语)

关联问题单：nns-endpoint#202、nns-endpoint#203、nns-endpoint#204。

## [v0.4.1] — 2026-11-16

- refactor: fmt.Errorf → oekit/pkg/errors 三形态对位替换（#520 替换波）+ 依赖地板抬至 pkg v0.52.0。文案逐字节同形（测试断言零修改），多 %w/%w 居中/哨兵前置形态按仓规保留

## [v0.4.0] — 2026-11-13

- **BREAKING**：依赖地板抬 metrics v0.4.0 / pkg v0.48.0 / httpx v0.12.0（三者兼容层均已删）。本仓迁移：熔断 seed gauge ObserveBreakerState(…, StateClosed) → ObserveBreakerStateTyped(…, CircuitStateClosed)（OnStateChange 路径此前已是 Typed 形态）。下游直接消费 metrics 历史入口或 pkg errors.Errorf 的需随地板同迁。

## [v0.3.6] — 2026-11-13

- fix(endpoint): GRPCPool/工厂 Close 终态闸——Close 后 Get/Acquire 显式报错不再静默重建连接（#148）。此前 Close 只清理现存连接、不登记终态：Close 后的 Get/Acquire 走 create() 照常 grpc.NewClient 写回池——池在「终结」后照常复活，新建连接此后无人再 Close ⇒ 连接与 gRPC channel/子连接泄漏（停机尾流量下无上界循环）。工厂侧 MakeEndpoint 返回的端点闭包捕获工厂直接 f.pool.Acquire，GRPCEndpointFactory.Close 后端点本身不失效。修法（对齐矩阵「实例一次性：停机后调用显式报错」纪律，timertask ErrBackendStopped 同口径）：GRPCPool 加 closed 终态（atomic），get() 入口与 create() 持锁后双重检查返回 ErrPoolClosed 哨兵（errors.Is 可判定）；GRPCEndpointFactory 加 closed 终态，Close 后存量端点闭包首段短路返回 ErrFactoryClosed（localError 归类：不计熔断样本、不做节点 EWMA 惩罚）。泄漏回归：Close 后 N 次 Acquire 连接数不涨（旧实现复活池已实测复现）、Close/Acquire 并发形态钉（-race）。

关联问题单：nns-endpoint#148。

## [v0.3.5] — 2026-11-12

- Go 1.26 现代化清扫；依赖地板对齐（core v0.15.0、concurrency v0.34.1、pkg v0.46.0、httpx v0.11.0、nns v0.8.0 已随 #146 抬升）。纯等价重构+地板追平，行为零变更。

## [v0.3.4] — 2026-11-11

- fix(http): 确定性本地错误（响应解码/请求序列化/选点）判为不可重试、不计熔断样本（#123）——错误分类维度从「有无 statusError」改为「错误归属」：新增 `localError` 包装（`errors.As` 判定），marshal/unmarshal/select 类错误重试同一输入恒失败，此前却无 statusError 被判为可重试网络错误，每个坏请求白打 (1+Retry) 次真实 HTTP、每次 done(Err) 给节点记 EWMA 故障，连续 6 次调用即把整个服务熔断打开；2xx 空响应体 + Result 非 nil 视同 json null（跳过解码返回保持零值的 Result），不再报 unexpected end of JSON input
- fix(endpoint): done 回写区分错误归属——调用方错误不惩罚节点（#124）——HTTP 4xx 与 gRPC 调用方错误码（InvalidArgument/NotFound/PermissionDenied 等按 grpc-go HTTP 映射落在 4xx 区间的码）经 `callerFault` 归属判定后回写 `DoneInfo{Err: nil}`，p2c EWMA 不再把流量推离只是碰上坏请求的健康节点（#97 同污染通道另一入口）；熔断样本（`breakerSuccessful`）与均衡器样本自此同口径。节点/网络错误（5xx/网络层/Internal/Unavailable/DeadlineExceeded）原样回写，惩罚语义不变
- chore: 现代语言特性贴合——`errors.As/Is` 错误归属判定、`for range int` 测试循环、`min()` 响应体截断

关联问题单：nns-endpoint#123、nns-endpoint#124。

## [v0.3.3] — 2026-11-10

- - build: 依赖地板对齐（第二轮发版后 floor sync，无代码变更）

## [v0.3.2] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.3.1] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.3.0] — 2026-11-09

- fix(http): 无实例/配置故障不计熔断样本（#96）
- fix(grpc): 熔断拒绝不回写节点 done——p2c EWMA 不被污染（#97）
- fix(balancer): selector 首建瞬时失败不钉死 roundrobin（#98）
- fix(pool): 空闲驱逐复核在途引用——活跃流式连接不被 Close（#99）

关联问题单：nns-endpoint#96、nns-endpoint#97、nns-endpoint#98、nns-endpoint#99。

## [v0.2.15] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [v0.2.14] — 2026-11-07

- feat(grpc): GRPCRequest.Reply 类型化解码目标——调用方传入 proto.Message 指针，Invoke 不再对 var reply any 解码（#71 #73）
- fix(pool): 满池先全局驱逐空闲超龄连接再拒绝——滚动发布换 IP 场景新地址不再被陈旧连接顶死（#72 #76）
- fix(endpoint): 超时下限与兜底链（显式 Timeout > ReadTimeout > 30s 兜底+Warn）——req.Timeout=0 不再立即 DeadlineExceeded（#75）
- fix(grpc): Invoke 失败路径回写 selector done（修复已随 #57 合入，本轮补失败路径回归钉）（#74）
- fix(pool): 默认不再注入 insecure 凭据——缺凭据显式报错，TLS 场景显式二选一（BREAKING，PR #78）（#77）
- fix(http): 适配 httpx v0.8.12 NewClient 两值签名——固定 options 走 MustNewClient 逃生舱（httpx#83 BREAKING 后续）

关联问题单：nns-endpoint#71、nns-endpoint#72、nns-endpoint#73、nns-endpoint#74、nns-endpoint#75、nns-endpoint#76、nns-endpoint#77。

## [v0.2.13] — 2026-11-06

- fix(grpc): 调用结果经 DoneFunc 回写——修复 p2c 在 gRPC 路径静默失效（[#57](https://github.com/oekit/nns-endpoint/issues/57)）——`sel.Select` 的 done 回调此前只在 `pool.Get` 失败路径回调一次，`conn.Invoke` 的最终结果（成功/错误）从不回写：httpx loadbalance 的契约是「DoneFunc 在最终结果确定后回调」，p2c 依赖它建节点级 EWMA 并对 Err 计 1s 惩罚——未回写时所有节点 EWMA 恒 0，p2c 每次都落等值随机分支，故障/慢节点永不降权（与宣称语义相反）；对照 HTTP 路径一直正确回写。修法：breaker Execute 之后（成功与错误两路）补 `done(ctx, DoneInfo{Err: err})`，与 http.go 同构
- fix(grpc+http): `gobreaker.ErrTooManyRequests` 与 `ErrOpenState` 一并映射 `ErrCircuitOpen` + 计 `ObserveRejected`（[#58](https://github.com/oekit/nns-endpoint/issues/58)）——half-open 态并发超 `MaxRequests`（缺省 3）时 gobreaker 返回的是另一个哨兵 ErrTooManyRequests：同属熔断拒绝却被裸透出去，消费方的 `errors.Is(err, ErrCircuitOpen)` 判定失效、指标漏计。两个工厂同步修复

关联问题单：nns-endpoint#57、nns-endpoint#58。

## [v0.2.12] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [v0.2.11] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [v0.2.10] — 2026-11-02

- 抬嵌套模块地板 github.com/oekit/registry/nacosimpl v0.1.0 → v0.1.1（oekit/oekit#104）

## [v0.2.9] — 2026-11-02

- build: 矩阵内依赖地板 `concurrency` v0.23.2 → v0.23.3、`httpx` v0.8.7 → v0.8.8（维护轮全量对齐；本版不含 API 变更）

## [v0.2.8] — 2026-11-02

- build: 矩阵内依赖地板 `pkg` v0.31.0 → v0.31.1（维护轮全量对齐；本版不含 API 变更）

## [v0.2.7] — 2026-11-01

- build: 矩阵内依赖地板 `httpx` v0.8.5 → v0.8.7、`nns` v0.5.4 → v0.5.5（维护轮全量对齐；本版不含 API 变更）

## [v0.2.6] — 2026-10-23

- build: 矩阵内依赖地板对齐——httpx v0.8.0 → v0.8.2、nns v0.4.2 → v0.4.4（#27）

## [v0.2.5] — 2026-10-22

- fix(metrics): 熔断状态类型化传递——`ObserveTransition` 改走 `ObserveTransitionTyped`（`resilience.CircuitState`），不再以裸 int 跨模块流转
- fix(metrics): 补 gobreaker.State ↔ resilience.CircuitState 的**编译期数值一致性钉子**（3 条），两侧数值一旦分叉即编译失败
- build: 矩阵内依赖地板对齐——metrics v0.1.7 → v0.1.9、core v0.7.0 → v0.9.2
- build: 测试改用嵌套模块 registry/nacos——registry v0.5.0 起不再提供该子包
  - 依赖地板：registry v0.4.1 → **v0.5.0**（新增 require `github.com/oekit/registry/nacos v0.1.0`，中接 `registry/nacosimpl v0.1.0`）；logx v0.7.0 → v0.7.1
  - registry v0.5.0 把 Nacos 客户端门面拆成独立发版的嵌套模块，import 路径不变但「由哪个 module 提供」变了

## [v0.2.4] — 2026-10-19

- build: 矩阵内依赖地板对齐（align_floors 不动点）：httpx v0.4.2 → v0.8.0、logx v0.6.0 → v0.7.0、nns v0.4.1 → v0.4.2

## [v0.2.3] — 2026-10-18

- fix(deps): httpx v0.4.2 地板对齐（零代码改动）

## [v0.2.2] — 2026-10-18

- fix(deps): metrics v0.1.7 地板对齐（零代码改动）

## [v0.2.1] — 2026-10-18

- fix(deps): 全部 oekit 依赖地板对齐最新（httpx v0.4.1、nns v0.4.1、registry v0.4.1、logx v0.6.0、core v0.7.0，零代码改动）

## [v0.2.0] — 2026-10-17

### Breaking（go-kratos 对齐：随 httpx v0.4.0 Selector 全量迁移）
- `balancerCache` → `selectorCache`（`loadbalance.Selector`，经服务配置 Lb 字段
  `NewSelector(NormalizeSelectorName(lb))` 构造，不可识别回退 roundrobin）
- `HTTPEndpointFactory.ResetBalancer`/`GRPCEndpointFactory.ResetBalancer` → `ResetSelector`
- HTTP/gRPC 选点从 `Balancer.Pick(索引)` 切换为 `Selector.Select`（Node 携带元数据、
  调用结果经 DoneFunc 回写）
- 新增 `WithSelector(sel loadbalance.Selector)` 工厂选项：全服务共用注入的选择器，
  覆盖服务治理配置中的 lb 策略
- 依赖升级：httpx v0.4.0 / nns v0.4.0 / registry v0.4.0（三仓均扁平化/Selector 化）

## [v0.1.7] — 2026-10-17

- httpx 地板 v0.3.1 → v0.3.2；nns 地板 v0.3.4 → v0.3.5

## [v0.1.6] — 2026-10-17

- concurrency 地板 v0.5.2 → v0.5.4（indirect 归位）

## [v0.1.5] — 2026-10-17

- fix(deps): 内部依赖地板全量对齐最新——httpx v0.3.1、logx v0.5.0、metrics v0.1.6、nns v0.3.4、registry v0.3.1；go 维持 1.26.0（httpx/tracing 生态传导）

## [v0.1.4] — 2026-10-17

- httpx 结构重置对齐（v0.3.0 起包提升至模块根）：`errors.go`/`http.go` 的 import 由旧路径 `github.com/oekit/httpx/httpx` 改为模块根；依赖地板 httpx v0.1.5 → v0.3.0（旧版本 tag 已随结构重置清空）

## [v0.1.0] — 2026-10-15

自 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来的初始公开版本，完成拆分稳定化：模块路径统一为 `github.com/oekit/nns-endpoint`，多轮拆分/合并收敛至当前模块边界，组织基建（共享 CI workflow、golangci v2、Dependabot）就位。