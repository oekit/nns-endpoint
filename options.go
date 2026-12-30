package endpoint

import (
	"reflect"
	"time"

	breaker "github.com/oekit/concurrency/breaker"
	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/logx"
	"github.com/oekit/metrics/resilience"
	prom "github.com/prometheus/client_golang/prometheus"
)

// 编译期钉子（消费侧，范式见 metrics/resilience/breaker_compat.go 头部）：
// 钉住 concurrency/breaker.State 的数值序与本桥 BreakerValue* 镜像一致——
// breaker 数值序一旦调整，本仓构建期即失败，而不是运行期把 open 记成
// half_open（指标说谎）。
//
// 手法：数组长度必须为 0，差值非 0 即编译失败（正负都拦得住）。
//
// 这条钉子是 gobreaker 时代同型断言（gobreaker.State ↔ resilience.CircuitState，
// 两者序相反：gobreaker HalfOpen=1/Open=2）的继任者：熔断引擎统一为
// concurrency/breaker（双引擎合一）后，breaker.State → resilience.CircuitState
// 的转换只走 resilience.CircuitStateFromBreakerValue 单源桥，本钉子钉的是桥
// 输入侧的数值序。
var (
	_ [0]struct{} = [resilience.BreakerValueClosed - int(breaker.StateClosed)]struct{}{}
	_ [0]struct{} = [resilience.BreakerValueOpen - int(breaker.StateOpen)]struct{}{}
	_ [0]struct{} = [resilience.BreakerValueHalfOpen - int(breaker.StateHalfOpen)]struct{}{}
)

// defaultBreakerOptions 是 per-service 熔断器的缺省模板（#348）：作为
// WithBreakerOptions 用户模板**未覆盖槽位**的缺省层，在 per-service 实例化点
// （breakerTemplate.newBreaker）先铺底、用户模板随后覆盖同槽位——不在
// newFactoryConfig 构造期与用户选项并列铺底（整体替换语义下那等于把缺省
// 模板交给用户模板一锅端）。
//
// 与旧 gobreaker 缺省的映射：ReadyToTrip(ConsecutiveFailures > 5) →
// WithConsecutiveFailures(6)；Timeout 30s（open→half-open）→ WithCooldown(30s)；
// Interval 10s（closed 计数窗）→ canonical 缺省统计窗恰为 DefaultWindow=10s，
// 无需显式选项；MaxRequests 无对应（canonical 半开同时只放一个挂起探测）。
func defaultBreakerOptions() []breaker.BreakerOption {
	return []breaker.BreakerOption{
		breaker.WithConsecutiveFailures(6),
		breaker.WithCooldown(30 * time.Second),
	}
}

// factoryConfig 是端点工厂的可配置项。
type factoryConfig struct {
	breakerOpts []breaker.BreakerOption
	metrics     *resilience.Metrics
	// selector 非空时全服务共用该节点选择器（WithSelector 注入），
	// 覆盖服务治理配置中的 lb 策略。
	selector loadbalance.Selector
	// poolMaxSize/poolIdleTTL 是 gRPC 连接池参数（#231）；0 表示取池默认值
	// （defaultMaxPoolSize / defaultIdleTTL）。HTTP 工厂忽略。
	poolMaxSize int
	poolIdleTTL time.Duration
}

// EndpointFactoryOption 是端点工厂（HTTP/gRPC）的配置函数类型。
type EndpointFactoryOption func(*factoryConfig)

// WithBreakerOptions 设置 per-service 熔断器的 breaker.BreakerOption 用户模板
// （BREAKING：旧 `WithBreakerSettings(gobreaker.Settings)` 随 sony/gobreaker
// 依赖一并删除；熔断引擎统一为 concurrency/breaker——矩阵规范引擎）。
//
// 模板在工厂内按服务实例化：每次 per-service 首建即
// `breaker.NewBreaker(kind+":"+service, opts...)`。失败判定固定为
// "4xx 不计熔断失败"（breakerSuccessful：调用方请求错误与对端健康无关）。
//
// 合并语义（#348，实现与承诺对齐）：本选项的模板是**缺省模板之上的未覆盖
// 槽位定制**，不是整体替换——实例化时先应用缺省模板 defaultBreakerOptions
// （WithConsecutiveFailures(6) + WithCooldown(30s)），再应用本模板，同槽位
// 后者生效（引擎 newBreakerConfig「铺底后逐项应用」的单源语义）。因此：
//   - 只传 WithCooldown(60s)：连续失败缺省 6 仍在（修复前整体替换会静默
//     丢弃它，计数型触发落到引擎缺省 0=关闭，低 QPS 依赖永不熔断）；
//   - 显式传 WithConsecutiveFailures(3)：覆盖缺省 6。
//
// 槽位**可覆盖、不可摘除**（引擎契约）：WithCooldown 无合法「取消」入参
// （引擎对 d<=0 panic；「回落 probeTimeout」只能以不传表达，本工厂恒有缺省）；
// 计数型关闭用 WithConsecutiveFailures(0) 显式表达（引擎允许 0=关闭）。
// 多次调用本选项以最后一次的用户模板为准。
//
// 槽位说明：熔断状态变化事件槽位由工厂独占（WithBreakerStateChangeEvent，
// 做迁移日志与 resilience 指标打点，最后应用、不被模板漂移）；模板里再传
// 状态变化事件钩子会被工厂接线覆盖。
func WithBreakerOptions(opts ...breaker.BreakerOption) EndpointFactoryOption {
	return func(c *factoryConfig) {
		c.breakerOpts = opts
	}
}

// WithPoolMaxSize 设置 gRPC 连接池最大连接数（#231，缺省
// defaultMaxPoolSize=128）。仅对 NewGRPCEndpointFactory 生效，HTTP 工厂
// 忽略。maxSize <= 0 是构造期非法值（fail-fast panic，AGENTS.md Option
// 总则）——显式配置一个非正上限没有可用语义，静默回退默认值会掩盖配置错误。
func WithPoolMaxSize(maxSize int) EndpointFactoryOption {
	return func(c *factoryConfig) {
		if maxSize <= 0 {
			panic("nns-endpoint: WithPoolMaxSize requires maxSize > 0")
		}
		c.poolMaxSize = maxSize
	}
}

// WithPoolIdleTTL 设置 gRPC 连接池空闲连接驱逐时间（#231，缺省
// defaultIdleTTL=10m）。仅对 NewGRPCEndpointFactory 生效，HTTP 工厂忽略。
// idleTTL <= 0 是构造期非法值（fail-fast panic，AGENTS.md Option 总则）。
//
// 取 ≤0 会退化为「任何 Get 都视为空闲超龄」或「永不超龄」，与运维意图
// 不一致且难以从行为反推，故显式拒绝。
func WithPoolIdleTTL(idleTTL time.Duration) EndpointFactoryOption {
	return func(c *factoryConfig) {
		if idleTTL <= 0 {
			panic("nns-endpoint: WithPoolIdleTTL requires idleTTL > 0")
		}
		c.poolIdleTTL = idleTTL
	}
}

// WithSelector 注入节点选择器（loadbalance.Selector），覆盖服务治理配置
// 中的 lb 策略；nil 被忽略（含 typed-nil，#379，由 isNilSelector 同判）。
// 未注入时按服务配置的 Lb 字段经 loadbalance.NewSelector 以规范策略名构造
// （不可识别回退 roundrobin）。
func WithSelector(sel loadbalance.Selector) EndpointFactoryOption {
	return func(c *factoryConfig) {
		if !isNilSelector(sel) {
			c.selector = sel
		}
	}
}

// isNilSelector 判定 sel 是否为 nil（含 typed-nil，#379）：无类型 nil 直接
// 判等；指针/映射/切片/通道/函数等可 nil 种类用反射 IsNil 判定。接口恒等
// 判定只挡无类型 nil，(*mySelector)(nil) 这类 typed-nil 被安装为全服务共用
// injected 选择器后，会在首次请求起的每次 sel.Select 上 nil 解引用 panic。
// 同族口径：httpx#452、registry#429、metrics#241。
func isNilSelector(sel loadbalance.Selector) bool {
	if sel == nil {
		return true
	}
	switch rv := reflect.ValueOf(sel); rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// WithMetrics 启用弹性指标（熔断状态/迁移/拒绝 + 重试尝试）。
// reg 为 nil 时回退到 oekit/metrics 的平台 Registry（metrics.Registry，
// 平台 /metrics 端点暴露的自定义 registry，与 metrics#50 后
// resilience.NewMetrics 的 nil 口径一致）；确需进 prom 默认全局 registry
// 的调用方显式传 prom.DefaultRegisterer。namespace 为空时用
// "nns_endpoint"。多个工厂共享同一 Registry + namespace 时复用已注册
// collector。
//
// 注意：本仓与 httpx.WithMetrics 的 nil 语义**不同**（#144）——httpx 在调
// NewMetrics 之前自行把 nil 回填为 prom.DefaultRegisterer，本仓把 nil
// 原样透传给 resilience.NewMetrics（回退 metrics.Registry）。两仓 nil 落
// 不同 registry，调用方跨仓对齐口径时以此为准。
func WithMetrics(reg prom.Registerer, namespace string) EndpointFactoryOption {
	return func(c *factoryConfig) {
		if namespace == "" {
			namespace = "nns_endpoint"
		}
		c.metrics = resilience.NewMetrics(reg, namespace)
	}
}

// breakerTemplate 聚合"服务名 → breaker.Breaker"构造模板与工厂级共享态
// （弹性指标）。
type breakerTemplate struct {
	opts    []breaker.BreakerOption // WithBreakerOptions 的用户模板
	metrics *resilience.Metrics
}

// newFactoryConfig 合并用户选项。缺省熔断模板不在构造期铺底（#348）：
// 构造期铺底会被 WithBreakerOptions 的用户模板整体覆盖（整体替换语义下
// 「未覆盖槽位取缺省」的承诺落空），改为实例化点先铺缺省层再覆盖用户层
// ——见 breakerTemplate.newBreaker。
func newFactoryConfig(opts []EndpointFactoryOption) *factoryConfig {
	cfg := &factoryConfig{}
	for _, opt := range opts {
		opt(cfg)
	}
	return cfg
}

// newBreakerTemplate 从 factoryConfig 构造熔断模板（kind 由 breakerCache
// 注入，熔断器名固定 "kind:service"，保证实例可按名称观测）。
func newBreakerTemplate(cfg *factoryConfig) breakerTemplate {
	return breakerTemplate{opts: cfg.breakerOpts, metrics: cfg.metrics}
}

// newBreaker 实例化一个 per-service 熔断器：缺省模板先铺底，用户模板随后
// 覆盖同槽位（#348——「未覆盖项取缺省」的合并语义由引擎 newBreakerConfig
// 「铺底后逐项应用」单源背书），工厂观测接线（状态变化事件槽位）最后
// 应用——迁移打点不随模板漂移；状态变化事件槽位由工厂独占，模板里的
// 状态变化事件钩子会被工厂接线覆盖。
//
// 失败判定不在模板层（canonical 引擎的 acceptable 是每次 Do 调用参数），
// 由 HTTP/gRPC 两个工厂经 DoWithAcceptable 统一传入 breakerSuccessful
// （4xx 不计熔断失败）。
func (t breakerTemplate) newBreaker(kind, serviceName string) breaker.Breaker {
	defaults := defaultBreakerOptions()
	opts := make([]breaker.BreakerOption, 0, len(defaults)+len(t.opts)+1)
	opts = append(opts, defaults...) // 缺省层铺底（#348）
	opts = append(opts, t.opts...)   // 用户模板覆盖同槽位（后者生效）
	opts = append(opts, breaker.WithBreakerStateChangeEvent(t.observeTransition(kind, serviceName)))

	if t.metrics != nil {
		// 新建熔断器初始态必为 closed；显式置 0 让 gauge series 从创建即存在
		t.metrics.ObserveBreakerStateTyped(serviceName, kind, resilience.CircuitStateClosed, "")
	}
	return breaker.NewBreaker(kind+":"+serviceName, opts...)
}

// observeTransition 是工厂占用的结构化迁移事件接线：状态迁移始终留痕
// （logx 结构化，与 httpx 熔断观测的默认行为对齐）+ resilience 迁移指标
// （breaker.State → resilience.CircuitState 经 CircuitStateFromBreakerValue
// 单源桥转换，数值序钉子见本文件顶部）。
func (t breakerTemplate) observeTransition(kind, serviceName string) func(breaker.StateChangeEvent) {
	return func(ev breaker.StateChangeEvent) {
		epLog.Warn("circuit breaker state change", "breaker", ev.Meta.Name,
			"from", ev.From.String(), "to", ev.To.String())
		if t.metrics == nil {
			return
		}
		from, err := resilience.CircuitStateFromBreakerValue(int(ev.From))
		if err != nil {
			// canonical 引擎不会产生界外状态；自定义实现违约时不得静默归
			// closed（指标说谎），记 Warn 跳过该次迁移打点
			epLog.Warn("circuit breaker returned invalid state, skip transition metric",
				"breaker", ev.Meta.Name, logx.ErrKey, err)
			return
		}
		to, err := resilience.CircuitStateFromBreakerValue(int(ev.To))
		if err != nil {
			epLog.Warn("circuit breaker returned invalid state, skip transition metric",
				"breaker", ev.Meta.Name, logx.ErrKey, err)
			return
		}
		t.metrics.ObserveTransitionTyped(serviceName, kind, from, to, "")
	}
}
