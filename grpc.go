package endpoint

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	nnsclient "github.com/oekit/nns/client"

	"github.com/oekit/metrics/resilience"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"

	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/registry"
	"github.com/oekit/registry/sdbridge"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// ErrFactoryClosed 表示端点工厂已 Close（终结操作）后仍调用其端点（#148）。
// errors.Is 可判定；Close 后存量端点闭包一律短路返回本哨兵（包装为
// localError——本地确定性错误，不计熔断样本、不做节点 EWMA 惩罚），
// 不再触达底层连接池。优雅停机窗口在途请求、双路关停竞态下未同步的
// 消费方都拿到明确错误，而不是静默复活池里的连接。
var ErrFactoryClosed = errors.New("nns-endpoint: endpoint factory closed")

// GRPCRequest gRPC 端点请求参数。
type GRPCRequest struct {
	ServiceName     string
	GrpcServiceName string
	Method          string
	// Request 是请求消息，必须实现 proto.Message（默认 proto codec 只
	// 接受该类型）。不满足时端点在发起调用前直接报错，而不是让编解码
	// 失败发生在 Invoke 深处、错误形态晦涩。
	Request any
	// Reply 是接收响应的类型化消息指针，由调用方传入（如
	// &helloworld.HelloReply{}），端点的返回值就是它。必填。
	//
	// #71/#73：此前解码目标是 var reply any（&reply 是 *any），默认
	// proto codec 的 Unmarshal 要求 proto.Message，类型化响应永远拿
	// 不到——gRPC happy path 从未跑通过。
	Reply proto.Message
	// Timeout 是单次调用超时；0 时回退服务治理 ReadTimeout，两级均
	// 未配置时兜底 defaultCallTimeout（#75）。
	Timeout time.Duration
}

// GRPCEndpointFactory gRPC 端点工厂，负责创建 gRPC 端点并管理连接池和熔断器。
//
// balancer 与熔断器均按服务名分片：balancer 缓存避免有状态策略（轮询）因
// 计数器重置失效；熔断器按服务隔离，避免单个依赖故障熔断全工厂。
// balancer/熔断器均在端点闭包内按调用获取（balancerCache 读锁命中，开销可忽略），
// 配置热更新（ResetBalancer）对已创建的端点同样生效。服务配置（超时等）在每次
// 调用时从内存读取，支持 WatchService 热更新。
type GRPCEndpointFactory struct {
	client        *nnsclient.ServiceClient
	pool          *GRPCPool
	selectorCache *selectorCache
	breakers      *breakerCache
	metrics       *resilience.Metrics
	// configChangeHandle 是构造期在 client 上注册的配置变更回调句柄，
	// Close 时据此注销（#135）：不注销则 client 经回调闭包长持已废弃
	// 工厂（selectorCache/breakers/pool 无法回收），配置事件继续打在
	// 死工厂上。
	configChangeHandle *nnsclient.ConfigChangeHandle
	// closed 是工厂的终态登记（#148）：Close 置位后，存量端点闭包
	// 短路返回 ErrFactoryClosed——优雅停机窗口的在途端点调用拿到明确
	// 错误，而不是触达已终结的连接池（或静默复活连接）。atomic：端点
	// 闭包读不持工厂锁，与 Close 无同一把锁的 happens-before。
	closed    atomic.Bool
	closeOnce sync.Once // Close 防重入（仓规「Close + sync.Once」守卫落在组件自身方法体）
}

// grpcMetricsKind 是本工厂在弹性指标里的 kind 标签值。
const grpcMetricsKind = "nns-grpc"

// NewGRPCEndpointFactory 根据服务客户端创建 gRPC 端点工厂实例。
// opts 定制 per-service 熔断参数（WithBreakerOptions）等行为。
// 注意：gRPC 端点不做换实例重试——streaming/非幂等 RPC 的重试语义
// 复杂（需 header/ trailers 透传配合），如需重试在业务层按方法粒度实现。
func NewGRPCEndpointFactory(c *nnsclient.ServiceClient, opts ...EndpointFactoryOption) *GRPCEndpointFactory {
	cfg := newFactoryConfig(opts)
	tmpl := newBreakerTemplate(cfg)
	f := &GRPCEndpointFactory{
		client: c,
		// #231：池容量/空闲驱逐 TTL 可经 WithPoolMaxSize/WithPoolIdleTTL
		// 配置；0 值由 newGRPCPool 回退默认（128 / 10m）。
		pool:          newGRPCPool(cfg.poolMaxSize, cfg.poolIdleTTL),
		selectorCache: newSelectorCache(c, cfg.selector),
		breakers:      newBreakerCache(grpcMetricsKind, tmpl),
		metrics:       tmpl.metrics,
	}

	// 配置变更时重置选择器缓存。#135：注册即存句柄——工厂级恰好一次
	// 注册（构造期），Close 按句柄注销；OffConfigChange 幂等，重复 Close 安全。
	f.configChangeHandle = c.OnConfigChange(func(serviceName string) {
		f.selectorCache.reset(serviceName)
	})

	return f
}

// ResetSelector 清除指定服务的节点选择器缓存，下次调用时按最新配置重建。
func (f *GRPCEndpointFactory) ResetSelector(serviceName string) {
	f.selectorCache.reset(serviceName)
}

// MakeEndpoint 为指定服务创建 gRPC 端点，包含负载均衡、连接池和熔断逻辑。
// balancer 与熔断器在闭包内按调用获取，ResetBalancer/配置热更对存量端点生效。
//
// 传输安全（#77）：opts 必须显式包含传输凭据——明文传
// grpc.WithTransportCredentials(insecure.NewCredentials())，TLS 传对应
// TransportCredentials。连接池不再默认注入 insecure 凭据，缺凭据的
// 调用会得到 grpc 的 "no transport security set" 错误（此前是静默明文）。
func (f *GRPCEndpointFactory) MakeEndpoint(serviceName string, opts ...grpc.DialOption) (Endpoint, error) {
	return func(ctx context.Context, request any) (any, error) {
		// #374：导出入口 nil ctx 归一（矩阵口径 pkg/contextx.OrBackground），
		// 与 network#401、etcdx#353 一致——否则首请求即
		// context.WithTimeout(nil, ...) panic。
		ctx = contextx.OrBackground(ctx)

		// #148：工厂 Close 后端点闭包短路报错——存量端点在优雅停机窗口
		// 被路由注册表/调用方再次调用是常态场景，必须显式拒绝而不是触达
		// 已终结的连接池。本地确定性错误（localError）：不计熔断样本、
		// 不做节点 EWMA 惩罚、不换实例重试。
		if f.closed.Load() {
			return nil, localErrorf("%w (service=%s)", ErrFactoryClosed, serviceName)
		}

		req, ok := request.(GRPCRequest)
		if !ok {
			return nil, pkgerrors.New("invalid request type, expected GRPCRequest")
		}

		// #71/#73：默认 proto codec 只接受 proto.Message。请求/响应的
		// 类型约束在发起调用前校验，缺 Reply 或 Request 非 proto 消息
		// 直接报配置性错误，而不是把裸 *any 塞给 Invoke 在 codec 深处
		// 报晦涩的编解码错误（响应此前永远拿不到）。
		if req.Reply == nil {
			return nil, pkgerrors.New("GRPCRequest.Reply must be a non-nil proto.Message pointer (e.g. &helloworld.HelloReply{}) to receive the response")
		}
		if _, ok := req.Request.(proto.Message); !ok {
			return nil, pkgerrors.Newf("invalid request type %T: gRPC request must implement proto.Message", req.Request)
		}

		instances, err := f.client.GetInstances(ctx, serviceName)
		if err != nil {
			return nil, pkgerrors.Wrapf(err, "get instances")
		}

		if len(instances) == 0 {
			return nil, registry.ErrNoInstances
		}

		sel, err := f.selectorCache.getOrCreate(ctx, serviceName)
		if err != nil {
			return nil, err
		}
		// 权重经 sdbridge.WeightOrDefault 归一（#266 单源，与 httpx.SelectorNodes
		// 同款）：此前 raw Weight 直传——正确性建立在 nns/client 发布点
		// updateCache 的 normalizeInstanceWeights 不变量上，任何 provider
		// 绕过该归一直接注入实例（如直连 Subscriber）时，weightedSelector
		// 会把 <=0 视为 1、流量分布先漂。本地归一后不再依赖上游不变量。
		// 地址保持裸 Addr()（gRPC target，不加 scheme——与 HTTP 路径的
		// instanceScheme 前缀不同）。
		nodes := loadbalance.NodesFrom(instances,
			func(i registry.Instance) string { return i.Addr() },
			func(i registry.Instance) float64 {
				return sdbridge.WeightOrDefault(i.Weight, registry.DefaultInstanceWeight)
			},
			func(i registry.Instance) map[string]string { return i.Metadata },
			func(i registry.Instance) string { return i.Service },
		)
		n, done, err := sel.Select(ctx, nodes)
		if err != nil {
			// #137：选点失败是本地确定性错误（候选集与过滤条件给定后重试
			// 同一输入恒失败，且无节点被选中、不构成后端故障样本）——包装为
			// localError，与 HTTP 路径（attemptOnce）及 errors.go 的
			// localError 契约一致：消费方按 localFault/callerFault 归类时
			// 不再误判为节点/网络故障。
			return nil, localErrorf("select node: %w", err)
		}

		conn, err := f.pool.Acquire(ctx, n.Address(), opts...)
		if err != nil {
			// #215：Acquire 失败面全是本地错误（池满 max size reached、池已
			// Close 的 ErrPoolClosed、拨号配置错误，见 pool.go），与被选节点
			// 的健康无关——done 回写 Err: nil，不惩罚「碰巧被选中的节点」：
			// p2c makeDone 对非 nil Err 一律追加惩罚时长，池满期间每次调用
			// 选中的节点都吃固定 EWMA 惩罚，本地容量问题会系统性拉偏流量
			// 分布。与 #97（熔断拒绝不回写节点惩罚）同一红线、与 #124
			// （调用错误经 nodeFaultErr 归一为 nil）同一口径；错误本身仍经
			// 返回值透出（"get grpc conn" 包装），与 #137 选点失败路径同为
			// 本地确定性错误形态、不打日志。
			done(ctx, loadbalance.DoneInfo{Err: nil, CallerFault: true})
			return nil, pkgerrors.Wrapf(err, "get grpc conn")
		}
		// #99：借出记在途引用，调用结束归还——空闲驱逐不会关闭有在途
		// 引用的连接。直接使用池的长生命周期流式调用方同样经
		// Acquire/Release 获得驱逐保护。
		defer f.pool.Release(n.Address(), conn)

		// #75：两级超时均缺配（0）时兜底 defaultCallTimeout，而非
		// WithTimeout(ctx, 0) 的立即 DeadlineExceeded
		timeout := resolveCallTimeout(serviceName, req.Timeout, f.client.GetServiceBasic(serviceName).ReadTimeout)

		callCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		fullMethod := fmt.Sprintf("/%s/%s", req.GrpcServiceName, req.Method)

		// 熔断样本口径（与 HTTP 工厂一致）：一次调用计一个样本，失败判定
		// 走 breakerSuccessful（4xx 与调用方错误不计，#123/#124/#140）。
		invokeErr := f.breakers.getOrCreate(serviceName).DoWithAcceptable(callCtx, func() error {
			// 解码目标是调用方传入的类型化 Reply 指针（#71/#73）
			return conn.Invoke(callCtx, fullMethod, req.Request, req.Reply)
		}, breakerSuccessful)

		// #97：熔断拒绝必须在 done 回写**之前**拦截——Do 即刻返回哨兵
		// ErrCircuitOpen 时调用从未发出（熔断器没有执行 fn），把拒绝按 Err
		// 回写到本次 Select 选中的节点，会让 p2c 在熔断打开期间持续给健康
		// 节点记故障 EWMA（makeDone 对非 nil Err 追加惩罚时长），真实肇事
		// 节点反而可能 EWMA 最低，熔断恢复后流量分布被反向扭曲。HTTP 路径
		// 的 done 在 attemptOnce 内（Do 包在重试循环外），熔断拒绝不会到达
		// attemptOnce，天然无此问题——此处显式跳过回写对齐。
		//
		// #58/#133：open 与 half-open（探测在飞）拒绝同属熔断拒绝，映射
		// 收敛到 rejectIfCircuitOpen 单源（ErrCircuitOpen + ObserveRejected）。
		if rejErr := rejectIfCircuitOpen(invokeErr, serviceName, grpcMetricsKind, f.metrics); rejErr != nil {
			return nil, rejErr
		}

		// done 回写与 http.go 同构（#57）：本次调用的最终结果确定后回调——
		// 此前只在 pool.Get 失败路径回调一次，Invoke 结果从不回写 ⇒ p2c 的
		// 节点级 EWMA 恒 0，故障/慢节点永不降权。
		//
		// #124：回写错误经 nodeFaultErr 归属过滤——gRPC 调用方错误码
		// （InvalidArgument/NotFound/PermissionDenied 等，HTTP 4xx 同构
		// 语义，见 grpcCallerCode）归一为 nil：参数校验失败风暴不得把
		// p2c 流量推离只是碰上坏请求的健康节点，熔断样本
		// （breakerSuccessful）与均衡器样本的错误归属保持同一口径。
		// 节点/网络错误（Internal/Unavailable/DeadlineExceeded 等）原样
		// 回写，EWMA 惩罚语义不变（#74）。
		done(ctx, loadbalance.DoneInfo{
			Err:         nodeFaultErr(invokeErr),
			CallerFault: errors.Is(invokeErr, context.Canceled),
		})

		if invokeErr != nil {
			return nil, invokeErr
		}

		return req.Reply, nil
	}, nil
}

// Close 关闭 gRPC 端点工厂持有的资源：先登记终态（此后存量端点闭包
// 短路返回 ErrFactoryClosed，#148），再注销构造期在 client 上注册的
// 配置变更回调（#135，不注销则 client 经回调闭包长持已废弃工厂、配置
// 事件继续打在死工厂上），最后关闭连接池。OffConfigChange 与 pool.Close
// 均幂等，Close 可安全重复调用。
//
// 签名即仓规「Close(ctx) error」单入口（2026-11-28 治理波 B1 契约燃尽）：
// 重复调用收编进组件自身 sync.Once（首次之外立即返回，各子步本就幂等，
// 行为等价）；ctx 透传连接池 Close（其当前口径不参与有界化：终态置位 +
// 同步关连接，无排空等待窗口），错误恒 nil。
func (f *GRPCEndpointFactory) Close(ctx context.Context) error {
	f.closeOnce.Do(func() {
		f.closed.Store(true)
		f.client.OffConfigChange(f.configChangeHandle)
		f.configChangeHandle = nil
		f.pool.Close(ctx)
	})
	return nil
}
