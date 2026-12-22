package endpoint

import (
	"context"
	"errors"
	"fmt"
	"time"

	breaker "github.com/oekit/concurrency/breaker"
	retryhttpx "github.com/oekit/concurrency/retry/httpx"
	"github.com/oekit/httpx"
	"github.com/oekit/metrics/resilience"
	pkgerrors "github.com/oekit/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrCircuitOpen 表示熔断器处于打开状态、请求被拒绝。
//
// 与 httpx.ErrCircuitOpen 是同一 sentinel：endpoint 工厂与 httpx.Client 的
// 熔断行为共用一个可判定错误，消费方 errors.Is 任一别名均可识别，
// 不必同时 import 两个包。
var ErrCircuitOpen = httpx.ErrCircuitOpen

// rejectIfCircuitOpen 判定熔断 Do 的错误是否熔断拒绝（#58）：
// canonical 引擎（concurrency/breaker）在 open 态与 half-open 态（挂起探测
// 在飞）拒绝时返回同一哨兵 breaker.ErrCircuitOpen——映射 ErrCircuitOpen
// （errors.Is 可判定）并计弹性指标 ObserveRejected。
//
// 非熔断拒绝返回 nil，调用方继续原错误路径。此前该映射在 HTTP/gRPC 两个
// 工厂的 MakeEndpoint 里逐行重复、仅 kind 常量不同（#133）：#58 的映射规则
// 再演进（如新增半开状态细分）需要同步两处——收敛为本单源。
func rejectIfCircuitOpen(err error, service, kind string, m *resilience.Metrics) error {
	if !errors.Is(err, breaker.ErrCircuitOpen) {
		return nil
	}
	if m != nil {
		m.ObserveRejected(service, kind, "")
	}
	return pkgerrors.Wrap(ErrCircuitOpen, "circuit open", "service", service)
}

// statusError 携带 HTTP 状态码的响应错误，供熔断/重试按状态码分类。
type statusError struct {
	code int
	err  error
	// retryAfter 是本次响应的 Retry-After 建议（#231）：429/503 配
	// Retry-After 是限流的标准形态，重试等待据此退避而不是恒走固定
	// attemptBackoff。hasRetryAfter 区分「未携带」与「Retry-After: 0」
	// （0 是合法建议：立即重试），与 pkg/httpjson.ParseRetryAfter 的
	// (d, ok) 口径一致。
	retryAfter    time.Duration
	hasRetryAfter bool
}

func (e *statusError) Error() string { return e.err.Error() }
func (e *statusError) Unwrap() error { return e.err }

// retryAfterHintOf 提取错误链中 statusError 携带的 Retry-After 建议。
// ok=false 表示响应未携带可解析的建议（或不是 HTTP 状态错误），调用方
// 回退固定 attemptBackoff。
func retryAfterHintOf(err error) (time.Duration, bool) {
	var se *statusError
	if errors.As(err, &se) && se.hasRetryAfter {
		return se.retryAfter, true
	}
	return 0, false
}

// httpStatus 从错误链中提取 HTTP 状态码；ok=false 表示非 HTTP 状态错误
// （网络层错误，无状态码）。
func httpStatus(err error) (code int, ok bool) {
	var se *statusError
	if errors.As(err, &se) {
		return se.code, true
	}
	return 0, false
}

// localError 本地确定性错误（请求体序列化、响应解码、选点失败等，#123）。
// 这类错误在本地即可判定失败、重试同一输入恒失败，且不是被选节点的
// 故障——不换实例重试、不计熔断样本、不做节点 EWMA 惩罚。
type localError struct {
	err error
}

func (e *localError) Error() string { return e.err.Error() }
func (e *localError) Unwrap() error { return e.err }

// localErrorf 构造本地确定性错误，包装风格与 fmt.Errorf 一致（%w 保留
// 底层错误，errors.Is 可穿透判定）。
func localErrorf(format string, args ...any) error {
	return &localError{err: fmt.Errorf(format, args...)}
}

// localFault 判定错误链中是否含本地确定性错误（errors.As 穿透包装层）。
func localFault(err error) bool {
	var le *localError
	return errors.As(err, &le)
}

// grpcCallerCode 判定 gRPC 错误码是否为调用方错误码：按 grpc-go 官方
// HTTP 状态映射落在 4xx 区间的码（#124）。这些码与 HTTP 4xx 同构——
// 错误归属调用方的请求本身（参数非法、目标不存在、未授权、调用方
// 主动取消等），与被选节点的健康无关；服务端/网络侧错误码
// （Internal/Unavailable/DeadlineExceeded 等 5xx 语义）不在此列。
func grpcCallerCode(c codes.Code) bool {
	switch c {
	case codes.Canceled, codes.InvalidArgument, codes.NotFound, codes.AlreadyExists,
		codes.PermissionDenied, codes.ResourceExhausted, codes.FailedPrecondition,
		codes.Aborted, codes.OutOfRange, codes.Unauthenticated:
		return true
	default:
		return false
	}
}

// callerFault 判定错误是否归属调用方（错误归属分类面，#123/#124/#140）。
//
// 四类调用方错误：
//   - 调用方主动取消（context.Canceled，含包装链）：请求放弃不是节点故障；
//   - 本地确定性错误（localError）：序列化/解码/选点在本地即失败，
//     请求可能根本未到达节点；
//   - HTTP 1xx/3xx/4xx（statusError）：4xx 是请求错误；3xx（重定向）是
//     确定性响应——对端健康且正常应答，只是调用方需要跟随/改写跳转；
//     1xx 同为非故障应答。三者均与节点健康无关（#140：此前 3xx 落在
//     「非调用方错误」一侧，恒返回 302 的健康服务第 6 次调用即被熔断、
//     节点被 EWMA 惩罚，与本文件声明的「对齐 httpx 的 >=500 失败判定」
//     正好相反）；
//   - gRPC 调用方错误码：HTTP 4xx 的同构语义（grpcCallerCode）。
//
// HTTP 状态码的口径由此收敛为单一判据「code < 500 = 非节点故障」：
// 熔断失败 ⇔ 5xx 或网络错误，与 httpx.WithCircuitBreaker 完全一致。
//
// 该判定是熔断（breakerSuccessful）、换实例重试（retryable）与均衡器
// done 回写（nodeFaultErr）三个消费点的同一口径——错误归属决定弹性
// 信号归谁，调用方的坏请求不构成对节点的指控。
func callerFault(err error) bool {
	if err == nil {
		return false
	}
	// 调用方主动取消（context.Canceled，含包装链）：请求放弃不是节点故障，
	// 不计熔断失败、不惩罚节点、不换实例重试（与重试面 IsTransportRetryable
	// 的「ctx 取消是调用方收手」同口径）。
	if errors.Is(err, context.Canceled) {
		return true
	}
	if localFault(err) {
		return true
	}
	if code, ok := httpStatus(err); ok {
		// #140：4xx 与 1xx/3xx 都算调用方侧（非节点故障）——只有 5xx
		// 构成节点/网络故障（对齐 httpx 的 >=500 失败判定）。
		return code < 500
	}
	// 非 gRPC status 错误经 status.Code 归一为 Unknown（5xx 语义）：
	// 未知错误按节点/网络故障处理，与既有行为一致。
	return grpcCallerCode(status.Code(err))
}

// nodeFaultErr 是均衡器 done 回写的错误归属面（#124）：返回值非 nil
// 才构成 p2c 的节点 EWMA 故障惩罚。调用方错误（callerFault）归一为
// nil——「碰巧被选中的节点」不因调用方的坏请求降权，流量分布不被
// 调用方错误扭曲；节点/网络错误原样透传，故障/慢节点照常降权（#74）。
func nodeFaultErr(err error) error {
	if callerFault(err) {
		return nil
	}
	return err
}

// breakerSuccessful 是熔断 DoWithAcceptable 的默认 acceptable 判定
// （acceptable 返回 true = 本次结果不计熔断失败）。
//
// 判定维度是错误归属（#123/#124/#140）：调用方错误（HTTP 1xx/3xx/4xx /
// gRPC 调用方错误码 / 本地确定性编解码错误，见 callerFault）不计熔断
// 失败——与对端服务健康无关，若计入，单个调用方的 bug 请求或一串正常
// 的 302 重定向（#140）足以把健康依赖熔断，惩罚所有调用方。网络错误与
// 5xx 仍计失败（对齐 httpx.WithCircuitBreaker 的 >=500 失败判定）。
func breakerSuccessful(err error) bool {
	return err == nil || callerFault(err)
}

// retryable 判定错误是否值得换实例重试。
//
// 判定走矩阵单源（#203，与 httpx defaultRetryIf 同口径——godoc 宣称的
// 「与 httpx 同口径」自此由同一判定实现背书，不再两处漂移）：
//   - 本地确定性错误（序列化/解码/选点，#123）：重试同一输入恒失败，
//     不可重试——此前它们无 statusError 被判为可重试网络错误，每个坏
//     请求白打 (1+Retry) 次真实 HTTP；
//   - 有 statusError 的 HTTP 响应错误：concurrency/retry/httpx.Retryable
//     ——429 与 5xx 可重试（**行为变更：429 此前与 4xx 同侧不重试**，
//     自此与 httpx 的限流语义对齐），其余 1xx/3xx/4xx 是确定性响应/
//     请求错误不重试（#140：3xx 与 4xx 同侧——重定向不重试）；
//   - 无 statusError 的网络错误：IsTransportRetryable——ctx 取消/超时
//     （errors.Is 判定，含包装链）是调用方主动放弃，不重试（此前被判
//     可重试，紧循环白烧重试预算）；其余网络错误（对端故障/瞬态网络
//     问题）换节点有意义，可重试。
func retryable(err error) bool {
	if localFault(err) {
		return false
	}
	if code, ok := httpStatus(err); ok {
		return retryhttpx.Retryable(code)
	}
	return retryhttpx.IsTransportRetryable(err)
}
