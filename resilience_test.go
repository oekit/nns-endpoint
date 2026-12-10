package endpoint

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	breaker "github.com/oekit/concurrency/breaker"
	"github.com/oekit/logx"
	nnsclient "github.com/oekit/nns/client"
	"github.com/oekit/nns/metadata"
	"github.com/oekit/registry"
)

// newFactoryWithServers 构造带自定义服务配置与多个静态实例的 HTTP 工厂。
// 显式 Init 使 localServiceConfig 进入 depService（GetServiceBasic 才能读到），
// 与生产路径一致；mock 模式下 Init 无网络依赖。
func newFactoryWithServers(t *testing.T, cfg *metadata.ServiceBasic, factories map[string][]func() (string, int)) *HTTPEndpointFactory {
	t.Helper()
	opts := []nnsclient.ClientOption{nnsclient.WithMockMode(true)}
	for svc, makers := range factories {
		instances := make([]registry.Instance, 0, len(makers))
		for _, mk := range makers {
			host, port := mk()
			instances = append(instances, registry.Instance{IP: host, Port: port})
		}
		opts = append(opts, nnsclient.WithStaticInstances(svc, instances))
	}
	if cfg != nil {
		opts = append(opts, nnsclient.WithLocalServiceConfig("svc-a", cfg))
	}
	c := nnsclient.New(opts...)
	if err := c.LoadDepService(context.Background(), []string{"svc-a"}); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return NewHTTPEndpointFactory(c)
}

func localServiceConfig(retry int) *metadata.ServiceBasic {
	return &metadata.ServiceBasic{
		ServiceName: metadata.ServiceName{FullName: "svc-a"},
		ConnectionConfig: metadata.ConnectionConfig{
			ReadTimeout: 3000,
			Lb:          metadata.LbRoundRobin,
			Retry:       retry,
		},
	}
}

// TestHTTPEndpoint_ClientErrorNotTripBreaker 钉住"4xx 不计熔断失败"语义：
// 调用方请求错误与对端健康无关，连续 4xx 不得触发熔断。
// 修复前 4xx 与 5xx 同样计入连续失败，单调用方的坏请求会惩罚所有调用方。
func TestHTTPEndpoint_ClientErrorNotTripBreaker(t *testing.T) {
	var hits atomic.Int64
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// 远超缺省 WithConsecutiveFailures(6) 的 4xx 调用
	for i := 0; i < 10; i++ {
		if _, err := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"}); err == nil {
			t.Fatal("expected 400 error from endpoint")
		}
	}
	if got := hits.Load(); got != 10 {
		t.Fatalf("expected exactly 10 hits (no retry on 4xx), got %d", got)
	}
	// 熔断器必须仍是 closed
	if state := factory.breakers.getOrCreate("svc-a").State(); state != breaker.StateClosed {
		t.Fatalf("expected breaker closed after 10 consecutive 4xx, got %v", state)
	}
}

// TestHTTPEndpoint_RetryOnNextInstance 钉住换实例重试语义：
// ServiceBasic.Retry=2 时，首个实例 5xx 后换下一实例重试，第三次成功即整体成功。
func TestHTTPEndpoint_RetryOnNextInstance(t *testing.T) {
	bad1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad1.Close()
	bad2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer bad2.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer good.Close()

	bad1Host, bad1Port := parseHostPort(bad1.URL)
	bad2Host, bad2Port := parseHostPort(bad2.URL)
	goodHost, goodPort := parseHostPort(good.URL)

	// roundrobin：三个实例按序轮转，第 1 次调用依次落在 bad1/bad2/good
	factory := newFactoryWithServers(t, localServiceConfig(2), map[string][]func() (string, int){
		"svc-a": {
			func() (string, int) { return bad1Host, bad1Port },
			func() (string, int) { return bad2Host, bad2Port },
			func() (string, int) { return goodHost, goodPort },
		},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	var result struct {
		OK bool `json:"ok"`
	}
	if _, err := ep(context.Background(), HTTPRequest{
		Method: http.MethodGet, Path: "/x", Result: &result,
	}); err != nil {
		t.Fatalf("expected success via instance retry, got: %v", err)
	}
	if !result.OK {
		t.Fatal("expected response body to be decoded")
	}
}

// TestHTTPEndpoint_RetryExhaustedReturnsLastError 钉住重试耗尽语义：
// 全部实例 5xx 且重试次数用尽时返回最后一次错误，且每次尝试都真实发出。
func TestHTTPEndpoint_RetryExhaustedReturnsLastError(t *testing.T) {
	var hits atomic.Int64
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad.Close()
	host, port := parseHostPort(bad.URL)

	factory := newFactoryWithServers(t, localServiceConfig(2), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return host, port }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}
	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
	if err == nil {
		t.Fatal("expected error after retry exhausted")
	}
	if code, ok := httpStatus(err); !ok || code != http.StatusInternalServerError {
		t.Fatalf("expected last error to carry 500, got: %v", err)
	}
	// 1 次首试 + 2 次重试（单实例场景每次重试仍落在同一实例）
	if got := hits.Load(); got != 3 {
		t.Fatalf("expected 3 attempts (1+Retry), got %d", got)
	}
}

// TestWithBreakerOptions_CustomTripThreshold 钉住熔断参数可配置：
// 定制 WithConsecutiveFailures（单次失败即 trip）+ WithCooldown 后行为随之
// 变化（旧 WithBreakerSettings{ReadyToTrip, Timeout} 的迁移形态）。
func TestWithBreakerSettings_CustomReadyToTrip(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad.Close()
	host, port := parseHostPort(bad.URL)

	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
		nnsclient.WithLocalServiceConfig("svc-a", localServiceConfig(0)),
	)
	if err := c.LoadDepService(context.Background(), []string{"svc-a"}); err != nil {
		t.Fatalf("Init: %v", err)
	}
	factory := NewHTTPEndpointFactory(c, WithBreakerOptions(
		breaker.WithConsecutiveFailures(1),
		breaker.WithCooldown(50*time.Millisecond),
		breaker.WithForcePass(time.Hour), // open 态探活关到测试窗外
	))
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// 单次失败即 trip：第一次调用失败（500），第二次必须是 ErrCircuitOpen
	if _, callErr := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"}); callErr == nil {
		t.Fatal("expected first call to fail with 500")
	}
	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen after single failure, got: %v", err)
	}
}

// TestHTTPEndpoint_DecodeErrorNotRetried 是 #123 的回归测试：2xx 响应体
// 无法解码进 Result（非 JSON 契约）是本地确定性错误——不换实例重试。
// 修复前解码错误无 statusError，retryable 判真：Retry=2 时每个坏请求
// 白打 3 次真实 HTTP（1 次首试 + 2 次换实例重试），重试结果必然同样失败。
func TestHTTPEndpoint_DecodeErrorNotRetried(t *testing.T) {
	var hits atomic.Int64
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `<html>service moved</html>`)
	}))
	defer bad.Close()
	host, port := parseHostPort(bad.URL)

	factory := newFactoryWithServers(t, localServiceConfig(2), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return host, port }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	var result map[string]any
	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x", Result: &result})
	if err == nil {
		t.Fatal("expected decode error to propagate")
	}
	if !strings.Contains(err.Error(), "unmarshal response") {
		t.Errorf("expected decode error shape preserved, got: %v", err)
	}
	// 解码失败必须恰好 1 次真实 HTTP（修复前 1+Retry=3 次）
	if got := hits.Load(); got != 1 {
		t.Fatalf("expected exactly 1 attempt (decode error must not retry), got %d", got)
	}
}

// TestHTTPEndpoint_DecodeErrorDoesNotTripBreaker 是 #123 的回归测试：
// 连续解码失败不计熔断连续失败——解码错误是调用方契约错误，不是被选
// 节点的故障。修复前每次调用给熔断器记 1 个连续失败，默认
// ReadyToTrip（ConsecutiveFailures > 5）下第 7 次调用起被 ErrCircuitOpen
// 拒绝，之后所有正常调用（含不带 Result 的）一并被拒 30s。
func TestHTTPEndpoint_DecodeErrorDoesNotTripBreaker(t *testing.T) {
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `not-json`)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// 远超缺省 WithConsecutiveFailures(6) 的解码失败调用，
	// 每次都必须保持解码错误形态（不得被 ErrCircuitOpen 掩盖）
	for range 10 {
		var result map[string]any
		if _, callErr := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x", Result: &result}); callErr == nil {
			t.Fatal("expected decode error")
		} else if errors.Is(callErr, ErrCircuitOpen) {
			t.Fatalf("decode error must not trip the breaker, got: %v", callErr)
		}
	}
	if state := factory.breakers.getOrCreate("svc-a").State(); state != breaker.StateClosed {
		t.Fatalf("expected breaker closed after 10 consecutive decode errors, got %v", state)
	}
}

// TestHTTPEndpoint_EmptyBodyWithResultSucceeds 是 #123 的回归测试：
// 2xx 空响应体（204 No Content 常见）+ Result 非 nil 视同 json null——
// 跳过解码返回保持零值的 Result。修复前 json.Unmarshal([]byte{}) 必报
// unexpected end of JSON input，且被当可重试网络错误白打 1+Retry 次。
func TestHTTPEndpoint_EmptyBodyWithResultSucceeds(t *testing.T) {
	var hits atomic.Int64
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	result := map[string]any{"preset": true}
	resp, err := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x", Result: &result})
	if err != nil {
		t.Fatalf("expected empty 2xx body to succeed (treated as json null), got: %v", err)
	}
	// 返回值必须是调用方传入的 Result 指针，且解码被跳过（预置数据保持原样）
	if resp != any(&result) {
		t.Errorf("expected caller's Result pointer back, got %T", resp)
	}
	if result["preset"] != true {
		t.Errorf("Result must be preserved untouched on empty body, got %v", result)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("expected exactly 1 attempt, got %d", got)
	}
}

// TestHTTPEndpoint_MarshalErrorDoesNotTripBreaker 是 #123 的回归测试：
// 请求体序列化失败是本地确定性错误（请求根本不会到达节点）——不计
// 熔断失败。修复前无 statusError 按网络错误计入连续失败，连续坏请求
// 会把熔断打开，殃及所有正常调用方。
func TestHTTPEndpoint_MarshalErrorDoesNotTripBreaker(t *testing.T) {
	var hits atomic.Int64
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// chan 无法 JSON 序列化：每次调用都在本地 marshal 失败，
	// 0 次真实 HTTP，且远超熔断阈值后仍必须保持 closed
	for range 10 {
		if _, callErr := ep(context.Background(), HTTPRequest{
			Method: http.MethodPost,
			Path:   "/x",
			Body:   make(chan int),
		}); callErr == nil {
			t.Fatal("expected marshal error")
		} else if strings.Contains(callErr.Error(), "circuit breaker") {
			t.Fatalf("marshal error must not trip the breaker, got: %v", callErr)
		} else if !strings.Contains(callErr.Error(), "marshal body") {
			t.Fatalf("expected marshal body error shape, got: %v", callErr)
		}
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("marshal failure never reaches the backend, got %d hits", got)
	}
	if state := factory.breakers.getOrCreate("svc-a").State(); state != breaker.StateClosed {
		t.Fatalf("expected breaker closed after 10 consecutive marshal errors, got %v", state)
	}
}

// TestHTTPEndpoint_ClientErrorNotChargedToNode 是 #124 的回归测试：
// done 回写区分错误归属——HTTP 4xx 是调用方请求错误，「碰巧被选中的
// 节点」不得被记 EWMA 故障惩罚（修复前 4xx 的非 nil Err 全量回写，
// p2c 把流量推离完全健康的节点）；节点/网络错误（5xx）仍原样回写，
// EWMA 惩罚语义不变（#57/#74）。
func TestHTTPEndpoint_ClientErrorNotChargedToNode(t *testing.T) {
	var nodeFault atomic.Bool // false=4xx（调用方错误）；true=5xx（节点错误）
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if nodeFault.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)
	host, port := parseHostPort(srv.URL)

	rec := &recordingSelector{}
	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
		// Retry=0：本测试钉 done 错误归属，5xx 阶段不换实例重试
		//（否则 500 一次调用产生 1+Retry 个 done 样本）
		nnsclient.WithLocalServiceConfig("svc-a", localServiceConfig(0)),
	)
	if err := c.LoadDepService(context.Background(), []string{"svc-a"}); err != nil {
		t.Fatalf("LoadDepService: %v", err)
	}
	factory := NewHTTPEndpointFactory(c, WithSelector(rec))
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}
	call := func() error {
		_, callErr := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
		return callErr
	}

	// 4xx 阶段：调用报错，但节点不得被记故障惩罚
	if err := call(); err == nil {
		t.Fatal("expected 400 error from endpoint")
	}
	if errs := rec.doneErrs(); len(errs) != 1 || errs[0] != nil {
		t.Fatalf("4xx must not charge the selected node, done samples = %v", errs)
	}

	// 5xx 阶段：节点/网络错误原样回写，EWMA 惩罚语义不变
	nodeFault.Store(true)
	if err := call(); err == nil {
		t.Fatal("expected 500 error from endpoint")
	}
	errs := rec.doneErrs()
	if len(errs) != 2 {
		t.Fatalf("expected exactly 2 done samples, got %d", len(errs))
	}
	if errs[1] == nil {
		t.Fatal("5xx must keep charging the node (EWMA penalty semantics unchanged)")
	}
	if code, ok := httpStatus(errs[1]); !ok || code != http.StatusInternalServerError {
		t.Fatalf("5xx done sample must carry the status error, got: %v", errs[1])
	}
}

// TestHTTPEndpoint_RedirectDoesNotTripBreaker 是 #140 的端到端回归测试：
// HTTP 3xx（恒返回 302 的健康服务）不计熔断失败、不惩罚节点——与
// httpx.WithCircuitBreaker 的 >=500 失败判定同口径。
//
// 缺陷成因（#140）：statusError 把 3xx 包进错误链后，callerFault 的
// `code >= 400 && code < 500` 判 false ⇒ 3xx 不是调用方错误 ⇒ 熔断计失败、
// 节点被 EWMA 惩罚——恒 302 的健康服务第 6 次调用（默认
// ReadyToTrip: ConsecutiveFailures > 5）即被熔断，熔断窗口内所有调用方
// 拿 ErrCircuitOpen、后端不再被打到。变异性负对照：还原 callerFault 的
// 4xx 窄区间判定后，本测试第 6 次调用转红。
func TestHTTPEndpoint_RedirectDoesNotTripBreaker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "/moved")
		w.WriteHeader(http.StatusFound) // 恒 302：健康服务，只是重定向
	}))
	t.Cleanup(srv.Close)
	host, port := parseHostPort(srv.URL)

	rec := &recordingSelector{}
	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
		// Retry=0：每调用恰好 1 个 done 样本，断言不被重试摊薄
		nnsclient.WithLocalServiceConfig("svc-a", localServiceConfig(0)),
	)
	if err := c.LoadDepService(context.Background(), []string{"svc-a"}); err != nil {
		t.Fatalf("LoadDepService: %v", err)
	}
	factory := NewHTTPEndpointFactory(c, WithSelector(rec))
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// 恒 302 连打 10 次（修复前第 6 次即 ErrCircuitOpen）：3xx 对调用方
	// 仍是错误响应（不跟随重定向），但绝不得是熔断拒绝
	for i := 0; i < 10; i++ {
		_, callErr := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
		if callErr == nil {
			t.Fatalf("call #%d: 3xx must stay an error response for the caller", i+1)
		}
		if errors.Is(callErr, ErrCircuitOpen) {
			t.Fatalf("call #%d: circuit opened on a healthy 302 service (#140 regression)", i+1)
		}
	}

	if state := factory.breakers.getOrCreate("svc-a").State(); state != breaker.StateClosed {
		t.Fatalf("breaker state = %v, want closed (3xx must not count as breaker failure)", state)
	}

	// 节点不得被记故障惩罚：3xx 的 done 回写归一为 nil（与 4xx 同口径）
	errs := rec.doneErrs()
	if len(errs) != 10 {
		t.Fatalf("expected exactly 10 done samples, got %d", len(errs))
	}
	for i, e := range errs {
		if e != nil {
			t.Fatalf("done sample #%d must not charge the node for 3xx, got %v", i+1, e)
		}
	}
}

// TestHTTPEndpoint_429Retried 是 #203 的**行为变更**回归：429 自此与 5xx
// 同侧可重试——重试判定单源 concurrency/retry/httpx.Retryable（429 + 5xx），
// 与 httpx defaultRetryIf 的限流口径对齐；修复前 retryable 自写
// code>=500，429 与 4xx 同侧不重试。熔断口径不受影响：429 仍是调用方侧
// 错误（callerFault，code<500），不计熔断失败、不惩罚节点。
func TestHTTPEndpoint_429Retried(t *testing.T) {
	var hits atomic.Int64
	var seq atomic.Int64
	factory := newFactoryWithServers(t, localServiceConfig(1), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return parseHostPort(ratelimitedServer(t, &hits, &seq)) }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	var result struct {
		OK bool `json:"ok"`
	}
	if _, err := ep(context.Background(), HTTPRequest{
		Method: http.MethodGet, Path: "/x", Result: &result,
	}); err != nil {
		t.Fatalf("expected success after 429 retry (behavior change #203), got: %v", err)
	}
	if !result.OK {
		t.Fatal("expected response body to be decoded")
	}
	// 首试 429 + 1 次换实例重试命中 200
	if got := hits.Load(); got != 2 {
		t.Fatalf("expected 2 attempts (429 retried), got %d", got)
	}
}

// TestHTTPEndpoint_NonIdempotentPostNotRetried 是 #231 的回归：POST 5xx
// 缺省不换实例重试——修复前重试循环只看 retryable（429/5xx/网络错误），
// ServiceBasic.Retry 缺省 3 时 POST /pay、/orders 被跨实例重放，重复
// 扣款/下单。方法门只拦「重放」，首试照常发出，错误原样返回。
func TestHTTPEndpoint_NonIdempotentPostNotRetried(t *testing.T) {
	var hits atomic.Int64
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad.Close()
	host, port := parseHostPort(bad.URL)

	factory := newFactoryWithServers(t, localServiceConfig(2), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return host, port }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}
	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodPost, Path: "/pay"})
	if err == nil {
		t.Fatal("expected 500 error from POST")
	}
	if code, ok := httpStatus(err); !ok || code != http.StatusInternalServerError {
		t.Fatalf("expected last error to carry 500, got: %v", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("POST 5xx must not be replayed (idempotency gate #231), got %d attempts", got)
	}
}

// TestHTTPEndpoint_ExplicitIdempotentPostRetried 钉住显式开关语义（#231）：
// 非幂等方法置 HTTPRequest.Idempotent=true 后重试放行（如带幂等键的
// POST）——显式声明优先于方法门。
func TestHTTPEndpoint_ExplicitIdempotentPostRetried(t *testing.T) {
	var hits atomic.Int64
	var seq atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if seq.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	factory := newFactoryWithServers(t, localServiceConfig(1), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return parseHostPort(srv.URL) }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}
	var result struct {
		OK bool `json:"ok"`
	}
	if _, err := ep(context.Background(), HTTPRequest{
		Method:     http.MethodPost,
		Path:       "/orders",
		Idempotent: true,
		Result:     &result,
	}); err != nil {
		t.Fatalf("expected success via explicit idempotent retry, got: %v", err)
	}
	if !result.OK {
		t.Fatal("expected response body to be decoded")
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("expected 2 attempts with Idempotent=true, got %d", got)
	}
}

// TestHTTPEndpoint_429RetryAfterHint 是 #231 的回归：429 携带 Retry-After
// 时 attempt 间等待取 max(Retry-After, attemptBackoff)——修复前固定 50ms，
// 上游 Retry-After: 1 的重试全部落在限流窗口内。测试断言总耗时覆盖 1s
// 建议且第二次尝试成功。
func TestHTTPEndpoint_429RetryAfterHint(t *testing.T) {
	var hits atomic.Int64
	var seq atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if seq.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	factory := newFactoryWithServers(t, localServiceConfig(1), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return parseHostPort(srv.URL) }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	start := time.Now()
	var result struct {
		OK bool `json:"ok"`
	}
	if _, err := ep(context.Background(), HTTPRequest{
		Method: http.MethodGet, Path: "/x", Result: &result,
	}); err != nil {
		t.Fatalf("expected success after Retry-After backoff, got: %v", err)
	}
	elapsed := time.Since(start)
	if got := hits.Load(); got != 2 {
		t.Fatalf("expected 2 attempts, got %d", got)
	}
	if elapsed < time.Second {
		t.Fatalf("elapsed %v < Retry-After 1s: hint not honored (#231)", elapsed)
	}
}

// TestAttemptBackoffFor 钉住退避计算：无建议/建议短于下限取 attemptBackoff，
// 建议更长时取建议（#231）。不依赖真实等待，确定性覆盖 max 语义。
func TestAttemptBackoffFor(t *testing.T) {
	if got := attemptBackoffFor(&statusError{code: 500, err: errors.New("boom")}); got != attemptBackoff {
		t.Fatalf("no hint: got %v, want %v", got, attemptBackoff)
	}
	if got := attemptBackoffFor(&statusError{
		code: 429, err: errors.New("limited"), retryAfter: time.Millisecond, hasRetryAfter: true,
	}); got != attemptBackoff {
		t.Fatalf("short hint: got %v, want %v (max with attemptBackoff)", got, attemptBackoff)
	}
	if got := attemptBackoffFor(&statusError{
		code: 429, err: errors.New("limited"), retryAfter: 2 * time.Second, hasRetryAfter: true,
	}); got != 2*time.Second {
		t.Fatalf("long hint: got %v, want 2s", got)
	}
}

// ratelimitedServer 启动首个请求回 429、后续回 200 的测试服务。
func ratelimitedServer(t *testing.T, hits, seq *atomic.Int64) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if seq.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// TestHTTPEndpoint_ParentCtxCancelStopsRetry 是 #203 的回归：父 ctx 取消
// 后不再白烧重试预算。分两个面：
//   - 调用前已取消：一次尝试都不发起，错误可判 context.Canceled；
//   - 飞行中取消：首个 attempt 因取消失败后立即停止——修复前取消错误
//     被判可重试，紧循环把 (1+Retry) 次尝试全部打满。
func TestHTTPEndpoint_ParentCtxCancelStopsRetry(t *testing.T) {
	t.Run("pre-canceled ctx", func(t *testing.T) {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		factory := newFactoryWithServers(t, localServiceConfig(2), map[string][]func() (string, int){
			"svc-a": {func() (string, int) { return parseHostPort(srv.URL) }},
		})
		defer factory.Close(context.Background())

		ep, err := factory.MakeEndpoint("svc-a")
		if err != nil {
			t.Fatalf("MakeEndpoint: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // 调用前即取消
		_, err = ep(ctx, HTTPRequest{Method: http.MethodGet, Path: "/x"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got: %v", err)
		}
		if got := hits.Load(); got != 0 {
			t.Fatalf("expected 0 attempts with pre-canceled ctx, got %d", got)
		}
	})

	t.Run("cancel mid-flight stops further attempts", func(t *testing.T) {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			time.Sleep(300 * time.Millisecond) // 飞行期足够长，取消落在首试内
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		factory := newFactoryWithServers(t, localServiceConfig(2), map[string][]func() (string, int){
			"svc-a": {func() (string, int) { return parseHostPort(srv.URL) }},
		})
		defer factory.Close(context.Background())

		ep, err := factory.MakeEndpoint("svc-a")
		if err != nil {
			t.Fatalf("MakeEndpoint: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, _ = ep(ctx, HTTPRequest{Method: http.MethodGet, Path: "/x"})
		// Retry=2：修复前 3 次尝试全部打满；修复后首试取消即停，恰 1 次真实 HTTP
		if got := hits.Load(); got != 1 {
			t.Fatalf("expected exactly 1 attempt after parent cancel (retry budget not burned), got %d", got)
		}
	})
}

// TestHTTPEndpoint_BackoffBetweenAttempts 是 #203 的回归：可重试失败后的
// 换实例重试不再零延迟——attempt 间存在固定短退避（attemptBackoff），
// 全程耗时必须覆盖退避时长。修复前两次 attempt 背靠背连击持续故障的后端。
func TestHTTPEndpoint_BackoffBetweenAttempts(t *testing.T) {
	var hits atomic.Int64
	var seq atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if seq.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	factory := newFactoryWithServers(t, localServiceConfig(1), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return parseHostPort(srv.URL) }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	var result struct {
		OK bool `json:"ok"`
	}
	start := time.Now()
	if _, err := ep(context.Background(), HTTPRequest{
		Method: http.MethodGet, Path: "/x", Result: &result,
	}); err != nil {
		t.Fatalf("expected success on second attempt, got: %v", err)
	}
	elapsed := time.Since(start)
	if got := hits.Load(); got != 2 {
		t.Fatalf("expected 2 attempts, got %d", got)
	}
	// 500 失败 → attemptBackoff 退避 → 200 成功：耗时必须覆盖退避
	if elapsed < attemptBackoff {
		t.Fatalf("elapsed %v < attemptBackoff %v: retry backoff missing", elapsed, attemptBackoff)
	}
}

// capturedLogRecord 保存测试捕获的一条结构化日志记录。
type capturedLogRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

// logCaptureHandler 收集测试期间经 logx 输出的结构化日志（并发安全）。
type logCaptureHandler struct {
	mu      sync.Mutex
	records []capturedLogRecord
}

func (h *logCaptureHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *logCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	rec := capturedLogRecord{
		level: r.Level,
		msg:   r.Message,
		attrs: make(map[string]any),
	}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *logCaptureHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *logCaptureHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *logCaptureHandler) hasWarn(msgSubstr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.level == slog.LevelWarn && strings.Contains(r.msg, msgSubstr) {
			return true
		}
	}
	return false
}

func (h *logCaptureHandler) reset() {
	h.mu.Lock()
	h.records = nil
	h.mu.Unlock()
}

// installLogCapture 临时替换 logx 默认 logger 捕获结构化日志，测试结束还原。
func installLogCapture(t *testing.T) *logCaptureHandler {
	t.Helper()
	h := &logCaptureHandler{}
	prev := logx.Default()
	logx.SetDefault(logx.NewSlogLogger("nns-endpoint-test", logx.WithHandler(h)))
	t.Cleanup(func() {
		logx.SetDefault(prev)
	})
	return h
}

// TestResolveHTTPRetry_Bounds 覆盖 #307 的重试次数钳制边界：
//   - 负值钳 0（不打 Warn）；
//   - [0, maxHTTPRetry] 原样保留（不打 Warn）；
//   - > maxHTTPRetry 钳到 maxHTTPRetry 并记 Warn。
func TestResolveHTTPRetry_Bounds(t *testing.T) {
	logs := installLogCapture(t)

	for _, tc := range []struct {
		name       string
		configured int
		want       int
		wantWarn   bool
		warnKey    string
	}{
		{"negative clamped to zero with warn", -5, 0, true,
			"http endpoint retry is negative, clamping to zero"},
		{"zero unchanged", 0, 0, false, ""},
		{"within bound unchanged", 3, 3, false, ""},
		{"exact upper bound unchanged", maxHTTPRetry, maxHTTPRetry, false, ""},
		{"above upper bound clamped", maxHTTPRetry + 1, maxHTTPRetry, true,
			"http endpoint retry exceeds upper bound"},
		{"misconfigured huge value clamped", 200, maxHTTPRetry, true,
			"http endpoint retry exceeds upper bound"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.reset()
			got := resolveHTTPRetry("svc-a", tc.configured)
			if got != tc.want {
				t.Fatalf("resolveHTTPRetry(%d) = %d, want %d", tc.configured, got, tc.want)
			}
			gotWarn := tc.warnKey != "" && logs.hasWarn(tc.warnKey)
			if gotWarn != tc.wantWarn {
				t.Fatalf("warn logged = %v, want %v", gotWarn, tc.wantWarn)
			}
		})
	}
}

// TestHTTPEndpoint_RetryClampedAtUpperBound 是 #307 的端到端钉子测试：
// Nacos 配置误写 Retry=200 时，实际外呼次数必须被钳制到 maxHTTPRetry+1
// （11 次），且日志记 Warn——修复前会真实发出 201 次外呼放大后端压力。
func TestHTTPEndpoint_RetryClampedAtUpperBound(t *testing.T) {
	logs := installLogCapture(t)

	var hits atomic.Int64
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad.Close()
	host, port := parseHostPort(bad.URL)

	factory := newFactoryWithServers(t, localServiceConfig(200), map[string][]func() (string, int){
		"svc-a": {func() (string, int) { return host, port }},
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
	if err == nil {
		t.Fatal("expected error after retry exhausted")
	}
	wantAttempts := int64(maxHTTPRetry + 1)
	if got := hits.Load(); got != wantAttempts {
		t.Fatalf("retry=200 attempts = %d, want %d (clamped to maxHTTPRetry=%d + 1, #307)",
			got, wantAttempts, maxHTTPRetry)
	}
	if !logs.hasWarn("http endpoint retry exceeds upper bound") {
		t.Fatal("expected Warn log when basic.Retry exceeds maxHTTPRetry (#307)")
	}
}

// TestAttemptBackoffFor_RetryAfterClampedAtUpperBound 是 #307 的 Retry-After
// 上界钉子测试：服务端返回 Retry-After: 3600 时，建议等待必须截断到
// maxRetryAfterBackoff（30s）且日志记 Warn；测试不真实等待 30s。
func TestAttemptBackoffFor_RetryAfterClampedAtUpperBound(t *testing.T) {
	logs := installLogCapture(t)

	t.Run("direct attemptBackoffFor clamps huge hint", func(t *testing.T) {
		logs.reset()
		got := attemptBackoffFor(&statusError{
			code:          http.StatusTooManyRequests,
			err:           errors.New("rate limited"),
			retryAfter:    3600 * time.Second,
			hasRetryAfter: true,
		})
		if got != maxRetryAfterBackoff {
			t.Fatalf("attemptBackoffFor(3600s) = %v, want %v (#307)", got, maxRetryAfterBackoff)
		}
		if !logs.hasWarn("http endpoint Retry-After exceeds upper bound") {
			t.Fatal("expected Warn log when Retry-After exceeds maxRetryAfterBackoff (#307)")
		}
	})

	t.Run("HTTP 429 Retry-After 3600 header parsed and clamped", func(t *testing.T) {
		logs.reset()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer srv.Close()

		factory := newFactoryWithServers(t, localServiceConfig(1), map[string][]func() (string, int){
			"svc-a": {func() (string, int) { return parseHostPort(srv.URL) }},
		})
		defer factory.Close(context.Background())

		// 通过 doRequest 走真实 HTTP 头解析链路，再喂给 attemptBackoffFor，不真睡 30s
		_, reqErr := factory.doRequest(context.Background(), srv.URL,
			HTTPRequest{Method: http.MethodGet, Path: "/limited"}, 3*time.Second)
		if reqErr == nil {
			t.Fatal("expected 429 statusError")
		}
		got := attemptBackoffFor(reqErr)
		if got != maxRetryAfterBackoff {
			t.Fatalf("attemptBackoffFor(HTTP Retry-After: 3600) = %v, want %v (#307)", got, maxRetryAfterBackoff)
		}
		if !logs.hasWarn("http endpoint Retry-After exceeds upper bound") {
			t.Fatal("expected Warn log for HTTP Retry-After: 3600 (#307)")
		}

		// 端到端 MakeEndpoint：带短 deadline ctx 中断等待，验证完整路径触发 Warn 且快速退出
		logs.reset()
		ep, err := factory.MakeEndpoint("svc-a")
		if err != nil {
			t.Fatalf("MakeEndpoint: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err = ep(ctx, HTTPRequest{Method: http.MethodGet, Path: "/limited"})
		if err == nil {
			t.Fatal("expected error from 429 endpoint")
		}
		if elapsed := time.Since(start); elapsed >= 2*time.Second {
			t.Fatalf("endpoint backoff did not honor ctx cancel, elapsed=%v", elapsed)
		}
		if !logs.hasWarn("http endpoint Retry-After exceeds upper bound") {
			t.Fatal("expected Warn log in MakeEndpoint retry loop for Retry-After: 3600 (#307)")
		}
	})
}
