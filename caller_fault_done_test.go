package endpoint

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	breaker "github.com/oekit/concurrency/breaker"
	"github.com/oekit/httpx/loadbalance"
	nnsclient "github.com/oekit/nns/client"
	"github.com/oekit/registry"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// hookP2CSelector 构造 p2c selector + WithDoneHook 收集回写（断言 CallerFault
// 与 Err 归属的真实自适应选择器路径）。
func hookP2CSelector(t *testing.T) (loadbalance.Selector, func() []loadbalance.DoneInfo) {
	t.Helper()
	var mu sync.Mutex
	var infos []loadbalance.DoneInfo
	sel, err := loadbalance.NewSelector(loadbalance.StrategyP2C,
		loadbalance.WithDoneHook(func(_ context.Context, _ loadbalance.Node, di loadbalance.DoneInfo) {
			mu.Lock()
			infos = append(infos, di)
			mu.Unlock()
		}))
	if err != nil {
		t.Fatalf("NewSelector(p2c): %v", err)
	}
	return sel, func() []loadbalance.DoneInfo {
		mu.Lock()
		defer mu.Unlock()
		return append([]loadbalance.DoneInfo(nil), infos...)
	}
}

// TestGRPCEndpoint_AcquireFailure_CallerFaultDoneHook 用真实 p2c selector 的
// WithDoneHook 钉住 Acquire 失败回写 DoneInfo{Err:nil, CallerFault:true}：
// 本地容量/终态错误节点零触达，既不计节点故障也不产生「耗时≈0」的假快
// 延迟样本。
func TestGRPCEndpoint_AcquireFailure_CallerFaultDoneHook(t *testing.T) {
	c := newTestServiceClient(t)
	sel, dones := hookP2CSelector(t)
	factory := NewGRPCEndpointFactory(c, WithSelector(sel))
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}
	factory.pool.Close(context.Background())

	if _, callErr := ep(context.Background(), GRPCRequest{
		GrpcServiceName: "helloworld.Greeter",
		Method:          "SayHello",
		Request:         wrapperspb.String("x"),
		Reply:           &wrapperspb.StringValue{},
	}); callErr == nil {
		t.Fatal("expected error from closed pool")
	}

	got := dones()
	if len(got) != 1 {
		t.Fatalf("done hook called %d times, want 1", len(got))
	}
	if got[0].Err != nil {
		t.Errorf("DoneInfo.Err = %v, want nil", got[0].Err)
	}
	if !got[0].CallerFault {
		t.Error("DoneInfo.CallerFault = false, want true")
	}
}

// TestHTTPEndpoint_LocalMarshalError_CallerFaultDoneHook 用真实 p2c selector
// 的 WithDoneHook 钉住 HTTP 本地确定性错误（发送前 marshal 失败）回写
// DoneInfo{Err:nil, CallerFault:true}。
func TestHTTPEndpoint_LocalMarshalError_CallerFaultDoneHook(t *testing.T) {
	c := newTestServiceClient(t)
	sel, dones := hookP2CSelector(t)
	factory := NewHTTPEndpointFactory(c, WithSelector(sel))
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}
	if _, callErr := ep(context.Background(), HTTPRequest{
		Method: http.MethodPost,
		Path:   "/x",
		Body:   make(chan int), // json.Marshal 必失败（本地、发送前）
	}); callErr == nil {
		t.Fatal("expected marshal error")
	}

	got := dones()
	if len(got) != 1 {
		t.Fatalf("done hook called %d times, want 1", len(got))
	}
	if got[0].Err != nil {
		t.Errorf("DoneInfo.Err = %v, want nil（本地错误不惩罚节点）", got[0].Err)
	}
	if !got[0].CallerFault {
		t.Error("DoneInfo.CallerFault = false, want true（发送前本地错误节点零触达）")
	}
}

// cancelingSelector 包装内层 selector，在选点成功返回前触发 cancel：
// 精确模拟「选点之后、请求发出之前调用方取消」的竞态窗口，让 doRequest
// 收到 context.Canceled（hertz 在 HostClient.Do 入口检查 ctx.Done）。
type cancelingSelector struct {
	inner  loadbalance.Selector
	cancel context.CancelFunc
}

func (s *cancelingSelector) Select(ctx context.Context, nodes []loadbalance.Node, opts ...loadbalance.SelectOption) (loadbalance.Node, loadbalance.DoneFunc, error) {
	n, done, err := s.inner.Select(ctx, nodes, opts...)
	if err == nil && s.cancel != nil {
		s.cancel()
	}
	return n, done, err
}

// TestHTTPEndpoint_ContextCanceled_NotNodeFault 钉住调用方取消：
//   - callerFault(context.Canceled) 为真 ⇒ 熔断 acceptable 不计失败；
//   - done 回写 Err nil + CallerFault true（不惩罚节点、不采样假延迟）。
func TestHTTPEndpoint_ContextCanceled_NotNodeFault(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	host, port := parseHostPort(srv.URL)
	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
		nnsclient.WithLocalServiceConfig("svc-a", localServiceConfig(0)),
	)
	if err := c.LoadDepService(context.Background(), []string{"svc-a"}); err != nil {
		t.Fatalf("LoadDepService: %v", err)
	}
	inner, dones := hookP2CSelector(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	factory := NewHTTPEndpointFactory(c,
		WithSelector(&cancelingSelector{inner: inner, cancel: cancel}),
		WithBreakerOptions(breaker.WithConsecutiveFailures(1), breaker.WithForcePass(time.Hour)),
	)
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}
	_, callErr := ep(ctx, HTTPRequest{Method: http.MethodGet, Path: "/never"})
	if callErr == nil {
		t.Fatal("expected cancellation error")
	}
	if !errors.Is(callErr, context.Canceled) {
		t.Fatalf("canceled call error = %v, want errors.Is(err, context.Canceled)", callErr)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("canceled request reached server %d times, want 0", got)
	}
	if state := factory.breakers.getOrCreate("svc-a").State(); state != breaker.StateClosed {
		t.Fatalf("breaker state = %v, want closed（context.Canceled 不应被算作节点故障）", state)
	}
	got := dones()
	if len(got) != 1 {
		t.Fatalf("done hook called %d times, want 1", len(got))
	}
	if got[0].Err != nil {
		t.Errorf("DoneInfo.Err = %v, want nil（取消不惩罚节点）", got[0].Err)
	}
	if !got[0].CallerFault {
		t.Error("DoneInfo.CallerFault = false, want true（调用方取消不得采样假延迟）")
	}
}
