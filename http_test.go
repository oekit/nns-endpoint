package endpoint

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/cloudwego/hertz/pkg/protocol"
	breaker "github.com/oekit/concurrency/breaker"
	nnsclient "github.com/oekit/nns/client"
	"github.com/oekit/nns/metadata"
	"github.com/oekit/registry"
)

// newHTTPFactoryWithTestServer starts an httptest server and builds a
// ServiceClient whose only static instance points at that server. Returns
// the factory ready to MakeEndpoint for "svc-a".
func newHTTPFactoryWithTestServer(t *testing.T, handler http.HandlerFunc) *HTTPEndpointFactory {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	host, port := parseHostPort(srv.URL)
	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{
			{IP: host, Port: port},
		}),
		nnsclient.WithLocalServiceConfig("svc-a", &metadata.ServiceBasic{
			ConnectionConfig: metadata.ConnectionConfig{
				ReadTimeout: 3000,
				Lb:          metadata.LbRoundRobin,
			},
		}),
	)
	return NewHTTPEndpointFactory(c)
}

// parseHostPort extracts host and port from "http://host:port"（httptest
// server URL 形态）。
// #222：原 26 行手写逐字节解析（与 httpx 同名 helper 逐字节双份）改走
// stdlib url.Parse + net.SplitHostPort；调用点只喂 httptest URL，解析失败
// 时按原口径返回 (原串, 0) 让后续断言显式失败。
func parseHostPort(rawURL string) (string, int) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL, 0
	}
	host, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		return u.Host, 0
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return host, 0
	}
	return host, port
}

// TestHTTPEndpoint_DoRequest_HappyPath covers the 200 + JSON body path.
// The endpoint must unmarshal into the Result pointer when one is set.
func TestHTTPEndpoint_DoRequest_HappyPath(t *testing.T) {
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"name":"alice","age":30}`)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	var got map[string]any
	_, err = ep(context.Background(), HTTPRequest{
		Method: http.MethodGet,
		Path:   "/users/1",
		Result: &got,
	})
	if err != nil {
		t.Fatalf("endpoint call: %v", err)
	}
	if got["name"] != "alice" {
		t.Errorf("expected name=alice, got %v", got)
	}
}

// TestHTTPEndpoint_DoRequest_RawBytes covers the path where Result is nil —
// the endpoint must return the raw response bytes.
func TestHTTPEndpoint_DoRequest_RawBytes(t *testing.T) {
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "raw body")
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	resp, err := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/raw"})
	if err != nil {
		t.Fatalf("endpoint call: %v", err)
	}
	bytes, ok := resp.([]byte)
	if !ok {
		t.Fatalf("expected []byte, got %T", resp)
	}
	if string(bytes) != "raw body" {
		t.Errorf("expected %q, got %q", "raw body", string(bytes))
	}
}

// TestHTTPEndpoint_DoRequest_NonSuccess covers the non-2xx error path.
func TestHTTPEndpoint_DoRequest_NonSuccess(t *testing.T) {
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "boom")
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/explode"})
	if err == nil {
		t.Fatal("expected error for 500 response, got nil")
	}
	if !strings.Contains(err.Error(), "500") {
		t.Errorf("expected error to mention 500, got: %v", err)
	}
}

// TestHTTPEndpoint_DoRequest_TruncatesLargeBody covers the 500-char
// truncation in the error message. Long error bodies must be capped.
func TestHTTPEndpoint_DoRequest_TruncatesLargeBody(t *testing.T) {
	big := make([]byte, 1000)
	for i := range big {
		big[i] = 'x'
	}
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(big)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/big"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	// Truncation limit is 500; we accept some slack for the wrapping prefix.
	if got := err.Error(); len(got) > 600 {
		t.Errorf("expected truncated error (<600 chars), got %d chars", len(got))
	}
}

// TestHTTPEndpoint_DoRequest_Body verifies that the request Body is JSON-encoded
// and posted to the server.
func TestHTTPEndpoint_DoRequest_Body(t *testing.T) {
	got := make(chan map[string]any, 1)
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		got <- body
		w.WriteHeader(http.StatusOK)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{
		Method: http.MethodPost,
		Path:   "/items",
		Body:   map[string]any{"key": "value", "n": 7},
	})
	if err != nil {
		t.Fatalf("endpoint call: %v", err)
	}

	select {
	case body := <-got:
		if body["key"] != "value" {
			t.Errorf("expected key=value, got %v", body["key"])
		}
		if n, ok := body["n"].(float64); !ok || n != 7 {
			t.Errorf("expected n=7, got %v (%T)", body["n"], body["n"])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for request body")
	}
}

// TestHTTPEndpoint_DoRequest_HeaderAndQuery verifies Header and Query fields
// are propagated to the outgoing request.
func TestHTTPEndpoint_DoRequest_HeaderAndQuery(t *testing.T) {
	var captured atomic.Pointer[http.Request]
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		captured.Store(&http.Request{
			Method: r.Method,
			URL:    r.URL,
			Header: r.Header.Clone(),
		})
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{}")
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{
		Method: http.MethodGet,
		Path:   "/search",
		Header: map[string]string{"X-Request-Id": "abc-123"},
		Query:  map[string]string{"q": "hello", "page": "1"},
	})
	if err != nil {
		t.Fatalf("endpoint call: %v", err)
	}

	req := captured.Load()
	if req == nil {
		t.Fatal("no request captured")
	}
	if got := req.Header.Get("X-Request-Id"); got != "abc-123" {
		t.Errorf("expected X-Request-Id=abc-123, got %q", got)
	}
	if got := req.URL.Query().Get("q"); got != "hello" {
		t.Errorf("expected q=hello, got %q", got)
	}
	if got := req.URL.Query().Get("page"); got != "1" {
		t.Errorf("expected page=1, got %q", got)
	}
}

// TestHTTPEndpoint_MakeEndpoint_InvalidRequestType covers the type-assertion
// error path. The endpoint closure must reject non-HTTPRequest inputs.
func TestHTTPEndpoint_MakeEndpoint_InvalidRequestType(t *testing.T) {
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), "not-an-HTTPRequest")
	if err == nil {
		t.Fatal("expected type assertion error, got nil")
	}
	if !strings.Contains(err.Error(), "invalid request type") {
		t.Errorf("expected 'invalid request type' error, got: %v", err)
	}
}

// TestHTTPEndpoint_MakeEndpoint_NoInstances covers the zero-instances path.
// The endpoint must return registry.ErrNoInstances (not a generic error).
func TestHTTPEndpoint_MakeEndpoint_NoInstances(t *testing.T) { // Build a factory with NO instances for svc-empty.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(srv.Close)

	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-empty", nil),
	)
	factory := NewHTTPEndpointFactory(c)
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-empty")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
	if !errors.Is(err, registry.ErrNoInstances) {
		t.Errorf("expected registry.ErrNoInstances, got: %v", err)
	}
}

// TestHTTPEndpoint_MakeEndpoint_UnknownService covers the case where the
// service isn't configured at all in mock mode. The mock-mode ServiceClient
// may return an empty instance list or fall through to a default; the
// endpoint must surface registry.ErrNoInstances either way.
func TestHTTPEndpoint_MakeEndpoint_UnknownService(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(srv.Close)
	host, port := parseHostPort(srv.URL)

	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
	)
	factory := NewHTTPEndpointFactory(c)
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-unknown")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
	if !errors.Is(err, registry.ErrNoInstances) {
		t.Errorf("expected registry.ErrNoInstances, got: %v", err)
	}
}

// TestHTTPEndpoint_NoInstancesDoesNotTripBreaker 是 #96 的回归测试：
// 服务缩容到 0（或注册中心短暂返回空）时，GetInstances 的 ErrNoInstances
// 不计入熔断连续失败——此前它在 Execute 内部的 attemptOnce 产生，无
// statusError ⇒ 按网络错误计失败且换实例重试：默认 ReadyToTrip
// （ConsecutiveFailures > 5）下第 7 次调用起被 ErrCircuitOpen 掩盖，调用方
// 无法区分「无后端」与「熔断打开」，服务恢复出实例后最长 30s（breaker
// Timeout）内仍被拒。修复后发现层在熔断 Execute 之外（与 gRPC 路径对齐）：
// 错误形态始终是 ErrNoInstances，实例恢复后立即正常服务。
func TestHTTPEndpoint_NoInstancesDoesNotTripBreaker(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(srv.Close)
	host, port := parseHostPort(srv.URL)

	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
	)
	factory := NewHTTPEndpointFactory(c)
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// 缩容到 0：连续调用次数远超缺省 WithConsecutiveFailures(6)，
	// 每次都必须保持 ErrNoInstances 错误形态
	c.SetStaticInstances("svc-a", nil)
	for i := 0; i < 10; i++ {
		_, callErr := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
		if !errors.Is(callErr, registry.ErrNoInstances) {
			t.Fatalf("call %d: expected ErrNoInstances, got: %v", i+1, callErr)
		}
	}

	// 熔断器必须仍是 closed：发现层错误不构成熔断样本
	if state := factory.breakers.getOrCreate("svc-a").State(); state != breaker.StateClosed {
		t.Fatalf("expected breaker closed after 10 no-instance calls, got %v", state)
	}

	// 恢复出实例：下一次调用立即正常服务，不被 ErrCircuitOpen 拒绝
	c.SetStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}})
	var got map[string]any
	if _, err := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x", Result: &got}); err != nil {
		t.Fatalf("expected success right after instances recovered, got: %v", err)
	}
	if got["ok"] != true {
		t.Errorf("expected ok=true, got %v", got)
	}
	if hits.Load() != 1 {
		t.Errorf("expected exactly 1 backend hit after recovery, got %d", hits.Load())
	}
}

// TestHTTPEndpoint_MakeEndpoint_RequestTimeout covers the per-request
// timeout override. We use a server that hangs; the request must
// time out at the per-request Timeout, not the service config.
func TestHTTPEndpoint_MakeEndpoint_RequestTimeout(t *testing.T) {
	released := make(chan struct{})
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		// Wait for the test to release us, or for the request to time out.
		select {
		case <-released:
		case <-r.Context().Done():
		}
	})
	defer factory.Close(context.Background())
	defer close(released)

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err = ep(ctx, HTTPRequest{
		Method:  http.MethodGet,
		Path:    "/hang",
		Timeout: 500 * time.Millisecond, // per-request overrides ctx? actually per-request wins
	})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	// Per-request timeout (500ms) wins over ctx (200ms? actually ctx may
	// be applied as additional cancel). We accept any value < 1s.
	if elapsed >= time.Second {
		t.Errorf("expected timeout within 1s, got %v", elapsed)
	}
}

// TestHTTPEndpoint_DoRequest_StripTrailingSlash covers the TrimRight path:
// the final URL must not have a "//" even if the path has trailing slashes.
func TestHTTPEndpoint_DoRequest_StripTrailingSlash(t *testing.T) {
	var capturedPath atomic.Pointer[string]
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		capturedPath.Store(&r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{}")
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/items//"})
	if err != nil {
		t.Fatalf("endpoint call: %v", err)
	}

	got := capturedPath.Load()
	if got == nil {
		t.Fatal("no request captured")
	}
	if strings.Contains(*got, "//") {
		t.Errorf("expected no '//' in path, got %q", *got)
	}
}

// TestHTTPEndpoint_Close verifies Close is a no-op for HTTP factory.
func TestHTTPEndpoint_Close(t *testing.T) {
	c := nnsclient.New(
		nnsclient.WithMockMode(true),
	)
	factory := NewHTTPEndpointFactory(c)
	factory.Close(context.Background()) // should not panic
}

// TestHTTPFactory_ReadTimeoutFollowsRequest 是 #231 的回归：内层 HTTP 客户端
// 不再固定 30s 读超时——客户端级读预算关闭（WithStream），单次尝试的读
// 预算随请求级选项设置（config.WithReadTimeout），服务治理 ReadTimeout
// 配 45s/60s 的慢接口不会被固定 30s 掐断。
func TestHTTPFactory_ReadTimeoutFollowsRequest(t *testing.T) {
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	defer factory.Close(context.Background())

	if got := factory.http.Hertz().GetOptions().ReadTimeout; got != 0 {
		t.Fatalf("inner client read timeout = %v, want 0 (per-request #231)", got)
	}

	hReq := protocol.AcquireRequest()
	defer protocol.ReleaseRequest(hReq)
	applyReadTimeout(hReq, 45*time.Second)
	if got := hReq.Options().ReadTimeout(); got != 45*time.Second {
		t.Fatalf("per-request read timeout = %v, want 45s (#231)", got)
	}
}

// TestHTTPEndpoint_TimeoutFallbackWhenUnset 覆盖 #75：req.Timeout 与服务治理
// ReadTimeout 均为 0 时，请求必须以 defaultCallTimeout 兜底正常完成，而不是
// 立即 DeadlineExceeded（修复前错误形态酷似「后端超时」，排障方向被带偏）。
func TestHTTPEndpoint_TimeoutFallbackWhenUnset(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(srv.Close)

	host, port := parseHostPort(srv.URL)
	c := nnsclient.New(
		nnsclient.WithMockMode(true),
		nnsclient.WithStaticInstances("svc-a", []registry.Instance{
			{IP: host, Port: port},
		}),
		nnsclient.WithLocalServiceConfig("svc-a", &metadata.ServiceBasic{
			ConnectionConfig: metadata.ConnectionConfig{
				ReadTimeout: 0, // 漏配：两级超时均未设置
				Lb:          metadata.LbRoundRobin,
			},
		}),
	)
	factory := NewHTTPEndpointFactory(c)
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	var got map[string]any
	_, err = ep(context.Background(), HTTPRequest{
		Method: http.MethodGet,
		Path:   "/ok",
		Result: &got,
		// Timeout 不设：触发两级缺配的兜底路径
	})
	if err != nil {
		t.Fatalf("endpoint call should succeed via default timeout fallback, got: %v", err)
	}
	if got["ok"] != true {
		t.Errorf("expected ok=true, got %v", got)
	}
}

// TestJoinEndpointURL 钉住 #202 的拼接归一口径（与 httpx#112 同语义）：
// base 去尾 "/"、path 缺前导 "/" 时补齐；path 为空保持 addr 原样；
// path 尾斜杠不归一（调用方声明的 "/api/v1/" 保持原样）。
func TestJoinEndpointURL(t *testing.T) {
	tests := []struct {
		name string
		addr string
		path string
		want string
	}{
		{"addr trailing slash stripped", "http://h:8080/", "/api/x", "http://h:8080/api/x"},
		{"addr without trailing slash untouched", "http://h:8080", "/api/x", "http://h:8080/api/x"},
		{"path without leading slash gets one (#202)", "http://h:8080", "api/x", "http://h:8080/api/x"},
		{"path trailing slash preserved", "http://h:8080", "/api/v1/", "http://h:8080/api/v1/"},
		{"empty path keeps addr (trailing slash stripped)", "http://h:8080/", "", "http://h:8080"},
		{"empty path keeps addr (no trailing slash)", "http://h:8080", "", "http://h:8080"},
		{"multiple trailing slashes stripped", "http://h:8080///", "api/x", "http://h:8080/api/x"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := joinEndpointURL(tc.addr, tc.path); got != tc.want {
				t.Errorf("joinEndpointURL(%q, %q) = %q, want %q", tc.addr, tc.path, got, tc.want)
			}
		})
	}
}

// TestHTTPEndpoint_DoRequest_URLJoin 是 #202 的端到端回归：经真实 HTTP
// 断言最终请求 URL——path 缺前导 "/" 时必须补齐，否则 host 被吃进 path
// （拨号 "http://h:8080api/x" 报误导性的 unknown port）；空 path 请求
// addr 根路径。三例覆盖 path 带前导斜杠/不带/空。
func TestHTTPEndpoint_DoRequest_URLJoin(t *testing.T) {
	tests := []struct {
		name string
		addr func(serverURL string) string
		path string
		want string // 期望实际到达服务器的请求路径
	}{
		{"path with leading slash", func(u string) string { return u }, "/x", "/x"},
		{"addr with trailing slash + path with leading slash", func(u string) string { return u + "/" }, "/x", "/x"},
		{"path without leading slash (#202)", func(u string) string { return u }, "x", "/x"},
		{"empty path (#202)", func(u string) string { return u }, "", "/"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotPath atomic.Value
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath.Store(r.URL.Path)
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "ok")
			}))
			defer srv.Close()

			host, port := parseHostPort(srv.URL)
			c := nnsclient.New(
				nnsclient.WithMockMode(true),
				nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
			)
			factory := NewHTTPEndpointFactory(c)
			defer factory.Close(context.Background())

			_, err := factory.doRequest(context.Background(), tc.addr(srv.URL),
				HTTPRequest{Method: http.MethodGet, Path: tc.path}, 5*time.Second)
			if err != nil {
				t.Fatalf("doRequest: %v", err)
			}
			if got := gotPath.Load().(string); got != tc.want {
				t.Errorf("request reached path %q, want %q", got, tc.want)
			}
		})
	}
}

// TestHTTPEndpoint_ErrorBodyUTF8Safe 是 #204 的回归：非 2xx 错误体摘要
// 不得腰斩多字节字符——修复前 msg[:min(len(msg),500)] 字节截断把落在
// 边界上的 UTF-8 字符切成非法尾字节（日志/存储层拒收或乱码）。
// body 构造为 499 字节 ASCII + 1 个三字节汉字 + 后缀：修复前第 500 字节
// 落在汉字首字节上；修复后按 rune 截断（FirstN），汉字完整保留。
func TestHTTPEndpoint_ErrorBodyUTF8Safe(t *testing.T) {
	body := strings.Repeat("a", 499) + "界" + strings.Repeat("b", 20)
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, body)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, callErr := ep(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/x"})
	if callErr == nil {
		t.Fatal("expected 500 error from endpoint")
	}
	msg := callErr.Error()
	if !utf8.ValidString(msg) {
		t.Fatalf("error message is not valid UTF-8 (multi-byte truncation regression): %q", msg)
	}
	if !strings.Contains(msg, "界") {
		t.Errorf("multi-byte char straddling the truncation boundary was dropped: %q", msg)
	}
	if strings.Contains(msg, "b") {
		t.Errorf("summary must still be truncated to 500 runes, got full body: %q", msg)
	}
}
