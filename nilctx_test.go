package endpoint

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	nnsclient "github.com/oekit/nns/client"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestHTTPEndpoint_NilContext 是 #374 的回归测试：HTTP 端点闭包入口与
// doRequest 传入 nil ctx 时统一归一为 context.Background()，首个请求与
// 后续请求都正常完成而非 panic（旧实现在闭包内 ctx.Err() 处 nil 解引用，
// doRequest 在 context.WithTimeout(nil, ...) 处 panic）。
func TestHTTPEndpoint_NilContext(t *testing.T) {
	factory := newHTTPFactoryWithTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// 序列覆盖「首个请求 nil ctx」「后续请求正常 ctx」「后续请求再次 nil ctx」。
	for i, ctx := range []context.Context{nil, context.Background(), nil} {
		var got map[string]any
		if _, err := ep(ctx, HTTPRequest{
			Method: http.MethodGet,
			Path:   "/nilctx",
			Result: &got,
		}); err != nil {
			t.Fatalf("call #%d (ctx=%v): %v", i+1, ctx, err)
		}
		if got["ok"] != true {
			t.Errorf("call #%d: expected ok=true, got %v", i+1, got)
		}
	}
}

// TestHTTPEndpoint_DoRequest_NilContext 直接以 nil ctx 调用 doRequest：
// 旧实现在 context.WithTimeout(ctx, timeout) 处 panic，归一后正常返回。
func TestHTTPEndpoint_DoRequest_NilContext(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "raw body")
	}))
	defer srv.Close()

	factory := NewHTTPEndpointFactory(nnsclient.New(nnsclient.WithMockMode(true)))
	defer factory.Close(context.Background())

	for i := 0; i < 2; i++ {
		body, err := factory.doRequest(nil, srv.URL, HTTPRequest{ //nolint:staticcheck // #374 故意传 nil ctx 验证入口归一
			Method: http.MethodGet,
			Path:   "/nilctx",
		}, time.Second)
		if err != nil {
			t.Fatalf("doRequest #%d: %v", i+1, err)
		}
		if string(body.([]byte)) != "raw body" {
			t.Errorf("doRequest #%d: expected raw body, got %q", i+1, body)
		}
	}
}

// TestGRPCEndpoint_NilContext 是 #374 的 gRPC 侧回归测试：端点闭包入口
// 归一 nil ctx，首个请求与后续请求均正常完成（旧实现在
// context.WithTimeout(ctx, timeout) 处报 cannot create context from nil parent）。
func TestGRPCEndpoint_NilContext(t *testing.T) {
	dialOpts := newBufconnGRPCServer(t, "nns.test.EchoService", map[string]func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error){
		"Echo": func(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			return wrapperspb.String("echo: " + req.GetValue()), nil
		},
	})

	factory := newGRPCFactoryWithBufconn(t, dialOpts)
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a", dialOpts...)
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	// 序列覆盖「首个请求 nil ctx」「后续请求正常 ctx」「后续请求再次 nil ctx」。
	for i, ctx := range []context.Context{nil, context.Background(), nil} {
		reply := &wrapperspb.StringValue{}
		if _, err := ep(ctx, GRPCRequest{
			GrpcServiceName: "nns.test.EchoService",
			Method:          "Echo",
			Request:         wrapperspb.String("hello"),
			Reply:           reply,
		}); err != nil {
			t.Fatalf("call #%d (ctx=%v): %v", i+1, ctx, err)
		}
		if got := reply.GetValue(); got != "echo: hello" {
			t.Errorf("call #%d: expected reply %q, got %q", i+1, "echo: hello", got)
		}
	}
}
