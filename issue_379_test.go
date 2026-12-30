package endpoint

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/oekit/httpx/loadbalance"
	nnsclient "github.com/oekit/nns/client"
	"github.com/oekit/nns/metadata"
	"github.com/oekit/registry"
)

// probeSelector 是测试用最小 Selector：字段读取在 typed-nil 接收者上会
// nil 解引用 panic（与真实注入实现一致）。
type probeSelector struct {
	name string
}

func (s *probeSelector) Select(_ context.Context, nodes []loadbalance.Node, _ ...loadbalance.SelectOption) (loadbalance.Node, loadbalance.DoneFunc, error) {
	if len(nodes) == 0 || s.name == "" {
		return nil, nil, loadbalance.ErrNoAvailable
	}
	return nodes[0], func(context.Context, loadbalance.DoneInfo) {}, nil
}

// TestWithSelector_TypedNilIgnored 钉住 #379：WithSelector 的「nil 被忽略」
// 守卫必须同时拦住无类型 nil 与 typed-nil（(*probeSelector)(nil)）——接口
// 恒等判定放行 typed-nil 后被安装为全服务共用 injected 选择器，首次请求起
// 每次 sel.Select 在 nil 接收者上 panic。修复后 typed-nil 与 nil 同口径被
// 忽略，回退服务配置构造的 selector 正常服务请求。
func TestWithSelector_TypedNilIgnored(t *testing.T) {
	var typedNil *probeSelector
	cases := []struct {
		name     string
		opt      EndpointFactoryOption
		wantKeep bool
	}{
		{name: "untyped nil", opt: WithSelector(nil), wantKeep: false},
		{name: "typed-nil", opt: WithSelector(typedNil), wantKeep: false},
		{name: "valid selector", opt: WithSelector(&probeSelector{name: "ok"}), wantKeep: true},
	}

	for _, tc := range cases {
		t.Run(tc.name+"/config", func(t *testing.T) {
			cfg := newFactoryConfig([]EndpointFactoryOption{tc.opt})
			if tc.wantKeep {
				if cfg.selector == nil {
					t.Fatal("valid selector should be installed")
				}
				return
			}
			if cfg.selector != nil {
				t.Fatalf("nil selector must be ignored, got %T(%v)", cfg.selector, cfg.selector)
			}
		})

		if tc.wantKeep {
			continue
		}
		t.Run(tc.name+"/http-fallback", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			defer srv.Close()

			host, port := parseHostPort(srv.URL)
			c := nnsclient.New(
				nnsclient.WithMockMode(true),
				nnsclient.WithStaticInstances("svc-a", []registry.Instance{{IP: host, Port: port}}),
				nnsclient.WithLocalServiceConfig("svc-a", &metadata.ServiceBasic{
					ConnectionConfig: metadata.ConnectionConfig{
						ReadTimeout: 3000,
						Lb:          metadata.LbRoundRobin,
					},
				}),
			)
			factory := NewHTTPEndpointFactory(c, tc.opt)
			defer factory.Close(context.Background())

			if factory.selectorCache.injected != nil {
				t.Fatalf("typed-nil selector must not be installed as injected, got %T(%v)",
					factory.selectorCache.injected, factory.selectorCache.injected)
			}
			ep, err := factory.MakeEndpoint("svc-a")
			if err != nil {
				t.Fatalf("MakeEndpoint: %v", err)
			}
			var got map[string]any
			if _, err := ep(context.Background(), HTTPRequest{
				Method: http.MethodGet,
				Path:   "/",
				Result: &got,
			}); err != nil {
				t.Fatalf("endpoint call: %v", err)
			}
			if got["ok"] != true {
				t.Fatalf("expected ok=true response via fallback selector, got %v", got)
			}
		})
	}
}
