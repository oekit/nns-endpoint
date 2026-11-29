package endpoint

import (
	"sync"

	breaker "github.com/oekit/concurrency/breaker"
)

// breakerCache 管理服务名到熔断器的映射。
// 熔断器必须按服务隔离：若全工厂共享一个熔断器，单个依赖的连续失败
// 会把其他健康依赖一并熔断（跨服务故障放大）。
type breakerCache struct {
	mu       sync.Mutex
	kind     string
	template breakerTemplate
	breakers map[string]breaker.Breaker
}

func newBreakerCache(kind string, template breakerTemplate) *breakerCache {
	return &breakerCache{
		kind:     kind,
		template: template,
		breakers: make(map[string]breaker.Breaker),
	}
}

// getOrCreate 获取或创建指定服务的熔断器（canonical 引擎
// concurrency/breaker 实例，名字 "kind:service"）。
// 参数在工厂构造时经 WithBreakerOptions 定制，默认值见 defaultBreakerOptions。
func (c *breakerCache) getOrCreate(serviceName string) breaker.Breaker {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b, ok := c.breakers[serviceName]; ok {
		return b
	}
	b := c.template.newBreaker(c.kind, serviceName)
	c.breakers[serviceName] = b
	return b
}
