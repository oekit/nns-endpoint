package endpoint

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/httpx/loadbalance"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestGRPCPool_Get_CachesConnection verifies that two Get calls for the
// same address return the same *grpc.ClientConn. Pool reuse is the whole
// point of the pool — without it, every RPC would pay the dial cost.
func TestGRPCPool_Get_CachesConnection(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	// Use a real routable address (127.0.0.1:0 is a kernel-chosen port —
	// not a real server, but NewClient is non-blocking, so this works
	// for the caching test).
	conn1, err := pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get first: %v", err)
	}
	if conn1 == nil {
		t.Fatal("Get first returned nil conn")
	}
	defer conn1.Close()

	conn2, err := pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get second: %v", err)
	}

	if conn1 != conn2 {
		t.Fatal("expected pool to return cached conn, got different instance")
	}
}

// TestGRPCPool_Get_DifferentAddressDifferentConn covers the cache-miss
// path: a different address must produce a different *grpc.ClientConn.
func TestGRPCPool_Get_DifferentAddressDifferentConn(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	conn1, err := pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get first: %v", err)
	}
	defer conn1.Close()

	conn2, err := pool.Get(context.Background(), "127.0.0.1:1", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get second: %v", err)
	}
	defer conn2.Close()

	if conn1 == conn2 {
		t.Fatal("expected different conns for different addresses")
	}
}

// TestGRPCPool_Get_RespectsExtraOptions verifies that the caller-supplied
// grpc.DialOption is passed through to grpc.NewClient. We use a custom
// unary interceptor (a non-deprecated option) to exercise the path.
func TestGRPCPool_Get_RespectsExtraOptions(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	called := false
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		called = true
		return invoker(ctx, method, req, reply, cc, opts...)
	}

	conn, err := pool.Get(context.Background(), "127.0.0.1:0",
		withTestInsecureCreds(),
		grpc.WithUnaryInterceptor(interceptor),
	)
	if err != nil {
		t.Fatalf("Get with extra option: %v", err)
	}
	if conn == nil {
		t.Fatal("Get returned nil conn")
	}
	conn.Close()
	// `called` will be false because we never actually invoke an RPC;
	// the test only confirms the option is accepted (not rejected at
	// dial time).
	_ = called
}

// TestGRPCPool_Close_ClearsAllConnections verifies that after Close all
// cached conns are Shutdown, and subsequent Get returns ErrPoolClosed
// instead of silently rebuilding a connection (#148：Close 是终结操作，
// 行为由「复活池」改为「终态闸」）。
func TestGRPCPool_Close_ClearsAllConnections(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)

	conn1, err := pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get before close: %v", err)
	}

	pool.Close(context.Background())

	// After Close, the old conn should report Shutdown state.
	state := conn1.GetState()
	if state != connectivity.Shutdown {
		t.Errorf("expected Shutdown state after Close, got %v", state)
	}

	// #148：Close 后 Get 不再新建连接（旧实现返回新 conn——新建连接进入
	// 已终结的池 ⇒ 无人再 Close ⇒ 连接/channel 泄漏），显式报错。
	_, err = pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("#148 回归：Get after close = %v, want ErrPoolClosed", err)
	}
}

// TestGRPCPool_Get_RequiresExplicitCredentials 是 #77 的回归测试：
// 池不再默认注入 insecure 凭据——不传传输凭据必须得到 grpc 的
// "no transport security set" 错误（fail-closed，静默明文才是缺陷），
// 显式传入 insecure 凭据则正常建连。
func TestGRPCPool_Get_RequiresExplicitCredentials(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	// 不传凭据：显式报错，而非静默明文
	_, err := pool.Get(context.Background(), "127.0.0.1:0")
	if err == nil {
		t.Fatal("expected no-transport-security error, got nil")
	}
	if !strings.Contains(err.Error(), "no transport security set") {
		t.Errorf("expected 'no transport security set' error, got: %v", err)
	}

	// 显式明文凭据：正常返回连接
	conn, err := pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get with explicit insecure creds: %v", err)
	}
	if conn == nil {
		t.Fatal("Get returned nil conn without error")
	}
	conn.Close()
}

// TestGRPCPool_Get_AfterShutdownRecreates covers the Get → Shutdown → Get
// path inside the same pool. The pool must detect the Shutdown state and
// create a fresh connection.
func TestGRPCPool_Get_AfterShutdownRecreates(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	conn1, err := pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get first: %v", err)
	}
	// Manually close the connection (simulating a remote Close) — the
	// pool should detect the Shutdown state on the next Get and recreate.
	conn1.Close()

	conn2, err := pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get after conn close: %v", err)
	}
	defer conn2.Close()
	if conn1 == conn2 {
		t.Fatal("expected fresh conn after manual close, got cached one")
	}
}

// --- gRPC factory tests ---

// TestGRPCEndpoint_MakeEndpoint_InvalidRequestType covers the type-assertion
// error path on the gRPC endpoint. The closure must reject non-GRPCRequest
// inputs.
func TestGRPCEndpoint_MakeEndpoint_InvalidRequestType(t *testing.T) {
	c := newTestServiceClient(t)
	factory := NewGRPCEndpointFactory(c)
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), "not-a-GRPCRequest")
	if err == nil {
		t.Fatal("expected type assertion error, got nil")
	}
	if !strings.Contains(err.Error(), "invalid request type") {
		t.Errorf("expected 'invalid request type' error, got: %v", err)
	}
}

// TestGRPCEndpoint_ResetSelector verifies that gRPC ResetSelector drops
// the cached selector. (HTTP equivalent is covered in factory_test.go.)
func TestGRPCEndpoint_ResetSelector(t *testing.T) {
	c := newTestServiceClient(t)
	factory := NewGRPCEndpointFactory(c)
	defer factory.Close(context.Background())

	b1, _ := factory.selectorCache.getOrCreate(context.Background(), "svc-a")
	factory.ResetSelector("svc-a")
	b2, _ := factory.selectorCache.getOrCreate(context.Background(), "svc-a")

	if b1 == b2 {
		t.Fatal("expected new selector after ResetSelector, got cached one")
	}
}

// TestGRPCEndpoint_Close verifies Close registers the terminal state and
// closes the pool: after factory.Close, pool.Get returns ErrPoolClosed
// instead of rebuilding a connection（#148：终态闸，不再复活池）.
func TestGRPCEndpoint_Close(t *testing.T) {
	c := newTestServiceClient(t)
	factory := NewGRPCEndpointFactory(c)
	// Pre-populate the pool with a connection.
	conn, err := factory.pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if err != nil {
		t.Fatalf("pool.Get: %v", err)
	}
	defer conn.Close()
	factory.Close(context.Background())
	// #148：工厂 Close 后池登记终态——再 Get 显式报错，不静默新建。
	_, err = factory.pool.Get(context.Background(), "127.0.0.1:0", withTestInsecureCreds())
	if !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("#148 回归：pool.Get after Close = %v, want ErrPoolClosed", err)
	}
}

// --- Get TOCTOU 回归测试（review L1）---

// newTestClientConn 创建一个不发起真实拨号的 *grpc.ClientConn
// （grpc.NewClient 是惰性连接，无需真实 server）。
func newTestClientConn(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient(%s): %v", addr, err)
	}
	return conn
}

// TestGRPCPool_Touch_IdentityCheck 验证 touch 的写锁内身份校验（Get 防止
// 返回已被并发驱逐/关闭连接的核心逻辑）：
//   - entry 是现役条目 → 返回同一连接并刷新 lastUsed；
//   - ref=true 时在途引用加一；
//   - entry 已被替换 → (nil, false)，调用方必须重试；
//   - entry 已被删除 → (nil, false)。
//
// 修复前 Get 在 RUnlock 与 return 之间不校验身份，并发驱逐 Close 连接后
// 仍会把已关闭连接返回给调用方。
func TestGRPCPool_Touch_IdentityCheck(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	const addr = "svc:1"
	entry := &connEntry{conn: newTestClientConn(t, "127.0.0.1:1"), lastUsed: time.Now().Add(-time.Second)}
	pool.mu.Lock()
	pool.conns[addr] = entry
	pool.mu.Unlock()

	// 1) 现役条目：返回同一连接并刷新 lastUsed（无引用借出，inFlight 不变）
	before := entry.lastUsed
	conn, ok := pool.touch(addr, entry, false)
	if !ok {
		t.Fatal("touch: expected ok=true for live entry")
	}
	if conn != entry.conn {
		t.Fatal("touch: expected the live entry's conn")
	}
	pool.mu.RLock()
	refreshed := pool.conns[addr].lastUsed
	inFlight := pool.conns[addr].inFlight
	pool.mu.RUnlock()
	if !refreshed.After(before) {
		t.Error("touch: expected lastUsed to be refreshed")
	}
	if inFlight != 0 {
		t.Errorf("touch(ref=false): expected inFlight unchanged, got %d", inFlight)
	}

	// 2) ref=true：在途引用加一（Acquire 借出口径）
	if _, ok := pool.touch(addr, entry, true); !ok {
		t.Fatal("touch(ref=true): expected ok=true for live entry")
	}
	pool.mu.RLock()
	inFlight = pool.conns[addr].inFlight
	pool.mu.RUnlock()
	if inFlight != 1 {
		t.Errorf("touch(ref=true): expected inFlight=1, got %d", inFlight)
	}

	// 3) entry 已被替换：返回 (nil, false)
	replacement := &connEntry{conn: newTestClientConn(t, "127.0.0.1:2"), lastUsed: time.Now()}
	pool.mu.Lock()
	pool.conns[addr] = replacement
	pool.mu.Unlock()
	if c, ok := pool.touch(addr, entry, false); ok || c != nil {
		t.Fatalf("touch: expected (nil, false) for replaced entry, got (%v, %v)", c, ok)
	}

	// 4) entry 已被删除：返回 (nil, false)
	pool.mu.Lock()
	delete(pool.conns, addr)
	pool.mu.Unlock()
	if c, ok := pool.touch(addr, replacement, false); ok || c != nil {
		t.Fatalf("touch: expected (nil, false) for deleted entry, got (%v, %v)", c, ok)
	}
}

// TestGRPCPool_Touch_ConcurrentReplaceRetry 并发替换/关闭连接与 Get 竞争，
// 回归 Get 的 "身份校验失败则重试" 逻辑；配合 -race 检测数据竞争。
// 注意：不在这里断言返回连接的 connectivity 状态——Get 返回后 churn 方
// 可能立即关闭该连接，对返回值的断言本身存在无法消除的竞态。
func TestGRPCPool_Touch_ConcurrentReplaceRetry(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	const (
		addr             = "127.0.0.1:9"
		churnRounds      = 200
		getters          = 4
		getsPerGoroutine = 200
	)

	// 预创建 churn 用连接，避免在子 goroutine 中使用 t
	conns := make([]*grpc.ClientConn, churnRounds)
	for i := range conns {
		conns[i] = newTestClientConn(t, addr)
		defer conns[i].Close()
	}

	churnDone := make(chan struct{})
	go func() {
		defer close(churnDone)
		for i := 0; i < churnRounds; i++ {
			newEntry := &connEntry{conn: conns[i], lastUsed: time.Now()}
			pool.mu.Lock()
			old := pool.conns[addr]
			pool.conns[addr] = newEntry
			pool.mu.Unlock()
			if old != nil {
				_ = old.conn.Close() // 模拟驱逐关闭
			}
			time.Sleep(time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	for g := 0; g < getters; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < getsPerGoroutine; i++ {
				conn, err := pool.Get(context.Background(), addr, withTestInsecureCreds())
				if err != nil {
					t.Errorf("Get: %v", err)
					return
				}
				if conn == nil {
					t.Error("Get returned nil conn")
					return
				}
			}
		}()
	}
	wg.Wait()
	<-churnDone
}

// withTestInsecureCreds 显式传入明文传输凭据（池不再默认注入，见 #77）。
func withTestInsecureCreds() grpc.DialOption {
	return grpc.WithTransportCredentials(insecure.NewCredentials())
}

// inFlightOf 读取指定地址条目的在途引用计数（条目不存在返回 -1）。
// 仅供测试观察池内部记账。
func inFlightOf(p *GRPCPool, addr string) int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	e, ok := p.conns[addr]
	if !ok {
		return -1
	}
	return e.inFlight
}

// TestGRPCPool_Acquire_SparesInFlightFromIdleEvict 是 #99 的回归测试（忠实
// 复刻 issue 复现件）：长生命周期调用（此处以阻塞一元调用模拟流式占用）
// 跨越空闲驱逐时刻——借出口径下条目早已「空闲超龄」，修复前第二次 Get
// 触发同地址驱逐、Close 掉在途连接（在途 RPC 立即报 Unavailable）；修复后
// 在途引用保护连接，RPC 正常完成。
func TestGRPCPool_Acquire_SparesInFlightFromIdleEvict(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	dialOpts := newBufconnGRPCServer(t, "nns.test.EchoService", map[string]func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error){
		"Slow": func(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			close(entered)
			<-release
			return wrapperspb.String("done:" + req.GetValue()), nil
		},
	})

	pool := NewGRPCPool(defaultMaxPoolSize)
	pool.idleTTL = 250 * time.Millisecond
	defer pool.Close(context.Background())

	const addr = "127.0.0.1:1"
	conn, err := pool.Acquire(context.Background(), addr, dialOpts...)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if got := inFlightOf(pool, addr); got != 1 {
		t.Fatalf("expected inFlight=1 after Acquire, got %d", got)
	}

	invokeErr := make(chan error, 1)
	go func() {
		reply := &wrapperspb.StringValue{}
		invokeErr <- conn.Invoke(context.Background(), "/nns.test.EchoService/Slow", wrapperspb.String("x"), reply)
	}()
	<-entered // RPC 已到达服务端、正占用连接

	// 超过 idleTTL：借出口径（lastUsed=借出时刻）下条目已「空闲超龄」
	time.Sleep(400 * time.Millisecond)

	// 同地址 Get 触发空闲驱逐路径：修复前这里 Close 掉在途连接
	reused, err := pool.Get(context.Background(), addr, dialOpts...)
	if err != nil {
		t.Fatalf("Get during in-flight RPC: %v", err)
	}
	if reused != conn {
		t.Fatal("expected the in-flight conn to be reused, not evicted and recreated")
	}

	// 在途 RPC 必须正常完成
	close(release)
	select {
	case callErr := <-invokeErr:
		if callErr != nil {
			t.Fatalf("in-flight RPC killed by idle eviction: %v", callErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for in-flight RPC")
	}

	// 归还并过期后：驱逐恢复（inFlight==0 判据解除）
	pool.Release(addr, conn)
	if got := inFlightOf(pool, addr); got != 0 {
		t.Fatalf("expected inFlight=0 after Release, got %d", got)
	}
	pool.mu.Lock()
	pool.conns[addr].lastUsed = time.Now().Add(-time.Hour)
	pool.mu.Unlock()
	fresh, err := pool.Get(context.Background(), addr, dialOpts...)
	if err != nil {
		t.Fatalf("Get after release+expiry: %v", err)
	}
	if fresh == conn {
		t.Fatal("expected expired conn to be evicted and recreated after Release")
	}
}

// TestGRPCPool_Acquire_FullPoolEvictSkipsInFlight 覆盖满池驱逐路径的 #99
// 语义：evictIdleLocked 必须跳过有在途引用的条目——满池时宁可拒绝创建
// （#72/#76 的既有拒绝语义），也不 Close 在途连接。
func TestGRPCPool_Acquire_FullPoolEvictSkipsInFlight(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	dialOpts := newBufconnGRPCServer(t, "nns.test.EchoService", map[string]func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error){
		"Slow": func(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			close(entered)
			<-release
			return wrapperspb.String("done:" + req.GetValue()), nil
		},
	})

	pool := NewGRPCPool(1)
	pool.idleTTL = 250 * time.Millisecond
	defer pool.Close(context.Background())

	const (
		addrA = "10.9.0.1:1"
		addrB = "10.9.0.2:2"
	)

	connA, err := pool.Acquire(context.Background(), addrA, dialOpts...)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	invokeErr := make(chan error, 1)
	go func() {
		reply := &wrapperspb.StringValue{}
		invokeErr <- connA.Invoke(context.Background(), "/nns.test.EchoService/Slow", wrapperspb.String("a"), reply)
	}()
	<-entered
	time.Sleep(400 * time.Millisecond) // A 超过 idleTTL（借出口径），但在途引用持有中

	// 满池创建新地址：驱逐跳过在用的 A → 拒绝创建
	_, err = pool.Get(context.Background(), addrB, dialOpts...)
	if err == nil || !strings.Contains(err.Error(), "max size") {
		t.Fatalf("expected max size reached while in-flight conn occupies pool, got: %v", err)
	}

	// 在途 RPC 不受驱逐路径影响
	close(release)
	select {
	case callErr := <-invokeErr:
		if callErr != nil {
			t.Fatalf("in-flight RPC killed by full-pool eviction: %v", callErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for in-flight RPC")
	}

	// 归还并过期后：A 正常让位，B 创建成功
	pool.Release(addrA, connA)
	pool.mu.Lock()
	pool.conns[addrA].lastUsed = time.Now().Add(-time.Hour)
	pool.mu.Unlock()

	connB, err := pool.Get(context.Background(), addrB, dialOpts...)
	if err != nil {
		t.Fatalf("Get new addr after release+expiry: %v", err)
	}
	if connB == nil {
		t.Fatal("Get new addr returned nil conn")
	}
	if state := connA.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected released+expired conn evicted (Shutdown), got %v", state)
	}
}

// TestGRPCPool_FullPoolEvictsLRU 是 #231 的回归：满池且无空闲超龄条目时，
// 按 lastUsed 最旧且 inFlight==0 做 LRU 淘汰，让位给新地址——修复前一律
// 返回 max size reached，滚动发布 10 分钟内超过 maxSize 个实例地址时新
// 地址连接创建失败。idleTTL 设为足够长，隔离「空闲超龄驱逐」路径，只测
// LRU 选择。
func TestGRPCPool_FullPoolEvictsLRU(t *testing.T) {
	pool := newGRPCPool(2, time.Hour)
	defer pool.Close(context.Background())

	const (
		addrA = "10.10.0.1:1"
		addrB = "10.10.0.2:2"
		addrC = "10.10.0.3:3"
	)
	connA, err := pool.Get(context.Background(), addrA, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get A: %v", err)
	}
	connB, err := pool.Get(context.Background(), addrB, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get B: %v", err)
	}

	// A 比 B 更久未使用；两者都未超过 idleTTL（1h）
	pool.mu.Lock()
	pool.conns[addrA].lastUsed = time.Now().Add(-30 * time.Minute)
	pool.conns[addrB].lastUsed = time.Now().Add(-10 * time.Minute)
	pool.mu.Unlock()

	connC, err := pool.Get(context.Background(), addrC, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get C on full pool: %v (LRU eviction must make room)", err)
	}
	if connC == nil {
		t.Fatal("Get C returned nil conn")
	}

	if state := connA.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected LRU-oldest conn A evicted (Shutdown), got %v", state)
	}
	if state := connB.GetState(); state == connectivity.Shutdown {
		t.Error("expected newer conn B kept, but it was evicted")
	}
	pool.mu.RLock()
	_, hasA := pool.conns[addrA]
	_, hasB := pool.conns[addrB]
	_, hasC := pool.conns[addrC]
	pool.mu.RUnlock()
	if hasA || !hasB || !hasC {
		t.Fatalf("pool entries after LRU eviction: A=%v B=%v C=%v, want false/true/true", hasA, hasB, hasC)
	}
}

// TestGRPCPool_FullPoolLRUSkipsInFlight 是 #231 的补充边界：LRU 只看
// inFlight==0 的条目——最旧但正在用的连接不得被 Close（#99），次旧条目
// 让位；全部在用才拒绝创建。
func TestGRPCPool_FullPoolLRUSkipsInFlight(t *testing.T) {
	pool := newGRPCPool(2, time.Hour)
	defer pool.Close(context.Background())

	const (
		addrA = "10.10.1.1:1"
		addrB = "10.10.1.2:2"
		addrC = "10.10.1.3:3"
	)
	connA, err := pool.Acquire(context.Background(), addrA, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Acquire A: %v", err)
	}
	connB, err := pool.Get(context.Background(), addrB, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get B: %v", err)
	}

	// A 最旧但有在途引用；B 较新且空闲 ⇒ LRU 必须跳过 A、淘汰 B
	pool.mu.Lock()
	pool.conns[addrA].lastUsed = time.Now().Add(-30 * time.Minute)
	pool.conns[addrB].lastUsed = time.Now().Add(-10 * time.Minute)
	pool.mu.Unlock()

	connC, err := pool.Get(context.Background(), addrC, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get C: %v", err)
	}
	if connC == nil {
		t.Fatal("Get C returned nil conn")
	}
	if state := connA.GetState(); state == connectivity.Shutdown {
		t.Error("in-flight conn A must not be LRU-evicted")
	}
	if state := connB.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected free conn B evicted (Shutdown), got %v", state)
	}
	if got := inFlightOf(pool, addrA); got != 1 {
		t.Errorf("in-flight count of A = %d, want 1", got)
	}
	pool.Release(addrA, connA)
}

// TestGRPCFactory_PoolOptions 钉住 #231 的配置注入：WithPoolMaxSize /
// WithPoolIdleTTL 落到工厂池的 maxSize/idleTTL。
func TestGRPCFactory_PoolOptions(t *testing.T) {
	factory := NewGRPCEndpointFactory(newTestServiceClient(t),
		WithPoolMaxSize(7), WithPoolIdleTTL(2*time.Minute))
	defer factory.Close(context.Background())

	if got := factory.pool.maxSize; got != 7 {
		t.Errorf("pool maxSize = %d, want 7", got)
	}
	if got := factory.pool.idleTTL; got != 2*time.Minute {
		t.Errorf("pool idleTTL = %v, want 2m", got)
	}
}

// TestGRPCFactory_PoolOptionsInvalidPanic 钉住 Option 非法值 fail-fast
// （#231 / AGENTS.md Option 总则）：非正上限没有可用语义，构造期 panic。
func TestGRPCFactory_PoolOptionsInvalidPanic(t *testing.T) {
	tests := []struct {
		name string
		opt  EndpointFactoryOption
	}{
		{"max size zero", WithPoolMaxSize(0)},
		{"max size negative", WithPoolMaxSize(-1)},
		{"idle ttl zero", WithPoolIdleTTL(0)},
		{"idle ttl negative", WithPoolIdleTTL(-time.Second)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected construction-time panic for invalid pool option")
				}
			}()
			NewGRPCEndpointFactory(newTestServiceClient(t), tc.opt)
		})
	}
}

// TestGRPCPool_Acquire_ReusesCachedConnection 验证 Acquire 与 Get 共享同一
// 连接缓存，且在途引用随配对 Acquire/Release 增减、Get（无引用借出）不动账。
func TestGRPCPool_Acquire_ReusesCachedConnection(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	const addr = "10.9.2.1:1"
	conn1, err := pool.Acquire(context.Background(), addr, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Acquire first: %v", err)
	}
	conn2, err := pool.Acquire(context.Background(), addr, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Acquire second: %v", err)
	}
	if conn1 != conn2 {
		t.Fatal("expected Acquire to reuse the cached conn")
	}
	if got := inFlightOf(pool, addr); got != 2 {
		t.Fatalf("expected inFlight=2 after two Acquires, got %d", got)
	}

	// Get 是无引用借出：不改在途引用
	if _, err := pool.Get(context.Background(), addr, withTestInsecureCreds()); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got := inFlightOf(pool, addr); got != 2 {
		t.Fatalf("expected Get to leave inFlight unchanged, got %d", got)
	}

	pool.Release(addr, conn1)
	pool.Release(addr, conn2)
	if got := inFlightOf(pool, addr); got != 0 {
		t.Fatalf("expected inFlight=0 after paired Releases, got %d", got)
	}
}

// TestGRPCPool_Release_IdentityCheck 验证 Release 的配对语义（#99）：
//   - 归还与借出不配对（连接已被替换/驱逐）→ no-op；
//   - 配对归还 → 引用减一、lastUsed 刷新（空闲计时从归还时刻起算）；
//   - 归还后过期 → 连接重新参与空闲驱逐。
func TestGRPCPool_Release_IdentityCheck(t *testing.T) {
	pool := NewGRPCPool(defaultMaxPoolSize)
	defer pool.Close(context.Background())

	const addr = "10.9.1.1:1"
	conn, err := pool.Acquire(context.Background(), addr, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	// 1) 不配对的归还：no-op，在途引用不变
	stranger := newTestClientConn(t, "127.0.0.1:9")
	defer stranger.Close()
	pool.Release(addr, stranger)
	if got := inFlightOf(pool, addr); got != 1 {
		t.Fatalf("Release with foreign conn must be a no-op, inFlight=%d", got)
	}

	// 2) 配对归还：引用减一，lastUsed 刷新
	pool.mu.Lock()
	pool.conns[addr].lastUsed = time.Now().Add(-time.Hour)
	pool.mu.Unlock()
	pool.Release(addr, conn)
	if got := inFlightOf(pool, addr); got != 0 {
		t.Fatalf("expected inFlight=0 after paired Release, got %d", got)
	}
	pool.mu.RLock()
	age := time.Since(pool.conns[addr].lastUsed)
	pool.mu.RUnlock()
	if age > time.Minute {
		t.Fatalf("expected lastUsed refreshed on Release, age=%v", age)
	}

	// 3) 归还后过期：重新可驱逐
	pool.mu.Lock()
	pool.conns[addr].lastUsed = time.Now().Add(-time.Hour)
	pool.mu.Unlock()
	fresh, err := pool.Get(context.Background(), addr, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get after release+expiry: %v", err)
	}
	if fresh == conn {
		t.Fatal("expected expired conn to be evicted and recreated after Release")
	}
	if state := conn.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected old conn Shutdown after eviction, got %v", state)
	}
}

// TestGRPCPool_Create_FullPoolEvictsFreshFree 钉住 #231/#308 的 LRU 语义：
// 池满且唯一旧条目未超 idleTTL（10m）、已无在途引用且已过最小年龄保护窗
// （defaultMinLRUEvictAge=1s）时，不再直接 max size reached，而是按 LRU
// 淘汰最旧空闲条目、创建新连接（滚动发布地址轮换的场景）。
func TestGRPCPool_Create_FullPoolEvictsFreshFree(t *testing.T) {
	now := time.Now()
	pool := NewGRPCPool(1)
	pool.now = func() time.Time { return now }
	defer pool.Close(context.Background())

	const (
		addrA = "10.0.0.1:1"
		addrB = "10.0.0.2:2"
	)
	connA, err := pool.Get(context.Background(), addrA, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get first: %v", err)
	}
	// 归还借出引用（#99）：让驱逐判据只看 inFlight==0 + lastUsed
	pool.Release(addrA, connA)

	// 推进假时钟越过 1s 保护窗（#308），仍远小于 idleTTL（10m）
	now = now.Add(defaultMinLRUEvictAge + time.Millisecond)

	connB, err := pool.Get(context.Background(), addrB, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("full pool with a free entry past minLRUEvictAge must LRU-evict, got: %v", err)
	}
	if connB == nil {
		t.Fatal("Get new addr returned nil conn")
	}
	if state := connA.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected LRU-evicted conn A Shutdown, got %v", state)
	}
	pool.mu.RLock()
	_, hasA := pool.conns[addrA]
	_, hasB := pool.conns[addrB]
	pool.mu.RUnlock()
	if hasA || !hasB {
		t.Fatalf("pool entries after LRU eviction: A=%v B=%v, want false/true", hasA, hasB)
	}
}

// TestGRPCPool_LRU_ProtectsRecentlyBorrowedGetConn 是 #308 的钉子测试：
// 满池 + 一条 10ms 前刚经 Get（无引用借出，inFlight==0）借出、一元 RPC 正在
// 飞的连接 + 并发创建其他地址 → 刚借出的连接在最小年龄保护窗（1s）内不得被
// LRU 关闭，在途 RPC 必须正常完成；推进时间超过 minAge 后该连接可被正常 LRU
// 淘汰（滚动发布让位语义回归不变）。
func TestGRPCPool_LRU_ProtectsRecentlyBorrowedGetConn(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	dialOpts := newBufconnGRPCServer(t, "nns.test.EchoService", map[string]func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error){
		"Slow": func(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			close(entered)
			<-release
			return wrapperspb.String("done:" + req.GetValue()), nil
		},
	})

	var clockNano atomic.Int64
	clockNano.Store(time.Now().UnixNano())

	pool := NewGRPCPool(1)
	if pool.minLRUEvictAge != defaultMinLRUEvictAge {
		t.Fatalf("default minLRUEvictAge = %v, want %v (#308)", pool.minLRUEvictAge, defaultMinLRUEvictAge)
	}
	pool.now = func() time.Time { return time.Unix(0, clockNano.Load()) }
	defer pool.Close(context.Background())

	const addrA = "10.10.8.1:1"
	// Get 无引用借出（inFlight==0）
	connA, err := pool.Get(context.Background(), addrA, dialOpts...)
	if err != nil {
		t.Fatalf("Get A: %v", err)
	}
	if got := inFlightOf(pool, addrA); got != 0 {
		t.Fatalf("Get must not increment inFlight, got %d", got)
	}

	// 启动在途一元 RPC，确保已进入服务端
	invokeErr := make(chan error, 1)
	go func() {
		reply := &wrapperspb.StringValue{}
		invokeErr <- connA.Invoke(context.Background(), "/nns.test.EchoService/Slow", wrapperspb.String("hello"), reply)
	}()
	<-entered

	// 推进 10ms（远小于默认 1s 保护窗）
	clockNano.Add(int64(10 * time.Millisecond))

	// 并发尝试在满池下创建多个其他地址连接：全部必须被拒，不得关闭刚借出的 connA
	const workers = 4
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			otherAddr := fmt.Sprintf("10.10.8.%d:%d", i+2, i+2)
			_, createErr := pool.Get(context.Background(), otherAddr, dialOpts...)
			errCh <- createErr
		}(i)
	}
	wg.Wait()
	close(errCh)

	for createErr := range errCh {
		if createErr == nil || !strings.Contains(createErr.Error(), "max size") {
			t.Fatalf("expected max size refusal while recent Get conn is in protection window, got: %v", createErr)
		}
	}
	if state := connA.GetState(); state == connectivity.Shutdown {
		t.Fatal("recently borrowed Get conn (10ms) was closed by LRU eviction (#308 regression)")
	}

	// 放行在途一元 RPC：必须正常完成，不报 client connection is closing
	close(release)
	select {
	case callErr := <-invokeErr:
		if callErr != nil {
			t.Fatalf("in-flight unary RPC on Get conn failed: %v", callErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for in-flight unary RPC")
	}

	// 推进时间越过最小年龄保护窗（仍远小于 idleTTL=10m）：滚动发布 LRU 淘汰恢复
	clockNano.Add(int64(defaultMinLRUEvictAge))
	const addrNew = "10.10.8.99:99"
	connNew, err := pool.Get(context.Background(), addrNew, dialOpts...)
	if err != nil {
		t.Fatalf("Get new addr after minAge elapsed must LRU-evict old conn, got: %v", err)
	}
	if connNew == nil {
		t.Fatal("Get new addr returned nil conn")
	}
	if state := connA.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected aged conn A evicted (Shutdown), got %v", state)
	}
	pool.mu.RLock()
	_, hasA := pool.conns[addrA]
	_, hasNew := pool.conns[addrNew]
	pool.mu.RUnlock()
	if hasA || !hasNew {
		t.Fatalf("pool entries after aged LRU eviction: A=%v new=%v, want false/true", hasA, hasNew)
	}
}

// TestGRPCPool_LRU_EvictsOldestEligibleSkippingFresh 补充 #308 混合年龄边界：
// 满池时跳过保护窗内的新条目、只淘汰已过保护窗的最旧条目；全部条目都在保护窗
// 内时拒绝创建，任何刚借出的连接都不被关闭。
func TestGRPCPool_LRU_EvictsOldestEligibleSkippingFresh(t *testing.T) {
	now := time.Now()
	pool := newGRPCPool(2, time.Hour)
	pool.now = func() time.Time { return now }
	defer pool.Close(context.Background())

	const (
		addrA = "10.10.9.1:1"
		addrB = "10.10.9.2:2"
		addrC = "10.10.9.3:3"
		addrD = "10.10.9.4:4"
	)

	connA, err := pool.Get(context.Background(), addrA, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get A: %v", err)
	}
	now = now.Add(2 * time.Second)
	connB, err := pool.Get(context.Background(), addrB, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get B: %v", err)
	}
	now = now.Add(10 * time.Millisecond)

	// 此时 A 年龄 2.01s（可淘汰），B 年龄 10ms（保护窗内）→ 淘汰 A、保留 B
	connC, err := pool.Get(context.Background(), addrC, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get C: %v", err)
	}
	if state := connA.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected aged conn A evicted (Shutdown), got %v", state)
	}
	if state := connB.GetState(); state == connectivity.Shutdown {
		t.Error("fresh conn B must not be evicted")
	}

	// 此时 B 年龄 20ms、C 年龄 10ms，全部在保护窗内 → 拒绝创建 D，B/C 均保留
	now = now.Add(10 * time.Millisecond)
	_, err = pool.Get(context.Background(), addrD, withTestInsecureCreds())
	if err == nil || !strings.Contains(err.Error(), "max size") {
		t.Fatalf("expected max size refusal when all entries are within minLRUEvictAge, got: %v", err)
	}
	if state := connB.GetState(); state == connectivity.Shutdown {
		t.Error("fresh conn B was closed while in protection window")
	}
	if state := connC.GetState(); state == connectivity.Shutdown {
		t.Error("fresh conn C was closed while in protection window")
	}
}

// TestGRPCPool_Create_FullPoolEvictsIdleOtherAddr 是 #72/#76 的回归测试：
// 满池创建新地址连接前，必须先全局驱逐**其他地址**的空闲超龄条目。
// 场景：滚动发布换 IP 后旧地址连接无人再 Get——修复前空闲驱逐只在
// Get(同 addr) 路径生效，池被陈旧连接占满时新地址一律 max size reached。
func TestGRPCPool_Create_FullPoolEvictsIdleOtherAddr(t *testing.T) {
	pool := NewGRPCPool(2)
	defer pool.Close(context.Background())

	const (
		addrA = "10.0.0.1:1" // 旧实例（滚动发布后无人再访问）
		addrB = "10.0.0.2:2" // 另一旧实例（仍在活跃窗口内）
		addrC = "10.0.0.3:3" // 服务发现返回的新实例
	)
	connA, err := pool.Get(context.Background(), addrA, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get old addr A: %v", err)
	}
	connB, err := pool.Get(context.Background(), addrB, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get old addr B: %v", err)
	}
	// 归还借出引用（#99）：让旧地址条目重新回到「可按空闲判据驱逐」状态
	pool.Release(addrA, connA)

	// 将 A 置为空闲超龄（模拟旧地址长期无人 Get），B 保持新鲜
	pool.mu.Lock()
	pool.conns[addrA].lastUsed = time.Now().Add(-(pool.idleTTL + time.Second))
	pool.mu.Unlock()

	// 新地址 Get：满池驱逐 A 后创建成功（修复前此处直接 max size reached）
	connC, err := pool.Get(context.Background(), addrC, withTestInsecureCreds())
	if err != nil {
		t.Fatalf("Get new addr after idle expiry: %v", err)
	}
	if connC == nil {
		t.Fatal("Get new addr returned nil conn")
	}

	// A 已被驱逐关闭且条目删除，池内保留 B 与新地址 C
	pool.mu.RLock()
	_, hasA := pool.conns[addrA]
	_, hasB := pool.conns[addrB]
	_, hasC := pool.conns[addrC]
	pool.mu.RUnlock()
	if hasA {
		t.Error("expected idle old-addr entry to be evicted, still in pool")
	}
	if !hasB {
		t.Error("expected fresh old-addr B kept in pool")
	}
	if !hasC {
		t.Error("expected new-addr entry in pool")
	}
	if state := connA.GetState(); state != connectivity.Shutdown {
		t.Errorf("expected evicted old conn A Shutdown, got %v", state)
	}
	if state := connB.GetState(); state == connectivity.Shutdown {
		t.Error("expected fresh conn B kept, but it was evicted")
	}
}

// TestGRPCPool_ConstructorExplicitSize 钉住显式非变参构造器：正值生效；
// maxSize<=0 构造期 panic（与 WithPoolMaxSize 同口径 fail-fast，AGENTS.md
// Option 总则①），不再静默回退默认值。
func TestGRPCPool_ConstructorExplicitSize(t *testing.T) {
	if p := NewGRPCPool(defaultMaxPoolSize); p.maxSize != defaultMaxPoolSize {
		t.Errorf("default size: expected maxSize %d, got %d", defaultMaxPoolSize, p.maxSize)
	}
	if p := NewGRPCPool(7); p.maxSize != 7 {
		t.Errorf("explicit size: expected 7, got %d", p.maxSize)
	}
	for _, bad := range []int{0, -5} {
		func(size int) {
			defer func() {
				r := recover()
				if r == nil {
					t.Errorf("NewGRPCPool(%d): expected panic, got none", size)
					return
				}
				if msg, ok := r.(string); !ok || !strings.Contains(msg, "maxSize > 0") {
					t.Errorf("NewGRPCPool(%d): panic = %v, want message mentioning maxSize > 0", size, r)
				}
			}()
			_ = NewGRPCPool(size)
		}(bad)
	}
}

// erroringSelector 选点恒失败（#137 回归测试用）。
type erroringSelector struct{ err error }

func (s *erroringSelector) Select(context.Context, []loadbalance.Node, ...loadbalance.SelectOption) (loadbalance.Node, loadbalance.DoneFunc, error) {
	return nil, nil, s.err
}

// TestGRPCEndpoint_SelectFailureIsLocalError 是 #137 的回归测试：gRPC 路径
// 选点失败必须包装为 localError（与 HTTP 路径及 errors.go 的 localError
// 契约一致）——此前裸透出，消费方按 localFault/callerFault 归类时把它
// 误判为节点/网络故障（重试、熔断样本、EWMA 惩罚全部错向）。
func TestGRPCEndpoint_SelectFailureIsLocalError(t *testing.T) {
	c := newTestServiceClient(t)
	factory := NewGRPCEndpointFactory(c, WithSelector(&erroringSelector{err: errors.New("all nodes filtered out")}))
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	_, err = ep(context.Background(), GRPCRequest{Request: wrapperspb.String("x"), Reply: &wrapperspb.StringValue{}})
	var le *localError
	if !errors.As(err, &le) {
		t.Fatalf("select failure must be wrapped as localError (#137), got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "select node") {
		t.Errorf("expected 'select node' context in error, got: %v", err)
	}
	if retryable(err) {
		t.Error("local deterministic error must not be retryable")
	}
	if !callerFault(err) {
		t.Error("local deterministic error must classify as caller fault (not a node fault)")
	}
}

// stubNode 是选择器测试用的固定节点（#215 回归测试用）。
type stubNode struct{ addr string }

func (n *stubNode) Address() string             { return n.addr }
func (n *stubNode) Weight() float64             { return 1 }
func (n *stubNode) ServiceName() string         { return "svc-a" }
func (n *stubNode) Metadata() map[string]string { return nil }

// captureDoneSelector 选点恒返回同一节点，done 收集回写的 DoneInfo
// （#215 回归测试用：用假 done 断言 Acquire 失败路径的回写 Err 归属）。
type captureDoneSelector struct {
	node  loadbalance.Node
	dones *[]loadbalance.DoneInfo
}

func (s *captureDoneSelector) Select(context.Context, []loadbalance.Node, ...loadbalance.SelectOption) (loadbalance.Node, loadbalance.DoneFunc, error) {
	return s.node, func(_ context.Context, di loadbalance.DoneInfo) {
		*s.dones = append(*s.dones, di)
	}, nil
}

// TestGRPCEndpoint_AcquireFailureDoesNotPenalizeNode 是 #215 的回归测试：
// Acquire 失败时 done 必须回写 Err: nil——Acquire 失败面全是本地错误
// （池满 max size reached / 池已 Close 的 ErrPoolClosed / 拨号配置错误，
// pool.go），与被选节点的健康无关；p2c makeDone 对非 nil Err 一律追加
// EWMA 惩罚时长，本地容量问题（池满期间每次调用选中的节点都吃固定惩罚）
// 不得系统性拉偏流量分布。与 #97（熔断拒绝不回写节点惩罚）同一红线。
//
// 本地失败注入：直接 Close 连接池，Acquire 恒返回 ErrPoolClosed（入口终态
// 闸短路，不触达网络、不确定时）。
func TestGRPCEndpoint_AcquireFailureDoesNotPenalizeNode(t *testing.T) {
	c := newTestServiceClient(t)
	var dones []loadbalance.DoneInfo
	factory := NewGRPCEndpointFactory(c, WithSelector(&captureDoneSelector{
		node:  &stubNode{addr: "127.0.0.1:1"},
		dones: &dones,
	}))
	defer factory.Close(context.Background())

	ep, err := factory.MakeEndpoint("svc-a")
	if err != nil {
		t.Fatalf("MakeEndpoint: %v", err)
	}

	factory.pool.Close(context.Background())

	_, callErr := ep(context.Background(), GRPCRequest{
		GrpcServiceName: "helloworld.Greeter",
		Method:          "SayHello",
		Request:         wrapperspb.String("x"),
		Reply:           &wrapperspb.StringValue{},
	})
	if callErr == nil {
		t.Fatal("expected error from closed pool")
	}
	if !strings.Contains(callErr.Error(), "get grpc conn") {
		t.Errorf("expected 'get grpc conn' context in error, got: %v", callErr)
	}

	if len(dones) != 1 {
		t.Fatalf("done called %d times, want 1", len(dones))
	}
	if dones[0].Err != nil {
		t.Fatalf("Acquire 失败回写 Err = %v, want nil（本地错误不惩罚节点，#215）", dones[0].Err)
	}
	if !dones[0].CallerFault {
		t.Fatal("Acquire 失败回写 CallerFault = false, want true（本地错误节点零触达，不得留假延迟样本）")
	}
}
