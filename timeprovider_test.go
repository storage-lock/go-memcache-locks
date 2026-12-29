package memcache_locks

// T4 回归测试：本包此前建立工厂时固定 `NewMemcacheStorageOptions().SetConnectionManager(...)`，
// StorageOptions 没有任何对外注入时间源的通路。Memcache 没有时间 API，
// go-memcache-storage 未注入时间源时默认用公共 NTP（依赖外网可达，且各客户端
// 锚定的基准可能不同）。本包改为包级可替换的默认时间源，默认注入本机时间（可控、
// 不依赖外网），并允许显式换成内网 NTP 等。
// 这里证明：默认是本机时间、nil 可复位、注入会透传到 StorageOptions、
// 清缓存后换时间源生效、WithStorageOptions 可直接指定时间源与 KeyPrefix。

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bradfitz/gomemcache/memcache"

	memcache_storage "github.com/storage-lock/go-memcache-storage"
	"github.com/storage-lock/go-storage"
	"github.com/stretchr/testify/assert"
)

type t4FixedProvider struct {
	mu    sync.Mutex
	value time.Time
	calls int
}

func (p *t4FixedProvider) GetTime(ctx context.Context) (time.Time, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.value, nil
}

func (p *t4FixedProvider) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// t4Setup 清空工厂缓存，并在收尾时再清一次。缓存 key 用真实可关的 memcache
// 客户端（指向不存在端口），因为工厂的 ConnectionManager 在 Shutdown 时会
// Close 它；构造桩已替换为内存存储，Init 里不会真的 Ping 这个客户端。
func t4Setup(t *testing.T) *memcache.Client {
	t.Helper()
	_ = ShutdownAllFactories(context.Background())
	c := memcache.New("127.0.0.1:19998")
	t.Cleanup(func() {
		_ = ShutdownAllFactories(context.Background())
		_ = c.Close() // memcache.Client.Close 幂等
	})
	return c
}

// t4SwapCtor 用内存存储替换双入口共用的构造桩，并把工厂传给 StorageOptions
// 的时间源记到 sink。
func t4SwapCtor(t *testing.T, sink *storage.TimeProvider) {
	t.Helper()
	old := newMemcacheStorage
	newMemcacheStorage = func(ctx context.Context, options *memcache_storage.MemcacheStorageOptions) (*memcache_storage.MemcacheStorage, error) {
		if assert.NotNil(t, options) {
			*sink = options.TimeProvider
		}
		// 零值 *MemcacheStorage 即可：本测试只观察 options 透传，
	// 不调用存储方法（GetTime 的 NTP/注入逻辑由 go-memcache-storage 自身测试覆盖）。
		return &memcache_storage.MemcacheStorage{}, nil
	}
	t.Cleanup(func() { newMemcacheStorage = old })
}

func TestT4_TimeProvider_DefaultIsLocalAndNilResets(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)

	assert.NotNil(t, currentTimeProvider(), "默认注入本机时间（不依赖公共 NTP）")
	_, err := currentTimeProvider().GetTime(context.Background())
	assert.NoError(t, err)

	custom := &t4FixedProvider{value: time.Unix(1790000000, 0)}
	SetDefaultTimeProvider(custom)
	assert.Equal(t, custom, currentTimeProvider())

	SetDefaultTimeProvider(nil)
	assert.NotNil(t, currentTimeProvider())
	_, err = currentTimeProvider().GetTime(context.Background())
	assert.NoError(t, err)
}

func TestT4_TimeProvider_ConcurrentSwapIsRaceFree(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = currentTimeProvider()
		}()
		go func(seed int) {
			defer wg.Done()
			SetDefaultTimeProvider(&t4FixedProvider{value: time.Unix(int64(seed), 0)})
		}(i)
	}
	wg.Wait()
	SetDefaultTimeProvider(orig)
}

func TestT4_TimeProvider_PassthroughToStorageOptions(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	client := t4Setup(t)

	// 默认（本机时间）就会注入
	SetDefaultTimeProvider(nil)
	var gotDefault storage.TimeProvider
	t4SwapCtor(t, &gotDefault)
	_, err := GetMemcacheLockFactoryByClient(ctx, client)
	assert.NoError(t, err)
	assert.NotNil(t, gotDefault, "默认必须注入本机时间，避免回退到公共 NTP")

	// 显式注入的外部时间源会透传
	t4Setup(t)
	injected := &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 20, 30, 0, time.UTC)}
	SetDefaultTimeProvider(injected)
	var got storage.TimeProvider
	t4SwapCtor(t, &got)
	_, err = GetMemcacheLockFactoryByClient(ctx, client)
	assert.NoError(t, err)
	assert.Equal(t, injected, got, "client 入口必须透传 SetDefaultTimeProvider 注入的时间源")

	// servers 入口同样透传
	var gotServers storage.TimeProvider
	t4SwapCtor(t, &gotServers)
	_, err = GetMemcacheLockFactoryByServers(ctx, []string{"127.0.0.1:19998"})
	assert.NoError(t, err)
	assert.Equal(t, injected, gotServers, "servers 入口同样必须透传")
}

func TestT4_TimeProvider_CachedFactoryKeepsOldProviderUntilShutdown(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	client := t4Setup(t)

	first := &t4FixedProvider{value: time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)}
	SetDefaultTimeProvider(first)
	var gotFirst storage.TimeProvider
	t4SwapCtor(t, &gotFirst)
	_, err := GetMemcacheLockFactoryByClient(ctx, client)
	assert.NoError(t, err)
	assert.Equal(t, first, gotFirst)

	second := &t4FixedProvider{value: time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)}
	SetDefaultTimeProvider(second)
	var gotCached storage.TimeProvider
	t4SwapCtor(t, &gotCached)
	_, err = GetMemcacheLockFactoryByClient(ctx, client)
	assert.NoError(t, err)
	assert.Nil(t, gotCached, "缓存命中不应重建工厂")

	assert.NoError(t, ShutdownAllFactories(ctx))
	var gotNew storage.TimeProvider
	t4SwapCtor(t, &gotNew)
	_, err = GetMemcacheLockFactoryByClient(ctx, client)
	assert.NoError(t, err)
	assert.Equal(t, second, gotNew)
}

func TestT4_StorageOptionsEntry_ExplicitOptionsWin(t *testing.T) {
	orig := currentTimeProvider()
	defer SetDefaultTimeProvider(orig)
	ctx := context.Background()
	client := t4Setup(t)

	// 显式 StorageOptions 未设置 TimeProvider：不强行注入包级默认（保持 nil）
	SetDefaultTimeProvider(&t4FixedProvider{value: time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)})
	var got storage.TimeProvider
	t4SwapCtor(t, &got)
	options := memcache_storage.NewMemcacheStorageOptions().SetKeyPrefix("t4-prefix")
	_, err := GetMemcacheLockFactoryByClientWithStorageOptions(ctx, client, options)
	assert.NoError(t, err)
	assert.Nil(t, got)
	assert.Equal(t, "t4-prefix", options.KeyPrefix)

	// 显式设置时间源时原样生效
	t4Setup(t)
	explicit := &t4FixedProvider{value: time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)}
	var got2 storage.TimeProvider
	t4SwapCtor(t, &got2)
	options2 := memcache_storage.NewMemcacheStorageOptions().SetTimeProvider(explicit)
	_, err = GetMemcacheLockFactoryByClientWithStorageOptions(ctx, client, options2)
	assert.NoError(t, err)
	assert.Equal(t, explicit, got2)
}

func TestT4_NilClientAndEmptyServersRejected(t *testing.T) {
	ctx := context.Background()
	_, err := GetMemcacheLockFactoryByClient(ctx, nil)
	assert.Error(t, err)
	_, err = NewMemcacheLockByClient(ctx, nil, "x")
	assert.Error(t, err)
	_, err = GetMemcacheLockFactoryByClientWithStorageOptions(ctx, nil, nil)
	assert.Error(t, err)
	_, err = GetMemcacheLockFactoryByServers(ctx, nil)
	assert.Error(t, err)
	_, err = GetMemcacheLockFactoryByServersWithStorageOptions(ctx, nil, nil)
	assert.Error(t, err)
}
