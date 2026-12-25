package memcache_locks

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/bradfitz/gomemcache/memcache"

	"github.com/storage-lock/go-storage"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
)

// Memcache 没有服务端时间 API，go-memcache-storage 在未注入 TimeProvider 时会退回
// 公共 NTP（MemcacheStorage.Init 里 newNTPTimeProvider）。公共 NTP 依赖外网可达，
// 每次 GetTime 都是一次公网往返，且各客户端锚定的基准可能不同，对租约过期判断
// 不利；因此本包默认注入本机时间（比"公网 NTP 且不可达时直接报错"更可控），
// 语义上仍要求部署方保证节点间时钟同步。
//
// 内网部署、离线环境或已统一 NTP 的集群，建议在首次创建工厂之前调用
// SetDefaultTimeProvider 注入外部时间源（如 github.com/storage-lock/go-ntp-time-provider，
// 指向内网 NTP）。
//
// 注意工厂是按 client/servers 单例缓存的，SetDefaultTimeProvider 只影响之后
// 新创建的工厂；已经创建过的工厂要先用 ShutdownAllFactories 关掉再重建。
var (
	defaultTimeProviderMu sync.RWMutex
	defaultTimeProvider   storage.TimeProvider = localTimeProvider{}
)

// localTimeProvider 本机时间源（不依赖外网）。
type localTimeProvider struct{}

func (localTimeProvider) GetTime(ctx context.Context) (time.Time, error) { return time.Now(), nil }

// currentTimeProvider 返回当前生效的默认时间源，并发安全。
func currentTimeProvider() storage.TimeProvider {
	defaultTimeProviderMu.RLock()
	defer defaultTimeProviderMu.RUnlock()
	return defaultTimeProvider
}

// SetDefaultTimeProvider 替换本包创建工厂时注入的默认时间源。
// 传 nil 表示恢复默认的本机时间。已经创建过的工厂不会自动切换时间源，
// 需要先 ShutdownAllFactories 再重新创建。
func SetDefaultTimeProvider(provider storage.TimeProvider) {
	if provider == nil {
		provider = localTimeProvider{}
	}
	defaultTimeProviderMu.Lock()
	defer defaultTimeProviderMu.Unlock()
	defaultTimeProvider = provider
}

// ShutdownAllFactories 关闭并清空本包缓存的所有锁工厂（client 与 servers 两套缓存）。
//
// 用途：更换默认时间源（SetDefaultTimeProvider）、更换连接之后重建工厂。
//
// 只报告「真实存在的工厂」关闭时的错误：BeanFactory 会缓存初始化失败的 bean
// （Factory 为 nil，Err 为当初的初始化错误），这些历史错误与本次关闭无关。
func ShutdownAllFactories(ctx context.Context) error {
	var errs []error
	{
		live := map[*memcache.Client]struct{}{}
		clientStorageLockFactoryBeanFactory.VisitBeanMap(func(beanMap map[*memcache.Client]*storage_lock_factory.Bean[*memcache.Client]) {
			for key, bean := range beanMap {
				if bean.Factory != nil {
					live[key] = struct{}{}
				}
			}
		})
		for key, err := range clientStorageLockFactoryBeanFactory.ShutdownAll(ctx) {
			if err == nil {
				continue
			}
			if _, ok := live[key]; ok {
				errs = append(errs, err)
			}
		}
	}
	{
		live := map[string]struct{}{}
		serversStorageLockFactoryBeanFactory.VisitBeanMap(func(beanMap map[string]*storage_lock_factory.Bean[*memcache.Client]) {
			for key, bean := range beanMap {
				if bean.Factory != nil {
					live[key] = struct{}{}
				}
			}
		})
		for key, err := range serversStorageLockFactoryBeanFactory.ShutdownAll(ctx) {
			if err == nil {
				continue
			}
			if _, ok := live[key]; ok {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
