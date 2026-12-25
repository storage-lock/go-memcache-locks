package memcache_locks

import (
	"context"
	"fmt"

	memcache_storage "github.com/storage-lock/go-memcache-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
	"github.com/bradfitz/gomemcache/memcache"
	"strings"
)

var serversStorageLockFactoryBeanFactory *storage_lock_factory.StorageLockFactoryBeanFactory[string, *memcache.Client] = storage_lock_factory.NewStorageLockFactoryBeanFactory[string, *memcache.Client]()

func NewMemcacheLockByServers(ctx context.Context, servers []string, lockId string) (*storage_lock.StorageLock, error) {
	factory, err := GetMemcacheLockFactoryByServers(ctx, servers)
	if err != nil {
		return nil, err
	}
	return factory.CreateLock(lockId)
}

func NewMemcacheLockByServersWithOptions(ctx context.Context, servers []string, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetMemcacheLockFactoryByServers(ctx, servers)
	if err != nil {
		return nil, err
	}
	return factory.CreateLockWithOptions(options)
}

// serversKey 将服务器列表转为缓存 key
func serversKey(servers []string) string {
	return strings.Join(servers, ",")
}

func GetMemcacheLockFactoryByServers(ctx context.Context, servers []string) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
	if len(servers) == 0 {
		return nil, fmt.Errorf("servers can not empty")
	}
	key := serversKey(servers)
	return serversStorageLockFactoryBeanFactory.GetOrInit(ctx, key, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
		connectionManager := memcache_storage.NewMemcacheConnectionManagerFromServers(servers)
		options := memcache_storage.NewMemcacheStorageOptions().SetConnectionManager(connectionManager)
		options.SetTimeProvider(currentTimeProvider())
		storage, err := newMemcacheStorage(ctx, options)
		if err != nil {
			return nil, err
		}
		factory := storage_lock_factory.NewStorageLockFactory(storage, options.ConnectionManager)
		return factory, nil
	})
}

// GetMemcacheLockFactoryByServersWithStorageOptions 与 GetMemcacheLockFactoryByServers 相同，
// 可额外指定底层 MemcacheStorage 的可选参数（TimeProvider、KeyPrefix 等）。
//
// 注意：工厂按 servers 单例缓存，第一次初始化后这些参数不再生效；
// 想换时间源/KeyPrefix 请先 ShutdownAllFactories 再重建。
func GetMemcacheLockFactoryByServersWithStorageOptions(ctx context.Context, servers []string, options *memcache_storage.MemcacheStorageOptions) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
	if len(servers) == 0 {
		return nil, fmt.Errorf("servers can not empty")
	}
	if options == nil {
		options = memcache_storage.NewMemcacheStorageOptions()
	}
	key := serversKey(servers)
	return serversStorageLockFactoryBeanFactory.GetOrInit(ctx, key, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
		options.SetConnectionManager(memcache_storage.NewMemcacheConnectionManagerFromServers(servers))
		storage, err := newMemcacheStorage(ctx, options)
		if err != nil {
			return nil, err
		}
		return storage_lock_factory.NewStorageLockFactory[*memcache.Client](storage, options.ConnectionManager), nil
	})
}

// NewMemcacheLockByServersWithStorageOptions 从 servers + 底层存储选项 + 锁选项创建锁。
func NewMemcacheLockByServersWithStorageOptions(ctx context.Context, servers []string, lockId string, storageOptions *memcache_storage.MemcacheStorageOptions, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetMemcacheLockFactoryByServersWithStorageOptions(ctx, servers, storageOptions)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return factory.CreateLock(lockId)
	}
	return factory.CreateLockWithOptions(options)
}
