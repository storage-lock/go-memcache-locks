package memcache_locks

import (
	"context"
	"fmt"

	memcache_storage "github.com/storage-lock/go-memcache-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
	"github.com/bradfitz/gomemcache/memcache"
)

var clientStorageLockFactoryBeanFactory *storage_lock_factory.StorageLockFactoryBeanFactory[*memcache.Client, *memcache.Client] = storage_lock_factory.NewStorageLockFactoryBeanFactory[*memcache.Client, *memcache.Client]()

// newMemcacheStorage 指向 memcache_storage.NewMemcacheStorage，包级变量以便单测注入
// 构造失败或替身，覆盖 GetOrInit initFunc 的成功/错误分支。client/servers 双入口共用。
var newMemcacheStorage = memcache_storage.NewMemcacheStorage

func NewMemcacheLockByClient(ctx context.Context, client *memcache.Client, lockId string) (*storage_lock.StorageLock, error) {
	factory, err := GetMemcacheLockFactoryByClient(ctx, client)
	if err != nil {
		return nil, err
	}
	return factory.CreateLock(lockId)
}

func NewMemcacheLockByClientWithOptions(ctx context.Context, client *memcache.Client, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetMemcacheLockFactoryByClient(ctx, client)
	if err != nil {
		return nil, err
	}
	return factory.CreateLockWithOptions(options)
}

func GetMemcacheLockFactoryByClient(ctx context.Context, client *memcache.Client) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
	if client == nil {
		return nil, fmt.Errorf("client can not nil")
	}
	return clientStorageLockFactoryBeanFactory.GetOrInit(ctx, client, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
		connectionManager := memcache_storage.NewMemcacheConnectionManagerFromClient(client)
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

// GetMemcacheLockFactoryByClientWithStorageOptions 与 GetMemcacheLockFactoryByClient 相同，
// 可额外指定底层 MemcacheStorage 的可选参数（TimeProvider、KeyPrefix 等）。
//
// 注意：工厂按 client 单例缓存，第一次初始化后这些参数不再生效；
// 想换时间源/KeyPrefix 请先 ShutdownAllFactories 再重建。
func GetMemcacheLockFactoryByClientWithStorageOptions(ctx context.Context, client *memcache.Client, options *memcache_storage.MemcacheStorageOptions) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
	if client == nil {
		return nil, fmt.Errorf("client can not nil")
	}
	if options == nil {
		options = memcache_storage.NewMemcacheStorageOptions()
	}
	return clientStorageLockFactoryBeanFactory.GetOrInit(ctx, client, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*memcache.Client], error) {
		options.SetConnectionManager(memcache_storage.NewMemcacheConnectionManagerFromClient(client))
		storage, err := newMemcacheStorage(ctx, options)
		if err != nil {
			return nil, err
		}
		return storage_lock_factory.NewStorageLockFactory[*memcache.Client](storage, options.ConnectionManager), nil
	})
}

// NewMemcacheLockByClientWithStorageOptions 从已有客户端 + 底层存储选项 + 锁选项创建锁。
func NewMemcacheLockByClientWithStorageOptions(ctx context.Context, client *memcache.Client, lockId string, storageOptions *memcache_storage.MemcacheStorageOptions, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetMemcacheLockFactoryByClientWithStorageOptions(ctx, client, storageOptions)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return factory.CreateLock(lockId)
	}
	return factory.CreateLockWithOptions(options)
}
