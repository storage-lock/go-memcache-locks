package memcache_locks

// T4 回归测试：打包层导出的句柄入口必须对 nil 入参返回错误，而不是把 nil 塞进
// BeanFactory 后在初始化阶段 panic（审查时逐个手测过，旧实现会 panic）。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestT4_NilInputsRejected(t *testing.T) {
	ctx := context.Background()
	_, err := GetMemcacheLockFactoryByClient(ctx, nil)
	assert.Error(t, err)
	_, err = NewMemcacheLockByClient(ctx, nil, "lock")
	assert.Error(t, err)
	_, err = GetMemcacheLockFactoryByServers(ctx, nil)
	assert.Error(t, err)
}
