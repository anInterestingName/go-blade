package svc

import (
	"slices"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/services/system/internal/model"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/protobuf/proto"
)

// RBACActorSnapshot 缓存用户身份、角色、按钮权限及数据范围类型与自定义部门 ID 集合。
type RBACActorSnapshot struct {
	User               *systemv1.UserInfo `json:"user,omitempty"`
	Roles              []string           `json:"roles,omitempty"`
	Permissions        []string           `json:"permissions,omitempty"`
	DataScopeTypes     []int32            `json:"dataScopeTypes,omitempty"`
	CustomScopeDeptIDs []int64            `json:"customScopeDeptIds,omitempty"`
}

// CloneRBACActorSnapshot 深拷贝 RBACActorSnapshot，防止 Singleflight 共享引用被调用方修改。
func CloneRBACActorSnapshot(src RBACActorSnapshot) RBACActorSnapshot {
	out := RBACActorSnapshot{
		Roles:              slices.Clone(src.Roles),
		Permissions:        slices.Clone(src.Permissions),
		DataScopeTypes:     slices.Clone(src.DataScopeTypes),
		CustomScopeDeptIDs: slices.Clone(src.CustomScopeDeptIDs),
	}
	if src.User != nil {
		if cloned, ok := proto.Clone(src.User).(*systemv1.UserInfo); ok {
			out.User = cloned
		}
	}
	return out
}

// PlatformExclusiveMenus 缓存平台租户独占菜单与空基础分组 ID 集合。
type PlatformExclusiveMenus struct {
	Excluded  []int64 `json:"excluded,omitempty"`
	EmptyBase []int64 `json:"emptyBase,omitempty"`
}

// ClonePlatformExclusiveMenus 深拷贝 PlatformExclusiveMenus。
func ClonePlatformExclusiveMenus(src PlatformExclusiveMenus) PlatformExclusiveMenus {
	return PlatformExclusiveMenus{
		Excluded:  slices.Clone(src.Excluded),
		EmptyBase: slices.Clone(src.EmptyBase),
	}
}

func remoteFromRedis(rds *zeroredis.Redis) cache.RemoteStore {
	if rds == nil {
		return nil
	}
	return rds
}

// NewParamCache 构造租户参数纯 L2 缓存（Scope Epoch + Generation + NegativeTTL 30s）。
func NewParamCache(rds *zeroredis.Redis) *cache.Cache[string] {
	return cache.NewCache[string](cache.Options{
		Service:            "system",
		Domain:             "param",
		Namespace:          "system:param",
		DefaultTTL:         10 * time.Minute,
		NegativeTTL:        30 * time.Second,
		MaxValueBytes:      16 * 1024,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             remoteFromRedis(rds),
	})
}

// NewRBACActorCache 构造用户 RBAC 权限主体纯 L2 缓存（双 Epoch + Generation + ErrNotFound 15s）。
func NewRBACActorCache(rds *zeroredis.Redis) *cache.Cache[RBACActorSnapshot] {
	return cache.NewCache[RBACActorSnapshot](cache.Options{
		Service:            "system",
		Domain:             "rbac",
		Namespace:          "system:rbac",
		EnableGlobalEpoch:  true,
		DefaultTTL:         45 * time.Second,
		MaxTTL:             45 * time.Second,
		NegativeTTL:        15 * time.Second,
		MaxValueBytes:      32 * 1024,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             remoteFromRedis(rds),
		Clone:              CloneRBACActorSnapshot,
	})
}

// NewDeptTreeCache 构造租户部门树纯 L2 缓存（Scope Epoch + Generation，256KB / 5m）。
func NewDeptTreeCache(rds *zeroredis.Redis) *cache.Cache[[]model.Dept] {
	return cache.NewCache[[]model.Dept](cache.Options{
		Service:            "system",
		Domain:             "dept_tree",
		Namespace:          "system:dept_tree",
		DefaultTTL:         5 * time.Minute,
		MaxTTL:             5 * time.Minute,
		NegativeTTL:        -1,
		MaxValueBytes:      256 * 1024,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             remoteFromRedis(rds),
		Clone:              slices.Clone[[]model.Dept],
	})
}

// NewPlatformMenusCache 构造平台独占菜单 ID 缓存（Opt-in L1 8s + L2 5m + Generation）。
func NewPlatformMenusCache(rds *zeroredis.Redis) *cache.Cache[PlatformExclusiveMenus] {
	remote := remoteFromRedis(rds)
	l1TTL := 8 * time.Second
	disableLocal := false
	if remote == nil {
		// 无 Redis 时禁用本地 L1，确保离线直改 DB 单测实时生效。
		l1TTL = 0
		disableLocal = true
	}
	return cache.NewCache[PlatformExclusiveMenus](cache.Options{
		Service:            "system",
		Domain:             "platform_menus",
		Namespace:          "system:platform_menus",
		DefaultTTL:         5 * time.Minute,
		MaxTTL:             5 * time.Minute,
		NegativeTTL:        -1,
		MaxValueBytes:      16 * 1024,
		LocalL1TTL:         l1TTL,
		DisableLocalMemory: disableLocal,
		Remote:             remote,
		Clone:              ClonePlatformExclusiveMenus,
	})
}

// NewTenantActiveCache 构造租户激活态纯 L2 缓存（Generation + ErrNotFound 30s，256B / <=30s）。
func NewTenantActiveCache(rds *zeroredis.Redis) *cache.Cache[bool] {
	return cache.NewCache[bool](cache.Options{
		Service:            "system",
		Domain:             "tenant_active",
		Namespace:          "system:tenant_active",
		DefaultTTL:         30 * time.Second,
		MaxTTL:             30 * time.Second,
		NegativeTTL:        30 * time.Second,
		MaxValueBytes:      256,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             remoteFromRedis(rds),
	})
}

// CloneRegionTree 深拷贝行政区划树节点切片，防止共享引用被并发读写篡改。
func CloneRegionTree(src []*systemv1.RegionInfo) []*systemv1.RegionInfo {
	if src == nil {
		return nil
	}
	out := make([]*systemv1.RegionInfo, len(src))
	for i, item := range src {
		if item != nil {
			if cloned, ok := proto.Clone(item).(*systemv1.RegionInfo); ok {
				out[i] = cloned
			}
		}
	}
	return out
}

// NewRegionTreeCache 构造全局行政区划树缓存（Opt-in L1 5s + L2 30m + NegativeTTL 60s + Scope Epoch + Generation）。
func NewRegionTreeCache(rds *zeroredis.Redis) *cache.Cache[[]*systemv1.RegionInfo] {
	remote := remoteFromRedis(rds)
	l1TTL := 5 * time.Second
	disableLocal := false
	if remote == nil {
		// 无 Redis 时禁用本地 L1，确保离线直改 DB 单测实时生效。
		l1TTL = 0
		disableLocal = true
	}
	return cache.NewCache[[]*systemv1.RegionInfo](cache.Options{
		Service:     "system",
		Domain:      "region",
		Namespace:   "system:region_tree",
		DefaultTTL:  30 * time.Minute,
		NegativeTTL: 60 * time.Second,
		// 全量省市区树序列化后约数百 KiB 至 1 MiB 级，放宽上限至 2 MiB 避免正常全量树触发 ErrValueTooLarge。
		MaxValueBytes:      2 * 1024 * 1024,
		LocalL1TTL:         l1TTL,
		DisableLocalMemory: disableLocal,
		Remote:             remote,
		Clone:              CloneRegionTree,
	})
}
