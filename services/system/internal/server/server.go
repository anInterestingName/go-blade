// Package server 实现 SystemService gRPC 服务契约。
package server

import (
	"context"
	"reflect"
	"sync"
	"time"

	"github.com/go-blade/api/events"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/translation"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"gorm.io/gorm"
)

const maxPageSize = 500

// SystemServer 实现 systemv1.SystemServiceServer 与 settingsv1.SettingsServiceServer 接口契约。
type SystemServer struct {
	systemv1.UnimplementedSystemServiceServer
	settingsv1.UnimplementedSettingsServiceServer
	svcCtx                 *svc.ServiceContext
	settingsReg            *settings.Registry
	settingsCallers        map[string]pkgrpc.ServiceCallerPolicy
	settingsRedis          settingRedisStore
	settingsTTL            time.Duration
	settingsInvAttempts    int
	settingsInvBackoff     time.Duration
	settingsStore          managedSettingStore
	settingsCache          *settingCache
	settingDocStore        settingDocStore
	settingDocCache        *settingDocCache
	settingDocAllowDevHTTP *bool
	userTranslations       *translation.Resolver[userRelationFields]
	dictCache              *dictGroupCache
	rbacActorCache         *cache.Cache[svc.RBACActorSnapshot]
	deptTreeCache          *cache.Cache[[]model.Dept]
	regionTreeCache        *cache.Cache[[]*systemv1.RegionInfo]
	platformMenusCache     *cache.Cache[svc.PlatformExclusiveMenus]
	tenantActiveCache      *cache.Cache[bool]
}

// NewSystemServer 构造 SystemServer 实例。
func NewSystemServer(svcCtx *svc.ServiceContext, opts ...SystemServerOption) *SystemServer {
	s := &SystemServer{
		svcCtx: svcCtx,
	}
	s.initSettingsComponents(opts...)
	s.initSettingDocComponents()
	s.userTranslations = newUserTranslations(s)
	if svcCtx != nil {
		if svcCtx.Redis != nil {
			s.dictCache = newDictGroupCache(svcCtx.Redis)
		}
		if svcCtx.RBACActorCache != nil {
			s.rbacActorCache = svcCtx.RBACActorCache
		} else {
			s.rbacActorCache = svc.NewRBACActorCache(svcCtx.Redis)
		}
		if svcCtx.DeptTreeCache != nil {
			s.deptTreeCache = svcCtx.DeptTreeCache
		} else {
			s.deptTreeCache = svc.NewDeptTreeCache(svcCtx.Redis)
		}
		if svcCtx.RegionTreeCache != nil {
			s.regionTreeCache = svcCtx.RegionTreeCache
		} else {
			s.regionTreeCache = svc.NewRegionTreeCache(svcCtx.Redis)
		}
		if svcCtx.PlatformMenusCache != nil {
			s.platformMenusCache = svcCtx.PlatformMenusCache
		} else {
			s.platformMenusCache = svc.NewPlatformMenusCache(svcCtx.Redis)
		}
		if svcCtx.TenantActiveCache != nil {
			s.tenantActiveCache = svcCtx.TenantActiveCache
		} else {
			s.tenantActiveCache = svc.NewTenantActiveCache(svcCtx.Redis)
		}
	}
	return s
}

// withDB 浅拷贝 SystemServer 与 ServiceContext 并替换 DB 为指定事务句柄；
// 为防止事务快照句柄（如 REPEATABLE READ）进入共享缓存 Singleflight 造成回滚连坐或旧快照脏回填，事务克隆体禁用所有共享缓存实例。
func (s *SystemServer) withDB(tx *gorm.DB) *SystemServer {
	if s == nil {
		return nil
	}
	clone := *s
	clone.svcCtx = s.svcCtx.WithDB(tx)
	clone.dictCache = nil
	clone.rbacActorCache = nil
	clone.deptTreeCache = nil
	clone.regionTreeCache = nil
	clone.platformMenusCache = nil
	clone.tenantActiveCache = nil
	return &clone
}

type sysTableCacheKey struct {
	pool  any
	table string
}

var (
	sysTableCacheMu sync.RWMutex
	sysTableCache   = make(map[sysTableCacheKey]struct{})
)

func sysDBCacheKey(db *gorm.DB) any {
	if db.Config != nil && db.Config.ConnPool != nil && reflect.TypeOf(db.Config.ConnPool).Comparable() {
		return db.Config.ConnPool
	}
	return db
}

// sysHasTable 按数据库连接池/实例缓存表存在性（仅缓存 exists==true，避免污染多 DB 单测与先建服务后建表场景）。
func sysHasTable(db *gorm.DB, dst any, table string) bool {
	if db == nil {
		return false
	}
	m := db.Migrator()
	if m == nil {
		return false
	}
	key := sysTableCacheKey{pool: sysDBCacheKey(db), table: table}
	sysTableCacheMu.RLock()
	_, hit := sysTableCache[key]
	sysTableCacheMu.RUnlock()
	if hit {
		return true
	}
	if !m.HasTable(dst) {
		return false
	}
	sysTableCacheMu.Lock()
	if len(sysTableCache) >= 4096 {
		clear(sysTableCache)
	}
	sysTableCache[key] = struct{}{}
	sysTableCacheMu.Unlock()
	return true
}

// executeWithRBACOutbox 在同一本地数据库事务中执行 RBAC 写操作并将权限变更事件原子落盘至 `blade_mq_outbox`（若表存在），
// 事务提交后立即推进一次 OutboxRelay 扫描投递；若测试环境未迁移 Outbox 表则回退至直接发布。
func (s *SystemServer) executeWithRBACOutbox(
	ctx context.Context,
	action string,
	roleIDs []int64,
	userIDs []int64,
	bizFn func(tx *gorm.DB) error,
) error {
	tenantID := rbacChangedTenant(tenant.FromTenant(ctx), action)
	return s.executeWithRBACOutboxForTenant(ctx, tenantID, action, roleIDs, userIDs, bizFn)
}

func (s *SystemServer) executeWithRBACOutboxForTenant(
	ctx context.Context,
	eventTenantID string,
	action string,
	roleIDs []int64,
	userIDs []int64,
	bizFn func(tx *gorm.DB) error,
) error {
	keyTenant := eventTenantID
	if keyTenant == "" {
		keyTenant = tenant.FromTenant(ctx)
	}
	ev := events.RBACChangedEvent{
		TenantID: eventTenantID,
		Action:   action,
		RoleIDs:  roleIDs,
		UserIDs:  userIDs,
	}

	if s.svcCtx.MQBroker != nil && sysHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox") {
		if err := mq.ExecuteInTx(ctx, s.svcCtx.DB, events.TopicRBACChanged, ev, bizFn, mq.WithKey(keyTenant)); err != nil {
			return err
		}
		s.flushOutboxOnce(ctx)
		return nil
	}

	if err := s.svcCtx.DB.WithContext(ctx).Transaction(bizFn); err != nil {
		return err
	}
	s.publishRBACChangedForTenant(ctx, eventTenantID, action, roleIDs, userIDs)
	return nil
}

func (s *SystemServer) flushOutboxOnce(ctx context.Context) {
	if s == nil || s.svcCtx == nil {
		return
	}
	s.svcCtx.FlushOutboxOnce(ctx)
}

// publishRBACChanged 向消息队列发布 RBAC 权限变更广播事件，通知所有网关实例实时失效权限缓存。
func (s *SystemServer) publishRBACChanged(ctx context.Context, action string, roleIDs []int64, userIDs []int64) {
	s.publishRBACChangedForTenant(ctx, rbacChangedTenant(tenant.FromTenant(ctx), action), action, roleIDs, userIDs)
}

func (s *SystemServer) publishRBACChangedForTenant(ctx context.Context, eventTenantID, action string, roleIDs []int64, userIDs []int64) {
	if s == nil || s.svcCtx == nil {
		return
	}
	broker := s.svcCtx.MQBroker
	if broker == nil {
		return
	}
	keyTenant := eventTenantID
	if keyTenant == "" {
		keyTenant = tenant.FromTenant(ctx)
	}
	ev := events.RBACChangedEvent{
		TenantID: eventTenantID,
		Action:   action,
		RoleIDs:  roleIDs,
		UserIDs:  userIDs,
	}
	if err := broker.Publish(ctx, events.TopicRBACChanged, ev, mq.WithKey(keyTenant)); err != nil {
		logger.Component("system.rbac").Error(ctx, "publish rbac changed event failed",
			logger.Event("system.rbac.publish.failed"),
			logger.String("action", action),
			logger.Err(err),
		)
	}
}

func normalizePage(current, size int64) (int64, int64) {
	return database.NormalizePage(current, size, 10, maxPageSize)
}

// isSuperAdmin 判断逗号分隔的角色字符串中是否包含超级管理员角色（administrator 或 admin）。
func isSuperAdmin(roleNames string) bool {
	return jwt.IsSuperAdminRole(roleNames)
}

// rbacChangedTenant 全局菜单变更失效全部租户权限，其余授权变更保持租户隔离。
func rbacChangedTenant(tenantID, action string) string {
	if action == "save_menu" || action == "delete_menus" {
		return ""
	}
	return tenantID
}
