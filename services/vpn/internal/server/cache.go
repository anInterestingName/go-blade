package server

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	panelMetaCacheTTL     = 60 * time.Second
	panelMetaNegativeTTL  = 15 * time.Second
	panelVerCacheTTL      = 30 * time.Second
	panelVerNegativeTTL   = 15 * time.Second
	subLinkCacheTTL       = 60 * time.Second
	subLinkNegativeTTL    = 10 * time.Second
	vpnCacheMaxValueBytes = 4 * 1024
)

var vpnCacheLogger = logger.Component("vpn.cache")

// cachedPanelMeta 仅保存非敏感面板元数据与数据库原生密文凭据字节，严禁落入明文凭据。
type cachedPanelMeta struct {
	ID             snowflake.ID `json:"id"`
	PanelKey       string       `json:"panel_key"`
	Name           string       `json:"name"`
	Origin         string       `json:"origin"`
	AdminUsername  []byte       `json:"admin_username"`
	AdminPassword  []byte       `json:"admin_password"`
	CreateProtocol string       `json:"create_protocol"`
	Revision       int64        `json:"revision"`
	Status         int16        `json:"status"`
}

func toCachedPanelMeta(row panelRow) cachedPanelMeta {
	return cachedPanelMeta{
		ID:             row.ID,
		PanelKey:       row.PanelKey,
		Name:           row.Name,
		Origin:         row.Origin,
		AdminUsername:  bytes.Clone(row.AdminUsername),
		AdminPassword:  bytes.Clone(row.AdminPassword),
		CreateProtocol: row.CreateProtocol,
		Revision:       row.Revision,
		Status:         row.Status,
	}
}

func (m cachedPanelMeta) toPanelRow() panelRow {
	return panelRow{
		ID:             m.ID,
		PanelKey:       m.PanelKey,
		Name:           m.Name,
		Origin:         m.Origin,
		AdminUsername:  bytes.Clone(m.AdminUsername),
		AdminPassword:  bytes.Clone(m.AdminPassword),
		CreateProtocol: m.CreateProtocol,
		Revision:       m.Revision,
		Status:         m.Status,
	}
}

func cloneCachedPanelMeta(v cachedPanelMeta) cachedPanelMeta {
	v.AdminUsername = bytes.Clone(v.AdminUsername)
	v.AdminPassword = bytes.Clone(v.AdminPassword)
	return v
}

func remoteStoreFor(rds *zeroredis.Redis) cache.RemoteStore {
	if rds == nil {
		return nil
	}
	return rds
}

func (s *Server) hasRemoteCache() bool {
	if s == nil {
		return false
	}
	if s.redis != nil {
		return true
	}
	rds, err := pkgredis.GetRedis()
	return err == nil && rds != nil
}

func (s *Server) initCaches() {
	if s == nil {
		return
	}
	remote := remoteStoreFor(s.redis)
	s.panelMetaCache = cache.NewCache[cachedPanelMeta](cache.Options{
		Service:            "vpn",
		Domain:             "panel_meta",
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		DefaultTTL:         panelMetaCacheTTL,
		MaxTTL:             panelMetaCacheTTL,
		NegativeTTL:        panelMetaNegativeTTL,
		MaxValueBytes:      vpnCacheMaxValueBytes,
		Remote:             remote,
		Clone:              cloneCachedPanelMeta,
	})
	s.panelVerCache = cache.NewCache[string](cache.Options{
		Service:            "vpn",
		Domain:             "panel_ver",
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		DefaultTTL:         panelVerCacheTTL,
		MaxTTL:             panelVerCacheTTL,
		NegativeTTL:        panelVerNegativeTTL,
		MaxValueBytes:      vpnCacheMaxValueBytes,
		Remote:             remote,
	})
	s.initSubLinkCache()
}

// initSubLinkCache 使用 PanelStore 密钥环装配加密订阅链接缓存；未装配面板密钥环时强制 fail-closed 置空。
func (s *Server) initSubLinkCache() {
	if s == nil {
		return
	}
	if s.panels == nil || len(s.panels.keys.keys) == 0 {
		s.subLinkCache = nil
		return
	}
	keys := make(map[string][]byte, len(s.panels.keys.keys))
	for ver, raw := range s.panels.keys.keys {
		if ver < 1 || len(raw) != 32 {
			continue
		}
		keys[strconv.Itoa(ver)] = raw
	}
	activeID := strconv.Itoa(s.panels.keys.active)
	if len(keys) == 0 || len(keys[activeID]) != 32 {
		s.subLinkCache = nil
		return
	}
	bindKeyAAD := true
	codec, err := cache.NewEncryptedCodec[string](cache.EncryptedCodecOptions[string]{
		ActiveKeyID: activeID,
		Keys:        keys,
		BindKeyAAD:  &bindKeyAAD,
	})
	if err != nil {
		s.subLinkCache = nil
		return
	}
	s.subLinkCache = cache.NewCache[string](cache.Options{
		Service:            "vpn",
		Domain:             "sub_link",
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		DefaultTTL:         subLinkCacheTTL,
		MaxTTL:             subLinkCacheTTL,
		NegativeTTL:        subLinkNegativeTTL,
		MaxValueBytes:      vpnCacheMaxValueBytes,
		Remote:             remoteStoreFor(s.redis),
		KeyedCodec:         codec,
	})
}

func panelMetaCacheKey(panelKey string) (string, error) {
	return cache.FormatKey("vpn", "panel_meta", "global", panelKey)
}

func panelVerCacheKey(panelID int64) (string, error) {
	return cache.FormatKey("vpn", "panel_ver", "global", strconv.FormatInt(panelID, 10))
}

func subLinkItemKey(tid string, acctID, subID snowflake.ID) string {
	return tid + ":" + acctID.String() + ":" + subID.String()
}

// subLinkScopedRedisKey 仅供测试与校验构造按 panel_key 分片与 epoch 隔离的 Redis 数据键。
func subLinkScopedRedisKey(panelKey string, epoch int64, tid string, acctID, subID snowflake.ID) (string, error) {
	return cache.FormatKey("vpn", "sub_link", panelKey, "e"+strconv.FormatInt(epoch, 10)+":"+subLinkItemKey(tid, acctID, subID))
}

func (s *Server) loadCachedPanelByKey(ctx context.Context, key string) (panelRow, error) {
	cacheKey, kErr := panelMetaCacheKey(key)
	if s == nil || s.panelMetaCache == nil || kErr != nil {
		return loadPanel(ctx, s.db, 0, key, false)
	}
	meta, err := s.panelMetaCache.GetOrLoadWithRevision(ctx, cacheKey, 0, func(loadCtx context.Context) (cache.RevisionedValue[cachedPanelMeta], error) {
		row, err := loadPanel(loadCtx, s.db, 0, key, false)
		if err != nil {
			if status.Code(err) == codes.NotFound {
				return cache.RevisionedValue[cachedPanelMeta]{}, cache.ErrNotFound
			}
			return cache.RevisionedValue[cachedPanelMeta]{}, err
		}
		return cache.RevisionedValue[cachedPanelMeta]{
			Value:   toCachedPanelMeta(row),
			Version: row.Revision,
		}, nil
	})
	if err != nil {
		if errors.Is(err, cache.ErrNotFound) {
			return panelRow{}, status.Error(codes.NotFound, "面板不存在")
		}
		return panelRow{}, err
	}
	return meta.toPanelRow(), nil
}

func (s *Server) invalidatePanelMeta(ctx context.Context, panelKey string, revision int64) {
	if s == nil || s.panelMetaCache == nil {
		return
	}
	cacheKey, err := panelMetaCacheKey(panelKey)
	if err != nil {
		return
	}
	if err := s.panelMetaCache.InvalidateRevision(ctx, cacheKey, revision); err != nil {
		vpnCacheLogger.Warn(ctx, "清理 VPN 面板元数据缓存失败",
			logger.Event("vpn.cache.invalidate_failed"),
			logger.String("domain", "panel_meta"),
			logger.String("panel_key", panelKey),
			logger.Err(err),
		)
	}
}

func (s *Server) cachedPanelVersion(ctx context.Context, panelID int64, panel Panel) (string, error) {
	if panel == nil {
		return "", marzban.ErrUnavailable
	}
	if s == nil || s.panelVerCache == nil || panelID <= 0 {
		return panel.Version(ctx)
	}
	cacheKey, kErr := panelVerCacheKey(panelID)
	if kErr != nil {
		return panel.Version(ctx)
	}
	ver, err := s.panelVerCache.GetOrLoadWithGeneration(ctx, cacheKey, 0, func(loadCtx context.Context) (string, error) {
		v, err := panel.Version(loadCtx)
		if err != nil {
			if errors.Is(err, marzban.ErrNotFound) {
				return "", cache.ErrNotFound
			}
			return "", err
		}
		return v, nil
	})
	if err != nil {
		if errors.Is(err, cache.ErrNotFound) {
			return "", marzban.ErrNotFound
		}
		return "", err
	}
	return ver, nil
}

func (s *Server) invalidatePanelVersion(ctx context.Context, panelID int64) {
	if s == nil || s.panelVerCache == nil || panelID <= 0 {
		return
	}
	cacheKey, err := panelVerCacheKey(panelID)
	if err != nil {
		return
	}
	if err := s.panelVerCache.InvalidateKey(ctx, cacheKey); err != nil {
		vpnCacheLogger.Warn(ctx, "清理 VPN 面板版本缓存失败",
			logger.Event("vpn.cache.invalidate_failed"),
			logger.String("domain", "panel_ver"),
			logger.Int64("panel_id", panelID),
			logger.Err(err),
		)
	}
}

func (s *Server) fetchLiveSubscriptionURL(ctx context.Context, account accountBinding) (string, error) {
	panel, err := s.readPanel(ctx, account.PanelKey)
	if err != nil {
		return "", panelAccountError(ctx, err)
	}
	reader, ok := panel.(interface {
		SubscriptionURL(context.Context, string, string) (string, error)
	})
	if !ok {
		return "", status.Error(codes.Unavailable, "订阅链接暂不可用")
	}
	link, err := reader.SubscriptionURL(ctx, account.Username, account.RemoteCreatedAt)
	if err != nil {
		if errors.Is(err, marzban.ErrNotFound) {
			return "", marzban.ErrNotFound
		}
		return "", status.Error(codes.Unavailable, "订阅链接暂不可用")
	}
	return link, nil
}

// cachedSubscriptionLink 仅在配置了 PanelStore 加密密钥环时启用 Redis 密文缓存；否则 fail-closed 直接回源 Marzban。
func (s *Server) cachedSubscriptionLink(ctx context.Context, tid string, account accountBinding, subID snowflake.ID) (string, error) {
	// FAIL-CLOSED: 未装配加密密钥环时严禁向 Redis 写入任何明文订阅链接。
	if s == nil || s.subLinkCache == nil || s.panels == nil || len(s.panels.keys.keys) == 0 {
		link, err := s.fetchLiveSubscriptionURL(ctx, account)
		if errors.Is(err, marzban.ErrNotFound) {
			return "", status.Error(codes.NotFound, "订阅账户不存在")
		}
		return link, err
	}
	panelKey := account.PanelKey
	itemKey := subLinkItemKey(tid, account.ID, subID)
	if _, kErr := cache.FormatKey("vpn", "sub_link", panelKey, itemKey); kErr != nil {
		link, err := s.fetchLiveSubscriptionURL(ctx, account)
		if errors.Is(err, marzban.ErrNotFound) {
			return "", status.Error(codes.NotFound, "订阅账户不存在")
		}
		return link, err
	}
	link, err := s.subLinkCache.GetOrLoadInScopeWithGeneration(ctx, panelKey, itemKey, 0, func(loadCtx context.Context) (string, error) {
		val, err := s.fetchLiveSubscriptionURL(loadCtx, account)
		if err != nil {
			if errors.Is(err, marzban.ErrNotFound) {
				return "", cache.ErrNotFound
			}
			return "", err
		}
		return val, nil
	})
	if err != nil {
		if errors.Is(err, cache.ErrNotFound) || errors.Is(err, marzban.ErrNotFound) {
			return "", status.Error(codes.NotFound, "订阅账户不存在")
		}
		return "", err
	}
	return link, nil
}

func (s *Server) invalidateSubLink(ctx context.Context, tid, panelKey string, acctID, subID snowflake.ID) {
	if s == nil || s.subLinkCache == nil || panelKey == "" || acctID <= 0 || subID <= 0 {
		return
	}
	itemKey := subLinkItemKey(tid, acctID, subID)
	if _, err := cache.FormatKey("vpn", "sub_link", panelKey, itemKey); err != nil {
		return
	}
	if err := s.subLinkCache.InvalidateKeyInScope(ctx, panelKey, itemKey); err != nil {
		vpnCacheLogger.Warn(ctx, "清理 VPN 订阅链接缓存失败",
			logger.Event("vpn.cache.invalidate_failed"),
			logger.String("domain", "sub_link"),
			logger.String(logger.FieldTenantID, tid),
			logger.String("panel_key", panelKey),
			logger.Err(err),
		)
	}
}

func (s *Server) invalidateSubLinksForAccount(ctx context.Context, tid, panelKey string, acctID snowflake.ID) {
	if s == nil || s.subLinkCache == nil || s.db == nil || acctID <= 0 || !s.hasRemoteCache() {
		return
	}
	lookupCtx, cancel := context.WithTimeout(database.WithSensitiveSQL(context.WithoutCancel(ctx)), 2*time.Second)
	defer cancel()
	scoped := tenant.WithTenant(lookupCtx, tid)
	var rows []struct {
		ID       snowflake.ID
		PanelKey string
	}
	if err := subscriptionRows(scoped, s.db).
		Select("id, panel_key").
		Where("vpn_account_id = ? AND renewal_subscription_id IS NULL", acctID).
		Find(&rows).Error; err != nil {
		vpnCacheLogger.Warn(lookupCtx, "查询待清理 VPN 订阅链接键失败",
			logger.Event("vpn.cache.invalidate_lookup_failed"),
			logger.String("domain", "sub_link"),
			logger.String(logger.FieldTenantID, tid),
			logger.Err(err),
		)
		return
	}
	for _, row := range rows {
		pk := row.PanelKey
		if pk == "" {
			pk = panelKey
		}
		s.invalidateSubLink(lookupCtx, tid, pk, acctID, row.ID)
	}
}

func (s *Server) invalidateSubLinksForPanel(ctx context.Context, panelKey string) {
	if s == nil || s.subLinkCache == nil || panelKey == "" || !s.hasRemoteCache() {
		return
	}
	invCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := s.subLinkCache.InvalidateScope(invCtx, panelKey); err != nil {
		vpnCacheLogger.Warn(invCtx, "清理面板关联 VPN 订阅链接缓存失败",
			logger.Event("vpn.cache.invalidate_panel_failed"),
			logger.String("domain", "sub_link"),
			logger.String("panel_key", panelKey),
			logger.Err(err),
		)
	}
}
