// Package server 暴露 VPN 面板与账户 RPC 并按请求复核权限。
package server

import (
	"context"
	"strconv"
	"sync"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/marzban"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

var vpnSettingsLogger = logger.Component("vpn.settings")

// BusinessAccess 提供 System 的实时权限查询。
type BusinessAccess interface {
	ResolveBusinessAccess(context.Context, *systemv1.ResolveBusinessAccessRequest, ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error)
}

// Panel 提供单块面板的只读状态和账户查询。
type Panel interface {
	Version(context.Context) (string, error)
	Account(context.Context, string) (marzban.AccountSnapshot, error)
	Accounts(context.Context, []string) (map[string]marzban.AccountSnapshot, error)
	SearchUsernames(context.Context, string, int32) ([]string, *int32, error)
	AccountUsage(context.Context, string, string) (int64, error)
}

// RuntimeSettingReader 定义 VPN 运行期读取受管布尔开关的最小客户端契约。
type RuntimeSettingReader interface {
	// GetBool 以当前用户身份读取租户配置。
	GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error)
	// GetServiceBool 以受信调用方身份读取显式授权租户的配置。
	GetServiceBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error)
}

// Server 是 VPN 服务的 gRPC 实现。
type Server struct {
	v1.UnimplementedVPNServiceServer
	access               BusinessAccess
	settings             RuntimeSettingReader
	panel                Panel
	panels               *panelRegistry
	db                   *gorm.DB
	redis                *zeroredis.Redis
	panelMetaCache       *cache.Cache[cachedPanelMeta]
	panelVerCache        *cache.Cache[string]
	subLinkCache         *cache.Cache[string]
	writer               AccountWriter
	createProtocol       string
	inventoryOff         bool
	writesEnabled        bool
	subscriptionsEnabled bool
	cancelBackoffsOnce   sync.Once
	cancelBackoffs       *cancelBackoffTracker
	workerLimitMu        sync.Mutex
	panelLimiters        map[string]chan struct{}
	accountLocks         map[string]*accountLockEntry
	accountSummaryOnce   sync.Once
	accountSummaryStore  *accountSummaryCache
	revokeLinkLimitOnce  sync.Once
	revokeLinkLimiter    *selfLinkMemoryLimiter
}

// ServerOption 自定义 VPN 服务的装配选项。
type ServerOption func(*Server)

// WithRedis 为 VPN 服务注入可选的共享 Redis 客户端（为 nil 时禁用共享缓存写入）。
func WithRedis(rds *zeroredis.Redis) ServerOption {
	return func(s *Server) {
		if s != nil {
			s.redis = rds
		}
	}
}

// New 创建 VPN 服务，未传数据库时仅启用面板状态。
func New(access BusinessAccess, panel Panel, db *gorm.DB, opts ...ServerOption) *Server {
	s := &Server{access: access, panel: panel, db: db, cancelBackoffs: newCancelBackoffTracker()}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.initCaches()
	return s
}

// NewServer 创建并装配可选 Redis 的 VPN 服务实例。
func NewServer(access BusinessAccess, panel Panel, db *gorm.DB, rds *zeroredis.Redis) *Server {
	return New(access, panel, db, WithRedis(rds))
}

// SetRuntimeSettings 装配 VPN 运行时受管配置读取器。
func (s *Server) SetRuntimeSettings(reader RuntimeSettingReader) {
	if s != nil {
		s.settings = reader
	}
}

func (s *Server) requireUserSetting(ctx context.Context, def settings.Definition, disabledCode int) error {
	if s.settings == nil {
		return status.Error(codes.Unavailable, "VPN 运行时设置未就绪")
	}
	res, err := s.settings.GetBool(ctx, def, settings.ReadAuthoritative)
	if err != nil {
		vpnSettingsLogger.Error(ctx, "读取 VPN 运行时受管设置失败",
			logger.Event("vpn.settings.read_failed"),
			logger.String("setting_key", def.Key),
			logger.String(logger.FieldTenantID, tenant.FromTenant(ctx)),
			logger.Err(err),
		)
		return status.Error(codes.Unavailable, "VPN 运行时设置暂不可读取")
	}
	if !res.Value {
		return xerr.ToGrpcError(xerr.NewCodeError(disabledCode, xerr.MapErrMsg(disabledCode)))
	}
	return nil
}

func requestClaims(ctx context.Context) (*jwt.BladeClaims, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	tids, uids := md.Get(rpc.MetadataTenantID), md.Get(rpc.MetadataUserID)
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil || len(tids) != 1 || len(uids) != 1 ||
		tids[0] != claims.TenantID || uids[0] != strconv.FormatInt(claims.UserID, 10) {
		return nil, status.Error(codes.Unauthenticated, "缺少明确身份")
	}
	return claims, nil
}

// GetPanelStatus 从受控内部入口接收操作者身份，并经 System 授权后查询状态。
func (s *Server) GetPanelStatus(ctx context.Context, _ *v1.GetPanelStatusRequest) (*v1.GetPanelStatusResponse, error) {
	if _, _, err := s.authorizePanel(ctx, v1.PermissionPanelView, ""); err != nil {
		return nil, err
	}
	panel, err := s.readPanel(ctx, panelKey)
	return samplePanel(ctx, panel, err), nil
}
