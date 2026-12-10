// Package server 实现 System 运行时配置 gRPC 服务契约（SettingsService）。
package server

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// DefaultSettingsRegistry 返回 System 服务端默认登记的全部业务域受管设置声明集合。
func DefaultSettingsRegistry() *settings.Registry {
	authDefs := authv1.SettingsDefinitions()
	commerceDefs := commercev1.SettingsDefinitions()
	vpnDefs := vpnv1.SettingsDefinitions()
	definitions := make([]settings.Definition, 0, len(authDefs)+len(commerceDefs)+3+len(vpnDefs))
	definitions = append(definitions, authDefs...)
	definitions = append(definitions, commerceDefs...)
	definitions = append(
		definitions,
		commercev1.PaymentRechargeEnabled,
		commercev1.PaymentDirectPayEnabled,
		commercev1.PromoRechargeEnabled,
	)
	definitions = append(definitions, vpnDefs...)
	reg, err := settings.NewRegistry(definitions...)
	if err != nil {
		panic(err)
	}
	return reg
}

func isCommerceManagedSettingKey(key string) bool {
	return key == commercev1.PaymentRechargeEnabled.Key ||
		key == commercev1.PaymentDirectPayEnabled.Key
}

// SystemServerOption 定义构造 SystemServer 时的可选运行时配置扩展项。
type SystemServerOption func(*SystemServer)

// WithSettingsRegistry 注入自定义受管设置注册表（便于扩展多命名空间验证）。
func WithSettingsRegistry(reg *settings.Registry) SystemServerOption {
	return func(s *SystemServer) {
		if reg != nil {
			s.settingsReg = reg
		}
	}
}

// WithSettingsCallers 注入允许调用 GetRuntimeSetting 的内网调用方策略表。
func WithSettingsCallers(callers map[string]rpc.ServiceCallerPolicy) SystemServerOption {
	return func(s *SystemServer) {
		s.settingsCallers = cloneCallerPolicies(callers)
	}
}

// WithSettingsRedisStore 注入自定义 Redis 共享缓存连接（用于多副本或故障注入测试）。
func WithSettingsRedisStore(store settingRedisStore) SystemServerOption {
	return func(s *SystemServer) {
		s.settingsRedis = store
	}
}

// WithSettingsCacheTTL 配置常规读取缓存有效期（仍受 30 秒硬性上限约束）。
func WithSettingsCacheTTL(ttl time.Duration) SystemServerOption {
	return func(s *SystemServer) {
		s.settingsTTL = ttl
	}
}

// WithSettingsInvalidationRetry 配置缓存失效重试次数与基础退避间隔。
func WithSettingsInvalidationRetry(maxAttempts int, baseBackoff time.Duration) SystemServerOption {
	return func(s *SystemServer) {
		s.settingsInvAttempts = maxAttempts
		s.settingsInvBackoff = baseBackoff
	}
}

// WithSettingsStore 注入自定义持久化存储实现。
func WithSettingsStore(store managedSettingStore) SystemServerOption {
	return func(s *SystemServer) {
		if store != nil {
			s.settingsStore = store
		}
	}
}

func cloneCallerPolicies(src map[string]rpc.ServiceCallerPolicy) map[string]rpc.ServiceCallerPolicy {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]rpc.ServiceCallerPolicy, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (s *SystemServer) initSettingsComponents(opts ...SystemServerOption) {
	s.settingsReg = DefaultSettingsRegistry()
	if s.svcCtx != nil {
		s.settingsCallers = cloneCallerPolicies(s.svcCtx.RuntimeSettingCallers)
		if s.svcCtx.Redis != nil {
			s.settingsRedis = s.svcCtx.Redis
		}
		if s.svcCtx.RuntimeSettingCacheTTL > 0 {
			s.settingsTTL = s.svcCtx.RuntimeSettingCacheTTL
		}
		if s.svcCtx.DB != nil {
			s.settingsStore = newGormManagedSettingStore(s.svcCtx.DB)
		}
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.settingsTTL <= 0 || s.settingsTTL > config.MaxRuntimeSettingCacheTTL {
		s.settingsTTL = config.MaxRuntimeSettingCacheTTL
	}
	s.settingsCache = newSettingCache(s.settingsReg, s.settingsRedis, s.settingsTTL, s.settingsInvAttempts, s.settingsInvBackoff)
}

// GetRuntimeSetting 校验受信调用方命名空间与租户业务身份后返回运行期生效配置。
func (s *SystemServer) GetRuntimeSetting(ctx context.Context, req *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
	if req == nil || settings.ValidateKey(req.GetKey()) != nil {
		return nil, status.Error(codes.InvalidArgument, "设置键格式无效")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	namespace := settings.NamespaceOf(req.GetKey())
	_, tenantID, err := rpc.AuthorizeServiceNamespace(ctx, namespace, s.settingsCallers)
	if err != nil {
		return nil, err
	}

	def, ok := s.settingsReg.Lookup(req.GetKey())
	if jwt.FromClaims(ctx) == nil {
		md, _ := metadata.FromIncomingContext(ctx)
		if rpc.HasUserIdentityMetadata(md) {
			return nil, status.Error(codes.Unauthenticated, "机器主体请求包含用户身份")
		}
		if !def.AllowServicePrincipal {
			return nil, status.Error(codes.PermissionDenied, "机器主体无权读取该租户设置")
		}
	} else if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "设置键未注册")
	}
	mode, err := def.ResolveReadMode(req.GetReadMode())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	res, err := s.readSettingByMode(ctx, tenantID, def, mode)
	if err != nil {
		return nil, err
	}
	return &settingsv1.GetRuntimeSettingResponse{
		Record: toProtoSettingRecord(def, res),
	}, nil
}

// GetManagedSetting 校验管理员账号状态及精确查看权限后读取当前租户受管配置。
func (s *SystemServer) GetManagedSetting(ctx context.Context, req *settingsv1.GetManagedSettingRequest) (*settingsv1.GetManagedSettingResponse, error) {
	if req == nil || settings.ValidateKey(req.GetKey()) != nil {
		return nil, status.Error(codes.InvalidArgument, "设置键格式无效")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	if rpc.MachineCaller(ctx) == "commerce" && !isCommerceManagedSettingKey(req.GetKey()) {
		return nil, status.Error(codes.PermissionDenied, "调用方无权读取该设置")
	}

	def, ok := s.settingsReg.Lookup(req.GetKey())
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "设置键未注册")
	}
	reqMode := req.GetReadMode()
	if reqMode == settings.ReadUnspecified {
		reqMode = settings.ReadCached
	}
	mode, err := def.ResolveReadMode(reqMode)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	if _, err := s.ensureManagedSettingAccess(ctx, def.ViewPermission); err != nil {
		return nil, err
	}

	res, err := s.readSettingByMode(ctx, tenant.FromTenant(ctx), def, mode)
	if err != nil {
		return nil, err
	}
	return &settingsv1.GetManagedSettingResponse{
		Record: toProtoSettingRecord(def, res),
	}, nil
}

// UpdateManagedSetting 校验管理员修改权限与期望版本号后原子更新受管配置、写入审计并失效共享缓存。
func (s *SystemServer) UpdateManagedSetting(ctx context.Context, req *settingsv1.UpdateManagedSettingRequest) (*settingsv1.UpdateManagedSettingResponse, error) {
	if req == nil || settings.ValidateKey(req.GetKey()) != nil {
		return nil, status.Error(codes.InvalidArgument, "设置键格式无效")
	}
	if req.GetExpectedVersion() < 0 {
		return nil, status.Error(codes.InvalidArgument, "期望版本号不能为负数")
	}
	boolVal, hasBool := req.Value.(*settingsv1.UpdateManagedSettingRequest_BoolValue)
	if !hasBool || boolVal == nil {
		return nil, status.Error(codes.InvalidArgument, "缺少布尔设置值")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	if rpc.MachineCaller(ctx) == "commerce" && !isCommerceManagedSettingKey(req.GetKey()) {
		return nil, status.Error(codes.PermissionDenied, "调用方无权修改该设置")
	}

	def, ok := s.settingsReg.Lookup(req.GetKey())
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "设置键未注册")
	}
	if def.Type != settings.TypeBool {
		return nil, status.Error(codes.InvalidArgument, "设置值类型不匹配")
	}

	actor, err := s.ensureManagedSettingAccess(ctx, def.EditPermission)
	if err != nil {
		return nil, err
	}
	if s.settingsStore == nil {
		return nil, status.Error(codes.Unavailable, "设置存储未就绪")
	}

	tid := tenant.FromTenant(ctx)
	written, err := s.settingsStore.Update(ctx, tid, actor, def, boolVal.BoolValue, req.GetExpectedVersion())
	if err != nil {
		return nil, err
	}
	if written.Changed {
		s.settingsCache.Invalidate(ctx, tid, def, written.Record.Version)
	}
	return &settingsv1.UpdateManagedSettingResponse{
		Record: toProtoSettingRecord(def, written.Record),
	}, nil
}

// ListFeatureSettings 按当前用户在当前租户下实时持有的精确权限码过滤返回跨模块功能开关清单。
func (s *SystemServer) ListFeatureSettings(ctx context.Context, req *settingsv1.ListFeatureSettingsRequest) (*settingsv1.ListFeatureSettingsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	requestedMode, err := parseFeatureSettingsReadMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	domainFilter, err := s.parseFeatureSettingsDomain(req.GetDomain())
	if err != nil {
		return nil, err
	}

	_, perms, err := s.resolveManagedSettingActor(ctx)
	if err != nil {
		return nil, err
	}

	permSet := make(map[string]struct{}, len(perms))
	for _, p := range perms {
		permSet[p] = struct{}{}
	}

	defs := s.settingsReg.Definitions()
	items := make([]*settingsv1.FeatureSettingItem, 0, len(defs))
	tid := tenant.FromTenant(ctx)
	for _, def := range defs {
		if def.Type != settings.TypeBool {
			continue
		}
		if domainFilter != "" && def.Namespace != domainFilter {
			continue
		}
		if _, canView := permSet[def.ViewPermission]; !canView {
			continue
		}
		effectiveMode := requestedMode
		if effectiveMode == settings.ReadCached && !def.AllowsReadMode(settings.ReadCached) {
			effectiveMode = def.DefaultReadMode
		}
		mode, modeErr := def.ResolveReadMode(effectiveMode)
		if modeErr != nil {
			return nil, status.Error(codes.InvalidArgument, modeErr.Error())
		}
		res, readErr := s.readSettingByMode(ctx, tid, def, mode)
		if readErr != nil {
			return nil, readErr
		}
		_, canEdit := permSet[def.EditPermission]
		items = append(items, &settingsv1.FeatureSettingItem{
			Key:                def.Key,
			Domain:             def.Namespace,
			DisplayName:        def.DisplayName,
			Description:        def.Description,
			Enabled:            res.Value,
			Source:             featureSettingSource(res.Source),
			Version:            res.Version,
			UpdatedAt:          res.UpdatedAt,
			UpdatedBy:          res.UpdatedBy,
			CacheMaxAgeSeconds: s.featureSettingCacheMaxAgeSeconds(def),
			HighRiskClose:      isHighRiskCloseFeatureSetting(def.Key),
			CanEdit:            canEdit,
		})
	}

	return &settingsv1.ListFeatureSettingsResponse{
		Items: items,
	}, nil
}

func parseFeatureSettingsReadMode(raw string) (settings.ReadMode, error) {
	switch strings.TrimSpace(raw) {
	case "", "cached":
		return settings.ReadCached, nil
	case "authoritative":
		return settings.ReadAuthoritative, nil
	default:
		return settings.ReadUnspecified, status.Error(codes.InvalidArgument, "读取模式仅支持 cached 或 authoritative")
	}
}

func (s *SystemServer) parseFeatureSettingsDomain(raw string) (string, error) {
	domain := strings.TrimSpace(raw)
	if domain == "" {
		return "", nil
	}
	switch domain {
	case authv1.SettingsNamespace, commercev1.SettingsNamespace, vpnv1.SettingsNamespace:
		return domain, nil
	}
	for _, def := range s.settingsReg.Definitions() {
		if def.Namespace == domain {
			return domain, nil
		}
	}
	return "", status.Error(codes.InvalidArgument, "不支持的业务域筛选")
}

func featureSettingSource(src settings.ValueSource) string {
	if src == settings.SourceExplicit {
		return "tenant"
	}
	return "default"
}

func (s *SystemServer) featureSettingCacheMaxAgeSeconds(def settings.Definition) int32 {
	if !def.AllowsReadMode(settings.ReadCached) {
		return 0
	}
	ttl := s.settingsTTL
	if ttl <= 0 || ttl > config.MaxRuntimeSettingCacheTTL {
		ttl = config.MaxRuntimeSettingCacheTTL
	}
	secs := int32((ttl + time.Second - 1) / time.Second)
	maxSecs := int32(config.MaxRuntimeSettingCacheTTL / time.Second)
	if secs > maxSecs {
		return maxSecs
	}
	return secs
}

func isHighRiskCloseFeatureSetting(key string) bool {
	switch key {
	case authv1.KeyRegisterEnabled,
		commercev1.PaymentRechargeEnabled.Key,
		commercev1.PaymentDirectPayEnabled.Key,
		vpnv1.KeyCommerceFulfillmentEnabled:
		return true
	default:
		return false
	}
}

func (s *SystemServer) readSettingByMode(ctx context.Context, tenantID string, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	if s.settingsStore == nil {
		return settings.BoolResult{}, status.Error(codes.Unavailable, "设置存储未就绪")
	}
	if mode == settings.ReadAuthoritative {
		res, err := s.settingsStore.Read(ctx, tenantID, def)
		if err != nil {
			metrics.RecordSettingsRead(def.Namespace, def.Key, "authoritative", "error")
			return settings.BoolResult{}, err
		}
		metrics.RecordSettingsRead(def.Namespace, def.Key, "authoritative", "ok")
		return res, nil
	}
	return s.settingsCache.Get(ctx, tenantID, def, func(loadCtx context.Context) (settings.BoolResult, error) {
		return s.settingsStore.Read(loadCtx, tenantID, def)
	})
}

func (s *SystemServer) resolveManagedSettingActor(ctx context.Context) (settingsActor, []string, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return settingsActor{}, nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	accessCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	var operating model.Tenant
	if err := s.svcCtx.DB.WithContext(accessCtx).Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx)).Take(&operating).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return settingsActor{}, nil, status.Error(codes.Unauthenticated, "租户不可用")
		}
		return settingsActor{}, nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}

	actor, err := s.currentActor(accessCtx)
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound, codes.PermissionDenied, codes.Unauthenticated:
			return settingsActor{}, nil, status.Error(codes.Unauthenticated, "账号已失效")
		default:
			return settingsActor{}, nil, status.Error(codes.Unavailable, "权限服务暂不可用")
		}
	}
	if actor.GetUser() == nil || actor.User.TenantId != tenant.FromTenant(ctx) {
		return settingsActor{}, nil, status.Error(codes.Unauthenticated, "身份无效")
	}

	return settingsActor{
		UserID:  actor.User.Id,
		DeptID:  actor.User.DeptId,
		Account: actor.User.Account,
		TraceID: trace.TraceIDFromContext(ctx),
	}, actor.GetPermissions(), nil
}

func (s *SystemServer) ensureManagedSettingAccess(ctx context.Context, requiredPermission string) (settingsActor, error) {
	actor, perms, err := s.resolveManagedSettingActor(ctx)
	if err != nil {
		return settingsActor{}, err
	}
	if !slices.Contains(perms, requiredPermission) {
		return settingsActor{}, status.Error(codes.PermissionDenied, "无设置操作权限")
	}
	return actor, nil
}

func toProtoSettingRecord(def settings.Definition, res settings.BoolResult) *settingsv1.SettingRecord {
	return &settingsv1.SettingRecord{
		Key:       def.Key,
		ValueType: def.Type,
		Source:    res.Source,
		Version:   res.Version,
		Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: res.Value},
		UpdatedAt: res.UpdatedAt,
		UpdatedBy: res.UpdatedBy,
	}
}
