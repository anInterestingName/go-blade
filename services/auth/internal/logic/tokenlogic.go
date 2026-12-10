// Package logic 实现认证微服务的具体业务逻辑。
package logic

import (
	"context"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"

	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"gorm.io/gorm"
)

// TokenLogic Token 业务逻辑处理器。
type TokenLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

var (
	loginIPLimiter = ratelimit.NewLimiter(ratelimit.Config{Rate: 30, Window: time.Minute, KeyPrefix: "blade:auth:login:ip:"})
)

type loginIPKey struct{}

// WithLoginClientIP 记录 HTTP 入口取得的客户端地址。
func WithLoginClientIP(ctx context.Context, ip string) context.Context {
	return context.WithValue(ctx, loginIPKey{}, ip)
}

func loginClientIP(ctx context.Context) string {
	ip, _ := ctx.Value(loginIPKey{}).(string)
	if net.ParseIP(ip) != nil {
		return ip
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if values := md.Get("blade-login-ip"); len(values) == 1 && net.ParseIP(values[0]) != nil {
			return values[0]
		}
	}
	if caller, ok := peer.FromContext(ctx); ok && caller.Addr != nil {
		host, _, err := net.SplitHostPort(caller.Addr.String())
		if err == nil && net.ParseIP(host) != nil {
			return host
		}
	}
	return ""
}

func (l *TokenLogic) getLoginProtector() *LoginProtector {
	var svcCtx *svc.ServiceContext
	if l != nil {
		svcCtx = l.svcCtx
	}
	return NewLoginProtectorWithPolicy(func(ctx context.Context, tenantID string) LoginSecurityPolicy {
		policy := readRuntimeAuthSecurityPolicy(ctx, svcCtx, tenantID, settings.ReadCached)
		return LoginSecurityPolicy{
			MaxAttempts:  policy.MaxLoginAttempts,
			LockDuration: policy.LockDuration,
		}
	}, svcCtx.LoginFailureStore())
}

// GetLoginProtector 获取当前认证服务生效的 LoginProtector 实例。
func (l *TokenLogic) GetLoginProtector() *LoginProtector {
	return l.getLoginProtector()
}

// NewTokenLogic 构造 TokenLogic 实例。
func NewTokenLogic(ctx context.Context, svcCtx *svc.ServiceContext) *TokenLogic {
	return &TokenLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

// Token 校验当前策略要求的登录凭据并签发双 Token。
func (l *TokenLogic) Token(req *types.TokenReq) (*jwt.TokenResult, error) {
	if req == nil {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "请求参数不能为空", "Request parameters are required")
	}
	req.Normalize()

	payload, _, err := l.VerifyCredentials(req)
	if err != nil {
		return nil, err
	}

	tokenResult, err := l.svcCtx.JWTHandler.GenerateTokenCtx(l.ctx, *payload)
	if err != nil {
		logger.Component("auth.token").Error(l.ctx, "generate token failed",
			logger.Event("auth.token.generate.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("生成令牌失败")
	}

	return tokenResult, nil
}

// VerifyCredentials 按当前策略验证租户账号状态与登录凭据。
func (l *TokenLogic) VerifyCredentials(req *types.TokenReq) (*jwt.TokenPayload, *model.User, error) {
	if req == nil {
		return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "请求参数不能为空", "Request parameters are required")
	}
	req.Normalize()

	if l.svcCtx.Config.Auth.PasswordEmailRequired {
		ctx := l.ctx
		if req.TenantID != "" {
			ctx = tenant.WithTenant(ctx, req.TenantID)
		}
		return NewEmailLogic(l.svcCtx).verifyLogin(ctx, req, "")
	}
	if l.svcCtx.Config.Auth.UsesEmailAccount() {
		return l.verifyEmailAccount(req)
	}

	// 1. 验证码防重放校验
	captchaKey := strings.TrimSpace(req.CaptchaKey)
	captchaCode := strings.TrimSpace(req.CaptchaCode)
	if captchaKey == "" || captchaCode == "" {
		return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.CaptchaError, "请输入验证码", "Enter the CAPTCHA code")
	}

	pass, err := pkgcaptcha.VerifyCaptcha(l.ctx, captchaKey, captchaCode, true)
	if err != nil {
		logger.Component("auth.token").Error(l.ctx, "verify captcha failed",
			logger.Event("auth.token.captcha.failed"),
			logger.Err(err),
		)
		return nil, nil, xerr.NewErrMsg("验证码服务异常")
	}
	if !pass {
		return nil, nil, xerr.NewCode(xerr.CaptchaError)
	}

	// 2. 账号与密码基本非空校验
	account := strings.TrimSpace(req.Account)
	password := strings.TrimSpace(req.Password)
	if account == "" || password == "" {
		return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "账号或密码不能为空", "Account and password are required")
	}

	// 3. 租户识别（优先请求体，次选 context，默认 "000000"）
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = tenant.FromTenant(l.ctx)
	}

	// 3b. 防暴力破解前置锁定检查（单次登录复用同一策略快照，避免重复 RPC）
	protector := l.getLoginProtector()
	policy := protector.resolvePolicy(l.ctx, tenantID)
	if protector.isLockedWithPolicy(l.ctx, tenantID, account, policy) {
		return nil, nil, xerr.NewCodeError(xerr.AccountLocked, protector.formatLockMessageWithPolicy(l.ctx, policy))
	}

	// 4. 数据库真实用户凭据与状态校验（严禁任何假账号兜底）
	if l.svcCtx.DB == nil {
		logger.Component("auth.token").Error(l.ctx, "auth database not initialized",
			logger.Event("auth.token.db.uninitialized"),
		)
		return nil, nil, xerr.NewErrMsg("认证数据源未就绪")
	}

	dbCtx := tenant.WithTenant(l.ctx, tenantID)
	var user model.User
	err = l.svcCtx.DB.WithContext(dbCtx).Where("account = ? AND is_deleted = 0", account).First(&user).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.UserNotFound, "用户不存在或已被禁用", "The user does not exist or has been disabled")
		}
		logger.Component("auth.token").Error(dbCtx, "query user failed",
			logger.Event("auth.token.user_query.failed"),
			logger.Err(err),
		)
		return nil, nil, xerr.NewErrMsg("查询用户信息异常")
	}

	// 检查账号状态（1: 正常, 2: 冻结）
	if user.Status != 1 {
		return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.Forbidden, "当前账号已被冻结，请联系管理员", "Your account is frozen. Contact your administrator.")
	}

	// 比对 bcrypt 哈希密码（失败时累计连续错误次数，达阈值自动锁定；成功时清除失败记录）
	if !user.CheckPassword(password) {
		if _, locked := protector.recordFailureWithPolicy(l.ctx, tenantID, account, policy); locked {
			return nil, nil, xerr.NewCodeError(xerr.AccountLocked, protector.formatLockMessageWithPolicy(l.ctx, policy))
		}
		return nil, nil, xerr.NewCode(xerr.PasswordError)
	}
	protector.ClearFailures(l.ctx, tenantID, account)

	// 5. 仅从真实角色记录解析角色别名，账号名称不参与管理员授权。
	roleName, err := l.resolveRoleName(dbCtx, user)
	if err != nil {
		return nil, nil, err
	}

	payload := &jwt.TokenPayload{
		TenantID: user.TenantID,
		UserID:   user.ID.Int64(),
		DeptID:   user.DeptID.Int64(),
		RoleID:   user.RoleID,
		RoleName: roleName,
		Account:  user.Account,
		UserName: user.Name,
		NickName: user.RealName,
	}

	return payload, &user, nil
}

func (l *TokenLogic) verifyEmailAccount(req *types.TokenReq) (*jwt.TokenPayload, *model.User, error) {
	if ip := loginClientIP(l.ctx); ip != "" {
		allowed, err := loginIPLimiter.Allow(l.ctx, ip)
		if err != nil || !allowed {
			return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.TooManyRequests, "登录请求过于频繁，请稍后重试", "Too many sign-in attempts. Please try again later.")
		}
	}
	account, err := normalizeEmail(req.Account)
	if err != nil || req.Password == "" {
		return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "请输入有效邮箱和密码", "Enter a valid email address and password")
	}
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = tenant.FromTenant(l.ctx)
	}
	protector := l.getLoginProtector()
	policy := protector.resolvePolicy(l.ctx, tenantID)
	if protector.isLockedWithPolicy(l.ctx, tenantID, account, policy) {
		return nil, nil, xerr.NewCodeError(xerr.AccountLocked, protector.formatLockMessageWithPolicy(l.ctx, policy))
	}
	if l.svcCtx.DB == nil {
		return nil, nil, xerr.NewErrMsg("认证数据源未就绪")
	}
	ctx := tenant.WithTenant(l.ctx, tenantID)
	var user model.User
	err = l.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND account = ? AND email = ? AND is_deleted = 0", tenantID, account, account).First(&user).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		logger.Component("auth.token").Error(ctx, "query email account failed",
			logger.Event("auth.token.email_user_query.failed"),
			logger.Err(err),
		)
		return nil, nil, xerr.NewErrMsg("查询用户信息异常")
	}
	if err != nil || user.Status != 1 || user.Account != account || user.Email != account {
		return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.PasswordError, "账号或密码错误", "Incorrect account or password")
	}
	if !user.CheckPassword(req.Password) {
		if _, locked := protector.recordFailureWithPolicy(l.ctx, tenantID, account, policy); locked {
			return nil, nil, xerr.NewCodeError(xerr.AccountLocked, protector.formatLockMessageWithPolicy(l.ctx, policy))
		}
		return nil, nil, xerr.NewLocalizedCodeError(l.ctx, xerr.PasswordError, "账号或密码错误", "Incorrect account or password")
	}
	protector.ClearFailures(l.ctx, tenantID, account)
	roles, err := l.resolveRoleName(ctx, user)
	if err != nil {
		return nil, nil, err
	}
	return &jwt.TokenPayload{TenantID: user.TenantID, UserID: user.ID.Int64(), DeptID: user.DeptID.Int64(), RoleID: user.RoleID, RoleName: roles, Account: user.Account, UserName: user.Name, NickName: user.RealName}, &user, nil
}

type authTableCacheKey struct {
	pool  any
	table string
}

var (
	authTableCacheMu sync.RWMutex
	authTableCache   = make(map[authTableCacheKey]struct{})
)

func authDBCacheKey(db *gorm.DB) any {
	if db.Config != nil && db.Config.ConnPool != nil && reflect.TypeOf(db.Config.ConnPool).Comparable() {
		return db.Config.ConnPool
	}
	return db
}

// authHasTable 按数据库连接池/实例缓存表存在性（仅缓存 exists==true，避免污染多 DB 单测与先建服务后建表场景）。
func authHasTable(db *gorm.DB, dst any, table string) bool {
	if db == nil {
		return false
	}
	m := db.Migrator()
	if m == nil {
		return false
	}
	key := authTableCacheKey{pool: authDBCacheKey(db), table: table}
	authTableCacheMu.RLock()
	_, hit := authTableCache[key]
	authTableCacheMu.RUnlock()
	if hit {
		return true
	}
	if !m.HasTable(dst) {
		return false
	}
	authTableCacheMu.Lock()
	if len(authTableCache) >= 4096 {
		clear(authTableCache)
	}
	authTableCache[key] = struct{}{}
	authTableCacheMu.Unlock()
	return true
}

func (l *TokenLogic) resolveRoleName(ctx context.Context, user model.User) (string, error) {
	roleIDs := parseRoleIDs(user.RoleID)
	if len(roleIDs) > 0 && authHasTable(l.svcCtx.DB, &model.Role{}, "blade_role") {
		var roles []model.Role
		if err := l.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", roleIDs).Order("sort asc, id asc").Find(&roles).Error; err != nil {
			return "", xerr.NewErrMsg("查询用户角色异常")
		}
		if len(roles) > 0 {
			aliases := make([]string, 0, len(roles))
			for _, r := range roles {
				if alias := strings.TrimSpace(r.RoleAlias); alias != "" {
					aliases = append(aliases, alias)
				}
			}
			if len(aliases) > 0 {
				return strings.Join(aliases, ","), nil
			}
		}
	}
	return "user", nil
}

func parseRoleIDs(raw string) []int64 {
	ids, _ := snowflake.ParseIDList(raw, snowflake.WithSkipInvalid())
	return snowflake.IDsToInt64(ids)
}

// IssueForUser 在邮箱凭证消费后重新加载当前账号状态、角色与锁定规则并签发同一双Token。
func (l *TokenLogic) IssueForUser(ctx context.Context, userID int64) (*jwt.TokenResult, error) {
	var user model.User
	if err := l.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1", tenant.FromTenant(ctx), userID).First(&user).Error; err != nil {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.Forbidden, "账号不可用", "This account is unavailable")
	}
	if l.getLoginProtector().IsLocked(ctx, user.TenantID, user.Account) {
		return nil, xerr.NewLocalizedCodeError(ctx, xerr.AccountLocked, "账号暂时锁定", "This account is temporarily locked")
	}
	roles, err := l.resolveRoleName(ctx, user)
	if err != nil {
		return nil, err
	}
	l.getLoginProtector().ClearFailures(ctx, user.TenantID, user.Account)
	return l.svcCtx.JWTHandler.GenerateTokenCtx(ctx, jwt.TokenPayload{TenantID: user.TenantID, UserID: user.ID.Int64(), DeptID: user.DeptID.Int64(), RoleID: user.RoleID, RoleName: roles, Account: user.Account, UserName: user.Name, NickName: user.RealName})
}
