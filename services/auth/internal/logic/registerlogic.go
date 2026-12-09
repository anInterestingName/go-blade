// Package logic 实现受控自助注册配置查询与访客账号注册业务逻辑。
package logic

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/lock"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	// DefaultRegisterAccountMinLen 注册账号最小长度。
	DefaultRegisterAccountMinLen = 4
	// DefaultRegisterAccountMaxLen 注册账号最大长度。
	DefaultRegisterAccountMaxLen = 32
	// DefaultRegisterPasswordMinLen 注册密码最小长度。
	DefaultRegisterPasswordMinLen = 8
	// DefaultRegisterPasswordMaxLen 注册密码最大长度。
	DefaultRegisterPasswordMaxLen = 64
)

var registerAccountPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// RegisterLogic 受控注册业务逻辑处理器。
type RegisterLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// NewRegisterLogic 构造 RegisterLogic 实例。
func NewRegisterLogic(ctx context.Context, svcCtx *svc.ServiceContext) *RegisterLogic {
	return &RegisterLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

// GetRegisterConfig 查询指定租户的受控自助注册配置（任何异常或未配置均默认关闭，严禁误开启）。
func (l *RegisterLogic) GetRegisterConfig(rawTenantID string) (*types.RegisterConfigResp, error) {
	tenantID := strings.TrimSpace(rawTenantID)
	if tenantID == "" {
		tenantID = tenant.FromTenant(l.ctx)
	}
	if tenantID == "" {
		tenantID = tenant.DefaultTenantID
	}

	resp := &types.RegisterConfigResp{
		Enabled:           false,
		DefaultTenantID:   tenantID,
		CaptchaEnabled:    true,
		AccountMinLength:  DefaultRegisterAccountMinLen,
		AccountMaxLength:  DefaultRegisterAccountMaxLen,
		PasswordMinLength: DefaultRegisterPasswordMinLen,
		PasswordMaxLength: DefaultRegisterPasswordMaxLen,
	}

	if l.svcCtx == nil || l.svcCtx.DB == nil {
		return resp, nil
	}

	// 1. 校验租户是否真实存在且处于正常状态
	if !l.isTenantActive(l.ctx, tenantID) {
		return resp, nil
	}

	// 2. 通过 System 受管设置中心读取 auth.register.enabled（ReadCached）；上游未就绪或异常严格 fail-closed 返回 false。
	if enabled, err := readRuntimeAuthSwitch(l.ctx, l.svcCtx, tenantID, authv1.RegisterEnabled, settings.ReadCached); err == nil {
		resp.Enabled = enabled
	}
	// 3. 同步填充当前租户生效的密码最小长度（ReadCached，异常时回落安全默认值 8）。
	policy := readRuntimeAuthSecurityPolicy(l.ctx, l.svcCtx, tenantID, settings.ReadCached)
	resp.PasswordMinLength = policy.PasswordMinLength
	return resp, nil
}

func (l *RegisterLogic) ensureRegistrationEnabled(ctx context.Context, rawTenantID string) (string, error) {
	tenantID := strings.TrimSpace(rawTenantID)
	if tenantID == "" {
		tenantID = tenant.FromTenant(ctx)
	}
	if tenantID == "" {
		tenantID = tenant.DefaultTenantID
	}
	if len(tenantID) > 12 {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.RequestParamError, "租户ID长度不能超过12位", "Tenant ID must be at most 12 characters long")
	}
	if l.svcCtx == nil || l.svcCtx.DB == nil {
		return "", status.Error(codes.Unavailable, "认证数据源未就绪")
	}
	if !l.isTenantActive(ctx, tenantID) {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.AuthRegisterDisabled, "当前租户未开放自助注册", "Self-service registration is currently disabled for this tenant")
	}
	enabled, err := readRuntimeAuthSwitch(ctx, l.svcCtx, tenantID, authv1.RegisterEnabled, settings.ReadAuthoritative)
	if err != nil {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.ServiceUnavailable, "注册配置服务暂不可用，请稍后重试", "Registration settings service is temporarily unavailable. Please try again later.")
	}
	if !enabled {
		return "", xerr.NewLocalizedCodeError(ctx, xerr.AuthRegisterDisabled, "当前租户未开放自助注册", "Self-service registration is currently disabled for this tenant")
	}
	return tenantID, nil
}

// Register 执行受控访客自助注册：强制单次消费验证码、校验租户可注册性、密码强度与账号唯一性，仅授予最低默认普通角色。
func (l *RegisterLogic) Register(req *types.RegisterReq) (*types.RegisterResp, error) {
	if req == nil {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "请求参数不能为空", "Request parameters are required")
	}
	req.Normalize()

	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = tenant.FromTenant(l.ctx)
	}
	if tenantID == "" {
		tenantID = tenant.DefaultTenantID
	}
	if len(tenantID) > 12 {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "租户ID长度不能超过12位", "Tenant ID must be at most 12 characters long")
	}

	// 1. 先单次消费校验图形验证码（防暴力枚举租户或重放）
	captchaKey := strings.TrimSpace(req.CaptchaKey)
	captchaCode := strings.TrimSpace(req.CaptchaCode)
	if req.Transaction == "" && (captchaKey == "" || captchaCode == "") {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.CaptchaError, "请输入验证码", "Enter the CAPTCHA code")
	}
	pass, err := true, error(nil)
	if req.Transaction == "" {
		pass, err = pkgcaptcha.VerifyCaptcha(l.ctx, captchaKey, captchaCode, true)
	}
	if err != nil {
		logger.Component("auth.register").Error(l.ctx, "verify captcha on register failed",
			logger.Event("auth.register.captcha.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("验证码服务异常")
	}
	if !pass {
		return nil, xerr.NewCode(xerr.CaptchaError)
	}

	if l.svcCtx == nil || l.svcCtx.DB == nil {
		return nil, xerr.NewErrMsg("认证数据源未就绪")
	}

	// 2. 权威校验当前租户是否开放自助注册（ReadAuthoritative，不可用严格 fail-closed）
	tenantID, err = l.ensureRegistrationEnabled(l.ctx, tenantID)
	if err != nil {
		return nil, err
	}
	emailLogic := NewEmailLogic(l.svcCtx)
	if err := emailLogic.emailReady(tenant.WithTenant(l.ctx, tenantID)); err != nil {
		return nil, err
	}
	email, err := normalizeEmail(req.Email)
	if err != nil {
		return nil, err
	}
	if len(req.Transaction) != 64 || len(req.EmailCode) != 6 {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "请先获取并填写邮箱验证码", "Request and enter the email verification code first")
	}

	// 3. 邮箱账号由已验证的邮箱派生，再校验昵称与密码强度。
	account, err := l.registrationIdentity(req.Account, email)
	if err != nil {
		return nil, err
	}

	name := strings.TrimSpace(req.Name)
	if len([]rune(name)) > 20 {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "昵称长度不能超过20个字符", "Display name must be at most 20 characters long")
	}
	if name == "" {
		name = account
		if l.svcCtx.Config.Auth.UsesEmailAccount() {
			name, _, _ = strings.Cut(email, "@")
		}
		if len([]rune(name)) > 20 {
			name = string([]rune(name)[:20])
		}
	}

	password := req.Password
	confirmPassword := req.ConfirmPassword
	if password == "" || confirmPassword == "" {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "密码与确认密码不能为空", "Enter the password and confirm it")
	}
	if password != confirmPassword {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.RequestParamError, "两次输入的密码不一致", "The passwords do not match")
	}
	policy, err := readRuntimeAuthSecurityPolicyStrict(l.ctx, l.svcCtx, tenantID, settings.ReadAuthoritative)
	if err != nil {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.ServiceUnavailable, "安全策略配置服务暂不可用，请稍后重试", "Security policy service is temporarily unavailable. Please try again later.")
	}
	minPwdLen := policy.PasswordMinLength
	if !isValidRegisterPassword(password, account, minPwdLen, DefaultRegisterPasswordMaxLen) {
		return nil, xerr.NewCodeError(
			xerr.RequestParamError,
			fmt.Sprintf(i18n.Text(l.ctx, "密码需为 %d-%d 位，且同时包含字母和数字，不能与账号相同", "Use %d–%d characters with letters and digits. Choose a password different from your account name."), minPwdLen, DefaultRegisterPasswordMaxLen),
		)
	}

	// 4. 同一个邮箱的注册在各租户间共享互斥锁，由数据库约束最终兜底。
	lockKey := "blade:auth:register:" + emailLogic.emailHash(tenantID, strings.ToLower(account))
	if l.svcCtx.Config.Auth.UsesEmailAccount() {
		lockKey = "blade:auth:register:" + emailLogic.emailHash(email)
	}
	locker, lockErr := lock.Acquire(l.ctx, lockKey, 5*time.Second)
	if lockErr != nil {
		return nil, xerr.NewLocalizedCodeError(l.ctx, xerr.DataAlreadyExist, "该账号正在注册中，请勿重复提交", "Registration is already in progress for this account")
	}
	defer func() {
		_ = locker.Unlock(l.ctx)
	}()

	dbCtx := tenant.WithTenant(l.ctx, tenantID)

	// 6. 解析当前租户最低默认角色（严禁分配 administrator / admin）
	roleIDStr, err := l.resolveDefaultUserRoleID(dbCtx)
	if err != nil {
		return nil, err
	}

	hashedPwd, err := model.HashPassword(password)
	if err != nil {
		logger.Component("auth.register").Error(l.ctx, "hash password on register failed",
			logger.Event("auth.register.hash_password.failed"),
			logger.Err(err),
		)
		return nil, xerr.NewErrMsg("密码加密处理失败")
	}

	newUser := model.User{
		ID:       snowflake.NextID(),
		TenantID: tenantID,
		Account:  account,
		Password: hashedPwd,
		Name:     name,
		RealName: name,
		DeptID:   0,
		RoleID:   roleIDStr,
		Status:   1,
		Email:    email,
	}
	if err := l.createVerifiedRegistration(dbCtx, &newUser, email, req.EmailCode, req.Transaction); err != nil {
		return nil, err
	}
	return &types.RegisterResp{
		TenantID:   tenantID,
		Account:    account,
		NextAction: "LOGIN",
	}, nil
}

func (l *RegisterLogic) isTenantActive(ctx context.Context, tenantID string) bool {
	if l.svcCtx == nil || l.svcCtx.DB == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !l.svcCtx.DB.Migrator().HasTable(&model.Tenant{}) {
		return tenantID == tenant.DefaultTenantID
	}
	var t model.Tenant
	err := l.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND is_deleted = 0", tenantID).
		First(&t).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) && tenantID == tenant.DefaultTenantID {
			var total int64
			if cErr := l.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Count(&total).Error; cErr == nil && total == 0 {
				return true
			}
		}
		return false
	}
	return t.Status == 1
}

func (l *RegisterLogic) resolveDefaultUserRoleID(dbCtx context.Context) (string, error) {
	if l.svcCtx == nil || l.svcCtx.DB == nil || !l.svcCtx.DB.Migrator().HasTable(&model.Role{}) {
		return "", xerr.NewLocalizedCodeError(l.ctx, xerr.Forbidden, "当前租户未配置默认注册角色，暂不允许自助注册", "Self-registration is unavailable because no default user role is configured")
	}
	var roles []model.Role
	if err := l.svcCtx.DB.WithContext(dbCtx).
		Where("is_deleted = 0 AND status = 1").
		Order("sort asc, id asc").
		Find(&roles).Error; err != nil {
		logger.Component("auth.register").Error(dbCtx, "query tenant roles for register failed",
			logger.Event("auth.register.role_query.failed"),
			logger.Err(err),
		)
		return "", xerr.NewErrMsg("查询默认角色失败")
	}
	// 仅允许绑定启用状态且 role_alias = 'user' 的普通角色，禁止回落其他高权或自定义角色。
	for _, r := range roles {
		if strings.EqualFold(strings.TrimSpace(r.RoleAlias), "user") {
			return strconv.FormatInt(r.ID.Int64(), 10), nil
		}
	}
	return "", xerr.NewLocalizedCodeError(l.ctx, xerr.Forbidden, "当前租户未配置默认注册角色，暂不允许自助注册", "Self-registration is unavailable because no default user role is configured")
}

func isValidRegisterPassword(password, account string, minLen, maxLen int) bool {
	if len(password) < minLen || len(password) > maxLen {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(password), strings.TrimSpace(account)) {
		return false
	}
	hasLetter := false
	hasDigit := false
	for _, r := range password {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
			hasLetter = true
		} else if r >= '0' && r <= '9' {
			hasDigit = true
		}
	}
	return hasLetter && hasDigit
}
