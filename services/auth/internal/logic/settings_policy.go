// Package logic 实现认证微服务的运行时开关与租户安全策略读取。
package logic

import (
	"context"
	"strings"
	"time"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	authmail "github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	runtimeSettingsRPCTimeout = 2 * time.Second

	// AuthSecurityMaxLoginAttemptsMin 定义连续登录失败锁定次数的硬下限（严禁归零关闭防爆破）。
	AuthSecurityMaxLoginAttemptsMin = 3
	// AuthSecurityMaxLoginAttemptsMax 定义连续登录失败锁定次数的硬上限。
	AuthSecurityMaxLoginAttemptsMax = 20
	// AuthSecurityMaxLoginAttemptsDefault 定义配置不可用或未落库时的默认最大失败次数。
	AuthSecurityMaxLoginAttemptsDefault = DefaultMaxLoginAttempts

	// AuthSecurityLockDurationMinutesMin 定义临时锁定时长的硬下限（分钟）。
	AuthSecurityLockDurationMinutesMin = 5
	// AuthSecurityLockDurationMinutesMax 定义临时锁定时长的硬上限（分钟）。
	AuthSecurityLockDurationMinutesMax = 120
	// AuthSecurityLockDurationMinutesDefault 定义配置不可用或未落库时的默认锁定时长（分钟）。
	AuthSecurityLockDurationMinutesDefault = 15

	// AuthSecurityPasswordMinLengthMin 定义注册与重置密码最小长度的硬下限。
	AuthSecurityPasswordMinLengthMin = 8
	// AuthSecurityPasswordMinLengthMax 定义注册与重置密码最小长度的硬上限。
	AuthSecurityPasswordMinLengthMax = 32
	// AuthSecurityPasswordMinLengthDefault 定义配置不可用或未落库时的默认最小密码长度。
	AuthSecurityPasswordMinLengthDefault = DefaultRegisterPasswordMinLen
)

type runtimeAuthSecurityPolicy struct {
	MaxLoginAttempts  int
	LockDuration      time.Duration
	PasswordMinLength int
}

func defaultRuntimeAuthSecurityPolicy() runtimeAuthSecurityPolicy {
	return runtimeAuthSecurityPolicy{
		MaxLoginAttempts:  AuthSecurityMaxLoginAttemptsDefault,
		LockDuration:      time.Duration(AuthSecurityLockDurationMinutesDefault) * time.Minute,
		PasswordMinLength: AuthSecurityPasswordMinLengthDefault,
	}
}

func clampSecurityInt(val, minVal, maxVal, fallback int) int {
	if val <= 0 {
		return fallback
	}
	if val < minVal {
		return minVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

func machineSettingsContext(ctx context.Context, rawTenantID string) (context.Context, context.CancelFunc, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tid := strings.TrimSpace(rawTenantID)
	if tid == "" {
		tid = tenant.FromTenant(ctx)
	}
	if tid == "" {
		tid = tenant.DefaultTenantID
	}
	if !tenant.IsValidTenantID(tid) {
		return nil, nil, "", status.Error(codes.InvalidArgument, "租户标识无效")
	}
	rpcCtx, cancel := context.WithTimeout(authmail.MachineRPCContext(ctx, tid), runtimeSettingsRPCTimeout)
	return rpcCtx, cancel, tid, nil
}

func resolveSettingsClient(svcCtx *svc.ServiceContext) *settings.Client {
	if svcCtx == nil {
		return nil
	}
	if svcCtx.SettingsClient != nil {
		return svcCtx.SettingsClient
	}
	if svcCtx.SettingsRPC != nil {
		return settings.NewClient(svcCtx.SettingsRPC, settings.ClientConfig{})
	}
	return nil
}

// readRuntimeAuthSwitch 使用机器身份与显式租户读取指定认证布尔开关；客户端未就绪或上游异常一律返回错误（由调用方 fail-closed）。
func readRuntimeAuthSwitch(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	tenantID string,
	def settings.Definition,
	mode settings.ReadMode,
) (bool, error) {
	client := resolveSettingsClient(svcCtx)
	if client == nil {
		return false, status.Error(codes.Unavailable, "运行时设置服务未就绪")
	}
	rpcCtx, cancel, _, err := machineSettingsContext(ctx, tenantID)
	if err != nil {
		return false, err
	}
	defer cancel()

	res, err := client.GetServiceBool(rpcCtx, def, mode)
	if err != nil {
		logger.Component("auth.settings").Warn(rpcCtx, "read runtime auth switch failed",
			logger.Event("auth.settings.switch.read_failed"),
			logger.String("setting_key", def.Key),
			logger.String("read_mode", mode.String()),
			logger.Err(err),
		)
		return false, err
	}
	return res.Value, nil
}

// readRuntimeAuthSecurityPolicyStrict 使用机器身份与显式租户读取租户防爆破与密码长度策略。
// 返回值始终经 [3,20] / [5,120]min / [8,32] 双重夹紧；客户端未就绪或上游异常一律返回错误（供写路径 fail-closed）。
func readRuntimeAuthSecurityPolicyStrict(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	tenantID string,
	mode settings.ReadMode,
) (runtimeAuthSecurityPolicy, error) {
	if svcCtx == nil || svcCtx.SettingsRPC == nil {
		return runtimeAuthSecurityPolicy{}, status.Error(codes.Unavailable, "运行时设置服务未就绪")
	}
	rpcCtx, cancel, _, err := machineSettingsContext(ctx, tenantID)
	if err != nil {
		return runtimeAuthSecurityPolicy{}, err
	}
	defer cancel()

	if mode == settings.ReadUnspecified {
		mode = settings.ReadCached
	}
	resp, err := svcCtx.SettingsRPC.GetRuntimeAuthSecurityPolicy(rpcCtx, &settingsv1.GetRuntimeAuthSecurityPolicyRequest{
		ReadMode: mode,
	})
	if err != nil || resp == nil {
		if err == nil {
			err = status.Error(codes.Unavailable, "安全策略响应为空")
		}
		logger.Component("auth.settings").Warn(rpcCtx, "read runtime auth security policy failed",
			logger.Event("auth.settings.security_policy.read_failed"),
			logger.String("read_mode", mode.String()),
			logger.Err(err),
		)
		return runtimeAuthSecurityPolicy{}, err
	}
	return runtimeAuthSecurityPolicy{
		MaxLoginAttempts:  clampSecurityInt(int(resp.GetMaxLoginAttempts()), AuthSecurityMaxLoginAttemptsMin, AuthSecurityMaxLoginAttemptsMax, AuthSecurityMaxLoginAttemptsDefault),
		LockDuration:      time.Duration(clampSecurityInt(int(resp.GetLockDurationMinutes()), AuthSecurityLockDurationMinutesMin, AuthSecurityLockDurationMinutesMax, AuthSecurityLockDurationMinutesDefault)) * time.Minute,
		PasswordMinLength: clampSecurityInt(int(resp.GetPasswordMinLength()), AuthSecurityPasswordMinLengthMin, AuthSecurityPasswordMinLengthMax, AuthSecurityPasswordMinLengthDefault),
	}, nil
}

// readRuntimeAuthSecurityPolicy 使用机器身份与显式租户读取租户防爆破与密码长度策略。
// 返回值始终经 [3,20] / [5,120]min / [8,32] 双重夹紧；客户端未就绪或上游异常时保守回退安全默认值 (5, 15min, 8)。
func readRuntimeAuthSecurityPolicy(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	tenantID string,
	mode settings.ReadMode,
) runtimeAuthSecurityPolicy {
	policy, err := readRuntimeAuthSecurityPolicyStrict(ctx, svcCtx, tenantID, mode)
	if err != nil {
		return defaultRuntimeAuthSecurityPolicy()
	}
	return policy
}
