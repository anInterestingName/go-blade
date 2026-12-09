// Package authv1 声明认证业务域的运行时受管配置定义与共享授权常量。
package authv1

import (
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
)

const (
	// SettingsNamespace 表示认证业务域在运行时配置中心占用的命名空间。
	SettingsNamespace = "auth"
	// KeyRegisterEnabled 控制当前租户是否开放访客自助注册。
	KeyRegisterEnabled = "auth.register.enabled"
	// KeyPasswordResetEnabled 控制当前租户是否开放访客自助找回密码。
	KeyPasswordResetEnabled = "auth.password_reset.enabled"
	// KeyRememberLoginEnabled 控制当前租户是否开放保持登录会话。
	KeyRememberLoginEnabled = "auth.login.remember_enabled"
	// PermissionSettingsView 允许当前租户管理员查看认证运行时设置。
	PermissionSettingsView = "auth:settings:view"
	// PermissionSettingsEdit 允许当前租户管理员修改认证运行时设置。
	PermissionSettingsEdit = "auth:settings:edit"
	// SettingsSecurityMenuPath 是 Saber 安全认证设置页面的菜单路径。
	SettingsSecurityMenuPath = "/settings/security"
	// SettingsFeaturesMenuPath 是 Saber 统一功能开关页面的菜单路径。
	SettingsFeaturesMenuPath = "/settings/features"
)

// RegisterEnabled 声明「允许访客自助注册」租户开关的完整元数据与默认行为。
// 缺省默认关闭（false），由管理端或 000033 迁移按租户显式开启。
var RegisterEnabled = authTenantSwitch(
	KeyRegisterEnabled,
	false,
	"允许访客自助注册",
	"控制当前租户登录页是否开放访客自助注册账号；关闭后新注册、账号查重与注册验证码请求将被拒绝。",
)

// PasswordResetEnabled 声明「允许自助找回密码」租户开关的完整元数据与默认行为。
// 缺省默认开启（true），实际可用性同时受租户邮件发信就绪状态约束。
var PasswordResetEnabled = authTenantSwitch(
	KeyPasswordResetEnabled,
	true,
	"允许自助找回密码",
	"控制当前租户登录页是否开放访客通过绑定邮箱自助找回密码；需同时确保租户邮件服务配置可用。",
)

// RememberLoginEnabled 声明「允许保持登录会话」租户开关的完整元数据与默认行为。
// 缺省默认开启（true），需与部署期 BrowserSessionEnabled 开关同时开启方可建立持久浏览器会话。
var RememberLoginEnabled = authTenantSwitch(
	KeyRememberLoginEnabled,
	true,
	"允许保持登录会话",
	"控制当前租户登录页是否允许勾选保持登录状态；关闭后仅限制新建持久会话，不影响已有会话刷新与登出。",
)

func authTenantSwitch(key string, defaultBool bool, name, description string) settingsv1.Definition {
	return settingsv1.Definition{
		Key:                   key,
		Namespace:             SettingsNamespace,
		Type:                  settingsv1.ValueType_VALUE_TYPE_BOOL,
		Scope:                 settingsv1.ScopeTenant,
		DefaultBool:           defaultBool,
		AllowServicePrincipal: true,
		AllowedReadModes: []settingsv1.ReadMode{
			settingsv1.ReadMode_READ_MODE_CACHED,
			settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
		},
		DefaultReadMode: settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
		ViewPermission:  PermissionSettingsView,
		EditPermission:  PermissionSettingsEdit,
		DisplayName:     name,
		Description:     description,
	}
}

// SettingsDefinitions 返回认证业务域全部已声明的运行时配置定义副本。
func SettingsDefinitions() []settingsv1.Definition {
	return []settingsv1.Definition{
		cloneAuthDefinition(RegisterEnabled),
		cloneAuthDefinition(PasswordResetEnabled),
		cloneAuthDefinition(RememberLoginEnabled),
	}
}

func cloneAuthDefinition(def settingsv1.Definition) settingsv1.Definition {
	cloned := def
	cloned.AllowedReadModes = append([]settingsv1.ReadMode(nil), def.AllowedReadModes...)
	return cloned
}
