// Package settingsv1 定义运行时配置契约与共享设置声明校验规则。
package settingsv1

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	// StoragePrefix 表示底层参数表中保留给运行时受管配置的键前缀。
	StoragePrefix = "settings."
	// MaxSettingKeyLength 限制业务配置键最大长度，确保加上 StoragePrefix 后不超过 blade_param.param_key 列宽。
	MaxSettingKeyLength = 80
)

// Scope 定义受管设置的作用域类型。
type Scope string

const (
	// ScopeTenant 表示配置值按当前已验证租户独立隔离生效。
	ScopeTenant Scope = "tenant"
)

var keyPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}(\.[a-z][a-z0-9_]{0,31})+$`)

// Definition 声明一项受管运行时配置的键、命名空间、类型、作用域、默认值、允许读模式及管理授权标识。
// 该声明同时被配置中心（System）与业务消费方（如 VPN）复用，作为单一事实来源。
type Definition struct {
	// Key 业务配置键（不含 StoragePrefix），格式为 `<namespace>.<sub...>`。
	Key string
	// Namespace 所属业务域命名空间，必须与 Key 首段完全一致。
	Namespace string
	// Type 配置值类型，当前支持 VALUE_TYPE_BOOL。
	Type ValueType
	// Scope 配置作用域，首期仅支持 ScopeTenant。
	Scope Scope
	// DefaultBool 当 Type 为 VALUE_TYPE_BOOL 且权威存储确认无显式记录时的默认值。
	DefaultBool bool
	// AllowServicePrincipal 允许持有该命名空间及租户授权的机器主体执行运行时读取。零值仅允许用户读取。
	AllowServicePrincipal bool
	// AllowedReadModes 该配置项允许调用方使用的具体读模式列表（缓存读取或权威读取）。
	AllowedReadModes []ReadMode
	// DefaultReadMode 调用方未显式指定读模式时采用的默认读模式。
	DefaultReadMode ReadMode
	// ViewPermission 管理端查看该配置所需的 RBAC 动作权限码。
	ViewPermission string
	// EditPermission 管理端修改该配置所需的 RBAC 动作权限码。
	EditPermission string
	// DisplayName 在管理界面与参数名称字段中展示的可读名称。
	DisplayName string
	// Description 在管理界面与参数备注字段中展示的配置说明。
	Description string
}

// ValidateKey 校验业务配置键是否满足命名空间与格式规范。
func ValidateKey(key string) error {
	if key == "" || len(key) > MaxSettingKeyLength || !keyPattern.MatchString(key) {
		return fmt.Errorf("设置键 %q 格式无效，必须为小写点分标识符且包含命名空间前缀", key)
	}
	return nil
}

// NamespaceOf 提取合法业务配置键首段作为所属命名空间；键不合法时返回空字符串。
func NamespaceOf(key string) string {
	if ValidateKey(key) != nil {
		return ""
	}
	ns, _, ok := strings.Cut(key, ".")
	if !ok {
		return ""
	}
	return ns
}

// IsReservedParamKey 判断传入参数键（含大小写及前后空白变体）是否落入受管配置保留前缀 `settings.`。
func IsReservedParamKey(raw string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), StoragePrefix)
}

// Validate 校验设置声明的所有元数据字段是否完整自洽。
func (d Definition) Validate() error {
	if err := ValidateKey(d.Key); err != nil {
		return err
	}
	if d.Namespace == "" || NamespaceOf(d.Key) != d.Namespace {
		return fmt.Errorf("设置 %q 的命名空间 %q 与键前缀不匹配", d.Key, d.Namespace)
	}
	if d.Type != ValueType_VALUE_TYPE_BOOL {
		return fmt.Errorf("设置 %q 使用了不支持的值类型 %v", d.Key, d.Type)
	}
	if d.Scope != ScopeTenant {
		return fmt.Errorf("设置 %q 使用了不支持的作用域 %q", d.Key, d.Scope)
	}
	if len(d.AllowedReadModes) == 0 {
		return fmt.Errorf("设置 %q 必须声明至少一种允许的读模式", d.Key)
	}
	seenModes := make(map[ReadMode]struct{}, len(d.AllowedReadModes))
	for _, mode := range d.AllowedReadModes {
		if mode != ReadMode_READ_MODE_CACHED && mode != ReadMode_READ_MODE_AUTHORITATIVE {
			return fmt.Errorf("设置 %q 包含无效读模式 %v", d.Key, mode)
		}
		if _, dup := seenModes[mode]; dup {
			return fmt.Errorf("设置 %q 包含重复读模式 %v", d.Key, mode)
		}
		seenModes[mode] = struct{}{}
	}
	if d.DefaultReadMode != ReadMode_READ_MODE_CACHED && d.DefaultReadMode != ReadMode_READ_MODE_AUTHORITATIVE {
		return fmt.Errorf("设置 %q 必须声明具体的默认读模式", d.Key)
	}
	if !d.AllowsReadMode(d.DefaultReadMode) {
		return fmt.Errorf("设置 %q 的默认读模式 %v 不在允许列表中", d.Key, d.DefaultReadMode)
	}
	if strings.TrimSpace(d.ViewPermission) == "" || strings.TrimSpace(d.EditPermission) == "" {
		return fmt.Errorf("设置 %q 必须声明查看与修改权限码", d.Key)
	}
	if strings.TrimSpace(d.DisplayName) == "" || utf8.RuneCountInString(d.DisplayName) > 100 {
		return fmt.Errorf("设置 %q 的展示名称无效", d.Key)
	}
	if utf8.RuneCountInString(d.Description) > 255 {
		return fmt.Errorf("设置 %q 的描述过长", d.Key)
	}
	return nil
}

// StorageKey 返回写入底层 blade_param 表时的完整保留键名（`settings.` + Key）。
func (d Definition) StorageKey() string {
	return StoragePrefix + d.Key
}

// AllowsReadMode 判断设置声明是否允许指定的具体读模式。
func (d Definition) AllowsReadMode(mode ReadMode) bool {
	if mode != ReadMode_READ_MODE_CACHED && mode != ReadMode_READ_MODE_AUTHORITATIVE {
		return false
	}
	return slices.Contains(d.AllowedReadModes, mode)
}

// ResolveReadMode 将未指定读模式解析为声明的默认读模式，并校验结果是否被允许。
func (d Definition) ResolveReadMode(mode ReadMode) (ReadMode, error) {
	if mode == ReadMode_READ_MODE_UNSPECIFIED {
		mode = d.DefaultReadMode
	}
	if !d.AllowsReadMode(mode) {
		return ReadMode_READ_MODE_UNSPECIFIED, errors.New("设置不允许所请求的读模式")
	}
	return mode, nil
}
