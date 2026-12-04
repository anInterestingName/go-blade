// Package settings 提供运行时受管配置的统一声明校验、类型化读取客户端与错误语义映射。
package settings

import (
	"fmt"
	"slices"
	"strings"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
)

const (
	// StoragePrefix 表示底层动态参数表中保留给受管运行时配置的键前缀。
	StoragePrefix = settingsv1.StoragePrefix
	// ScopeTenant 表示配置值按当前已验证租户隔离生效。
	ScopeTenant = settingsv1.ScopeTenant
	// TypeBool 表示布尔开关配置类型。
	TypeBool = settingsv1.ValueType_VALUE_TYPE_BOOL
	// ReadUnspecified 表示由设置声明采用默认读模式。
	ReadUnspecified = settingsv1.ReadMode_READ_MODE_UNSPECIFIED
	// ReadCached 表示允许使用共享缓存（短 TTL）的常规读取模式。
	ReadCached = settingsv1.ReadMode_READ_MODE_CACHED
	// ReadAuthoritative 表示绕过缓存直读权威数据源的读模式。
	ReadAuthoritative = settingsv1.ReadMode_READ_MODE_AUTHORITATIVE
	// SourceDefault 表示权威数据源无显式记录并应用定义默认值。
	SourceDefault = settingsv1.ValueSource_VALUE_SOURCE_DEFAULT
	// SourceExplicit 表示生效值来自租户显式持久化记录。
	SourceExplicit = settingsv1.ValueSource_VALUE_SOURCE_EXPLICIT
)

// Definition 是共享设置声明结构体类型别名，指向契约中心定义的单一事实结构。
type Definition = settingsv1.Definition

// ReadMode 表示配置读取模式。
type ReadMode = settingsv1.ReadMode

// ValueType 表示受管配置值类型。
type ValueType = settingsv1.ValueType

// ValueSource 表示生效配置值的来源。
type ValueSource = settingsv1.ValueSource

// Scope 表示设置作用域。
type Scope = settingsv1.Scope

// BoolResult 表示类型化读取或更新布尔设置后返回的有效结果及版本元数据。
type BoolResult struct {
	// Key 业务配置键名。
	Key string
	// Value 当前生效的布尔值。
	Value bool
	// Source 生效值来源（缺省默认或租户显式配置）。
	Source ValueSource
	// Version 当前乐观并发版本号（缺省为 0，显式保存后从 1 起递增）。
	Version int64
	// UpdatedAt 最近一次显式更新的 UTC RFC3339Nano 时间戳（缺省时为空）。
	UpdatedAt string
	// UpdatedBy 最近一次显式更新的操作者用户 ID（缺省时为 0）。
	UpdatedBy int64
}

// Registry 维护当前服务进程内已验证并登记的受管设置声明集合。
type Registry struct {
	defs  map[string]Definition
	order []string
}

// NewRegistry 校验并构造受管设置注册表；发现非法声明或重复配置键时返回明确错误。
func NewRegistry(defs ...Definition) (*Registry, error) {
	reg := &Registry{
		defs:  make(map[string]Definition, len(defs)),
		order: make([]string, 0, len(defs)),
	}
	for _, def := range defs {
		if err := def.Validate(); err != nil {
			return nil, newError("register", def.Key, ErrInvalidDefinition, err.Error(), err)
		}
		if _, exists := reg.defs[def.Key]; exists {
			return nil, newError("register", def.Key, ErrDuplicateKey, fmt.Sprintf("设置键 %q 重复注册", def.Key), nil)
		}
		clone := def
		clone.AllowedReadModes = slices.Clone(def.AllowedReadModes)
		reg.defs[def.Key] = clone
		reg.order = append(reg.order, def.Key)
	}
	return reg, nil
}

// Lookup 按业务配置键名查找已注册的设置声明。
func (r *Registry) Lookup(key string) (Definition, bool) {
	if r == nil || r.defs == nil {
		return Definition{}, false
	}
	def, ok := r.defs[key]
	if !ok {
		return Definition{}, false
	}
	def.AllowedReadModes = slices.Clone(def.AllowedReadModes)
	return def, true
}

// Definitions 按注册顺序返回全部受管设置声明的只读副本。
func (r *Registry) Definitions() []Definition {
	if r == nil || len(r.order) == 0 {
		return nil
	}
	out := make([]Definition, 0, len(r.order))
	for _, key := range r.order {
		def := r.defs[key]
		def.AllowedReadModes = slices.Clone(def.AllowedReadModes)
		out = append(out, def)
	}
	return out
}

// ValidateKey 校验业务配置键名是否符合小写点分命名空间格式要求。
func ValidateKey(key string) error {
	if err := settingsv1.ValidateKey(key); err != nil {
		return newError("validate_key", key, ErrInvalidDefinition, err.Error(), err)
	}
	return nil
}

// NamespaceOf 从合法配置键提取所属命名空间；键非法时返回空字符串。
func NamespaceOf(key string) string {
	return settingsv1.NamespaceOf(key)
}

// IsReservedParamKey 判断传入参数键（含大小写或前后空白变体）是否命中保留前缀 `settings.`。
func IsReservedParamKey(raw string) bool {
	return settingsv1.IsReservedParamKey(raw)
}

// ParseBoolStorageValue 严格解析存储层布尔值；仅接受精确的 `"true"` 或 `"false"`。
func ParseBoolStorageValue(raw string) (bool, error) {
	switch raw {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, newError("parse_bool", "", ErrInvalidData, fmt.Sprintf("无效的布尔配置存储值 %q", strings.TrimSpace(raw)), nil)
	}
}

// FormatBoolStorageValue 将布尔值格式化为规范的小写存储字符串。
func FormatBoolStorageValue(val bool) string {
	if val {
		return "true"
	}
	return "false"
}
