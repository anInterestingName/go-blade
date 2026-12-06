package snowflake

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrInvalidID 表示雪花 ID 字符串不符合规范正整数格式（空串、前导零、非正数、空白或溢出）。
var ErrInvalidID = errors.New("invalid snowflake id")

// ParseStrictID 严格解析规范十进制正雪花 ID，拒绝空串、空白、正负号、前导零、非正数与 int64 溢出。
func ParseStrictID(raw string) (ID, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
		return 0, fmt.Errorf("%w: %q", ErrInvalidID, raw)
	}
	return ID(n), nil
}

type idListConfig struct {
	dedup       bool
	skipEmpty   bool
	skipInvalid bool
}

// IDListOption 定义 ParseIDList 的解析选项。
type IDListOption func(*idListConfig)

// WithDedup 开启去重，按首次出现顺序保留唯一雪花 ID。
func WithDedup() IDListOption {
	return func(c *idListConfig) {
		c.dedup = true
	}
}

// WithSkipEmpty 跳过非空列表中的空白分段（如 "1,,2" 或首尾逗号）；整体为空白串时始终返回空切片。
func WithSkipEmpty() IDListOption {
	return func(c *idListConfig) {
		c.skipEmpty = true
	}
}

// WithSkipInvalid 忽略非空列表中的空白或非法 ID 分段，仅适用于历史兼容字段（如角色 ID 列表）的容错提取。
func WithSkipInvalid() IDListOption {
	return func(c *idListConfig) {
		c.skipInvalid = true
		c.skipEmpty = true
	}
}

// ParseIDList 解析逗号分隔的雪花 ID 列表字符串，自动对每个分段执行首尾空白裁剪与 ParseStrictID 严格校验。
// 当输入整体为空串或仅含空白时返回 (nil, nil)；非空输入遇到空白或非法项时默认报错，可通过选项控制跳过或去重。
func ParseIDList(raw string, opts ...IDListOption) ([]ID, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var cfg idListConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	parts := strings.Split(raw, ",")
	out := make([]ID, 0, len(parts))
	var seen map[ID]struct{}
	if cfg.dedup {
		seen = make(map[ID]struct{}, len(parts))
	}

	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			if cfg.skipEmpty {
				continue
			}
			return nil, fmt.Errorf("%w: empty item in id list", ErrInvalidID)
		}
		id, err := ParseStrictID(trimmed)
		if err != nil {
			if cfg.skipInvalid {
				continue
			}
			return nil, err
		}
		if cfg.dedup {
			if _, exists := seen[id]; exists {
				continue
			}
			seen[id] = struct{}{}
		}
		out = append(out, id)
	}
	return out, nil
}

// IDsToInt64 将 []ID 切片转换为原生 []int64 切片。
func IDsToInt64(ids []ID) []int64 {
	if len(ids) == 0 {
		return nil
	}
	out := make([]int64, len(ids))
	for i, id := range ids {
		out[i] = int64(id)
	}
	return out
}
