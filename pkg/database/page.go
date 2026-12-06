package database

import "errors"

// ErrInvalidPage 表示分页参数超出合法范围（strict 校验模式下返回）。
var ErrInvalidPage = errors.New("invalid page parameters")

// NormalizePage 以夹逼（clamp）模式归一化分页参数：
// current < 1 时归为 1；size < 1 时使用 defaultSize（若 defaultSize < 1 则兜底为 10）；
// 当 maxSize > 0 且 size > maxSize 时截断为 maxSize。
func NormalizePage(current, size, defaultSize, maxSize int64) (int64, int64) {
	if defaultSize < 1 {
		defaultSize = 10
	}
	if maxSize > 0 && defaultSize > maxSize {
		defaultSize = maxSize
	}
	if current < 1 {
		current = 1
	}
	if size < 1 {
		size = defaultSize
	}
	if maxSize > 0 && size > maxSize {
		size = maxSize
	}
	return current, size
}

// ValidatePage 以严格（strict）模式校验分页参数：
// 要求 current >= 1、size >= 1，且当 maxSize > 0 时 size <= maxSize；越界时返回 ErrInvalidPage。
func ValidatePage(current, size, maxSize int64) (int64, int64, error) {
	if current < 1 || size < 1 || (maxSize > 0 && size > maxSize) {
		return 0, 0, ErrInvalidPage
	}
	return current, size, nil
}

// ValidatePageWithDefault 先对 0 值页码/页大小应用默认值（current==0 -> 1，size==0 -> defaultSize），
// 再执行 ValidatePage 严格边界校验，保持负数或超限输入仍被拒绝。
func ValidatePageWithDefault(current, size, defaultSize, maxSize int64) (int64, int64, error) {
	if current == 0 {
		current = 1
	}
	if size == 0 {
		if defaultSize < 1 {
			defaultSize = 10
		}
		size = defaultSize
	}
	return ValidatePage(current, size, maxSize)
}
