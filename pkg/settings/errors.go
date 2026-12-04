// Package settings 提供运行时受管配置的统一声明校验、类型化读取客户端与错误语义映射。
package settings

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-blade/pkg/xerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	// ErrInvalidDefinition 表示设置声明或调用参数不符合契约格式要求。
	ErrInvalidDefinition = errors.New("invalid setting definition")
	// ErrDuplicateKey 表示同一设置键在同一注册表中被重复声明。
	ErrDuplicateKey = errors.New("duplicate setting key")
	// ErrUnknownKey 表示请求访问未在服务或客户端注册表中声明的配置键。
	ErrUnknownKey = errors.New("unknown setting key")
	// ErrTypeMismatch 表示调用方读取的类型与设置声明中的值类型不一致。
	ErrTypeMismatch = errors.New("setting value type mismatch")
	// ErrReadModeNotAllowed 表示所请求的读模式不在设置声明的允许列表中。
	ErrReadModeNotAllowed = errors.New("setting read mode not allowed")
	// ErrInvalidData 表示底层存储记录或远程响应携带损坏或非法的配置值。
	ErrInvalidData = errors.New("invalid setting data")
	// ErrUnauthenticated 表示缺少有效的调用方服务凭证或用户身份上下文。
	ErrUnauthenticated = errors.New("setting access unauthenticated")
	// ErrPermissionDenied 表示当前调用方或用户无权访问该命名空间、租户或动作。
	ErrPermissionDenied = errors.New("setting permission denied")
	// ErrVersionConflict 表示乐观并发版本校验失败，已有更新的已提交配置存在。
	ErrVersionConflict = errors.New("setting version conflict")
	// ErrTimeout 表示设置读写请求超出上下文或 RPC 截止时间。
	ErrTimeout = errors.New("setting request timeout")
	// ErrUnavailable 表示配置服务或权威数据源暂不可用，调用方应采取安全降级或可重试拒绝。
	ErrUnavailable = errors.New("setting service unavailable")
)

// Error 表示携带稳定语义哨兵错误码与操作上下文的结构化配置错误。
type Error struct {
	// Op 发生错误的操作名称（如 GetRuntimeSetting、UpdateManagedSetting）。
	Op string
	// Key 关联的业务配置键名。
	Key string
	// Code 映射到的稳定哨兵错误。
	Code error
	// Msg 人类可读的错误说明。
	Msg string
	// Cause 原始底层错误。
	Cause error
}

// Error 返回格式化后的错误信息。
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Key != "" {
		return fmt.Sprintf("settings.%s(%s): %s", e.Op, e.Key, e.Msg)
	}
	return fmt.Sprintf("settings.%s: %s", e.Op, e.Msg)
}

// Unwrap 返回底层错误链（支持 errors.Is 匹配 Code 与 Cause）。
func (e *Error) Unwrap() []error {
	if e == nil {
		return nil
	}
	if e.Cause != nil && e.Code != nil {
		return []error{e.Code, e.Cause}
	}
	if e.Code != nil {
		return []error{e.Code}
	}
	if e.Cause != nil {
		return []error{e.Cause}
	}
	return nil
}

func newError(op, key string, code error, msg string, cause error) *Error {
	return &Error{
		Op:    op,
		Key:   key,
		Code:  code,
		Msg:   msg,
		Cause: cause,
	}
}

// MapGRPCError 将下游 gRPC / 上下文错误精确映射为 pkg/settings 的稳定哨兵错误。
func MapGRPCError(op, key string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return newError(op, key, ErrTimeout, "读取或保存配置超时", err)
	}
	st, ok := status.FromError(err)
	if !ok {
		if errors.Is(err, context.Canceled) {
			return newError(op, key, ErrUnavailable, "配置请求已取消", err)
		}
		return newError(op, key, ErrUnavailable, "配置服务暂不可用", err)
	}

	if bizCode, bizMsg, isBiz := xerr.ParseGrpcBizError(st.Message()); isBiz {
		switch bizCode {
		case xerr.SettingsInvalidData:
			return newError(op, key, ErrInvalidData, bizMsg, err)
		case xerr.SettingsConflict:
			return newError(op, key, ErrVersionConflict, bizMsg, err)
		case xerr.SettingsUnavailable:
			return newError(op, key, ErrUnavailable, bizMsg, err)
		case xerr.Forbidden, xerr.TenantNotFound, xerr.AccountLocked:
			return newError(op, key, ErrPermissionDenied, bizMsg, err)
		case xerr.Unauthorized, xerr.TokenExpired, xerr.TokenInvalid:
			return newError(op, key, ErrUnauthenticated, bizMsg, err)
		case xerr.RequestParamError:
			return newError(op, key, ErrInvalidDefinition, bizMsg, err)
		}
	}

	msg := st.Message()
	switch st.Code() {
	case codes.DeadlineExceeded:
		return newError(op, key, ErrTimeout, nonEmptyOrDefault(msg, "读取或保存配置超时"), err)
	case codes.Unauthenticated:
		return newError(op, key, ErrUnauthenticated, nonEmptyOrDefault(msg, "缺少有效调用身份"), err)
	case codes.PermissionDenied:
		return newError(op, key, ErrPermissionDenied, nonEmptyOrDefault(msg, "无权访问目标设置"), err)
	case codes.Aborted:
		return newError(op, key, ErrVersionConflict, nonEmptyOrDefault(msg, "设置版本已冲突"), err)
	case codes.DataLoss:
		return newError(op, key, ErrInvalidData, nonEmptyOrDefault(msg, "设置数据无效"), err)
	case codes.InvalidArgument:
		return newError(op, key, ErrInvalidDefinition, nonEmptyOrDefault(msg, "设置请求参数无效"), err)
	case codes.NotFound:
		return newError(op, key, ErrUnknownKey, nonEmptyOrDefault(msg, "设置键未注册"), err)
	case codes.Unavailable, codes.Internal, codes.Unknown, codes.ResourceExhausted, codes.Canceled:
		return newError(op, key, ErrUnavailable, nonEmptyOrDefault(msg, "设置服务暂不可用"), err)
	default:
		return newError(op, key, ErrUnavailable, "设置服务暂不可用", err)
	}
}

func nonEmptyOrDefault(s, fallback string) string {
	if s != "" {
		return s
	}
	return fallback
}
