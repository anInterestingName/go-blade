package handler

import (
	"context"
	"errors"
	"net/http"

	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
)

const vpnSettingsPath = "/blade-vpn/settings"

type vpnOperatorGrantSettingView struct {
	Key                string       `json:"key"`
	Enabled            bool         `json:"enabled"`
	Source             string       `json:"source"`
	Version            int64        `json:"version"`
	UpdatedAt          string       `json:"updatedAt,omitempty"`
	UpdatedBy          snowflake.ID `json:"updatedBy,omitempty"`
	CacheMaxAgeSeconds int32        `json:"cacheMaxAgeSeconds"`
}

type vpnOperatorGrantSettingUpdate struct {
	Enabled         *bool  `json:"enabled"`
	ExpectedVersion *int64 `json:"expectedVersion"`
}

func (*vpnOperatorGrantSettingUpdate) strictJSON() {}

func vpnOperatorGrantReadMode(r *http.Request) (*settings.ReadMode, error) {
	query, err := vpnQuery(r, "mode")
	if err != nil {
		return nil, err
	}
	mode := settings.ReadCached
	if query.Has("mode") {
		switch query.Get("mode") {
		case "cached":
			mode = settings.ReadCached
		case "authoritative":
			mode = settings.ReadAuthoritative
		default:
			return nil, xerr.NewCodeError(xerr.RequestParamError, "读取模式仅支持 cached 或 authoritative")
		}
	}
	return &mode, nil
}

func validateVPNSettingUpdate(_ context.Context, in *vpnOperatorGrantSettingUpdate) (*vpnOperatorGrantSettingUpdate, error) {
	if in == nil || in.Enabled == nil || in.ExpectedVersion == nil || *in.ExpectedVersion < 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请提供有效的开关状态和期望版本号")
	}
	return in, nil
}

func vpnOperatorGrantSettingVO(res *settings.BoolResult) vpnOperatorGrantSettingView {
	source := "default"
	if res.Source == settings.SourceExplicit {
		source = "tenant"
	}
	var updatedBy snowflake.ID
	if res.UpdatedBy > 0 {
		updatedBy = snowflake.ID(res.UpdatedBy)
	}
	return vpnOperatorGrantSettingView{
		Key:                res.Key,
		Enabled:            res.Value,
		Source:             source,
		Version:            res.Version,
		UpdatedAt:          res.UpdatedAt,
		UpdatedBy:          updatedBy,
		CacheMaxAgeSeconds: 30,
	}
}

func mapRuntimeSettingsError(err error) error {
	switch {
	case errors.Is(err, settings.ErrVersionConflict):
		return xerr.NewCodeError(xerr.SettingsConflict, "设置已被其他人更新，请刷新最新值后重试")
	case errors.Is(err, settings.ErrInvalidData):
		return xerr.NewCodeError(xerr.SettingsInvalidData, "当前配置数据异常，请联系运维检查后再操作")
	case errors.Is(err, settings.ErrTimeout), errors.Is(err, settings.ErrUnavailable):
		return xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable))
	case errors.Is(err, settings.ErrPermissionDenied):
		return xerr.NewCodeError(xerr.Forbidden, "无设置操作权限")
	case errors.Is(err, settings.ErrUnauthenticated):
		return xerr.NewCodeError(xerr.Unauthorized, "登录状态已失效，请重新登录")
	case errors.Is(err, settings.ErrInvalidDefinition), errors.Is(err, settings.ErrReadModeNotAllowed), errors.Is(err, settings.ErrTypeMismatch):
		return xerr.NewCodeError(xerr.RequestParamError, err.Error())
	default:
		return xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable))
	}
}
