// Package handler 提供分域的运行时设置管理接口。
package handler

import (
	"context"
	"net/http"
	"slices"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

type runtimeSettingView struct {
	Key                string       `json:"key"`
	DisplayName        string       `json:"displayName"`
	Description        string       `json:"description"`
	Enabled            bool         `json:"enabled"`
	Source             string       `json:"source"`
	Version            int64        `json:"version"`
	UpdatedAt          string       `json:"updatedAt"`
	UpdatedBy          snowflake.ID `json:"updatedBy"`
	CacheMaxAgeSeconds int32        `json:"cacheMaxAgeSeconds"`
}

type runtimeSettingUpdate struct {
	Key             string `json:"key"`
	Enabled         *bool  `json:"enabled"`
	ExpectedVersion *int64 `json:"expectedVersion"`
}

func (*runtimeSettingUpdate) strictJSON() {}

func handleGetManagedSetting(s *svc.ServiceContext) http.HandlerFunc {
	client := func() *settings.Client {
		if s == nil || isClientNil(s.SettingsClient) {
			return nil
		}
		return settings.NewClient(s.SettingsClient, settings.ClientConfig{})
	}
	listHandler := func(permission string, defs []settings.Definition) http.HandlerFunc {
		return requireRuntimeSettingsPermission(s, permission, "无设置查看权限",
			HandleQueryToGRPC(nil, "", vpnOperatorGrantReadMode,
				func(ctx context.Context, mode *settings.ReadMode, _ ...grpc.CallOption) (*[]runtimeSettingView, error) {
					c := client()
					rows := make([]runtimeSettingView, 0, len(defs))
					for _, def := range defs {
						res, err := c.GetManagedBool(ctx, def, *mode)
						if err != nil {
							return nil, mapRuntimeSettingsError(err)
						}
						rows = append(rows, runtimeSettingVO(def, res))
					}
					return &rows, nil
				},
				func(rows *[]runtimeSettingView) []runtimeSettingView { return *rows }))
	}
	vpnList := listHandler(vpnv1.PermissionSettingsView, vpnv1.SettingsDefinitions())
	commerceList := listHandler(commercev1.PermissionSettingsView, commercev1.SettingsDefinitions())
	promoList := listHandler(commercev1.PermissionPromoView, []settings.Definition{commercev1.PromoRechargeEnabled})
	vpnGrant := requireRuntimeSettingsPermission(s, vpnv1.PermissionSettingsView, "无 VPN 设置查看权限",
		HandleQueryToGRPC(nil, "", vpnOperatorGrantReadMode,
			func(ctx context.Context, mode *settings.ReadMode, _ ...grpc.CallOption) (*settings.BoolResult, error) {
				res, err := client().GetManagedBool(ctx, vpnv1.OperatorGrantEnabled, *mode)
				if err != nil {
					return nil, mapRuntimeSettingsError(err)
				}
				return &res, nil
			},
			vpnOperatorGrantSettingVO))
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case vpnSettingsPath + "/list":
			vpnList(w, r)
		case commerceSettingsPath + "/list":
			commerceList(w, r)
		case commercePromoSettingsPath + "/list":
			promoList(w, r)
		case vpnSettingsPath + "/operator-grant":
			vpnGrant(w, r)
		default:
			http.NotFound(w, r)
		}
	}
}

func handleUpdateManagedSetting(s *svc.ServiceContext) http.HandlerFunc {
	client := func() *settings.Client {
		if s == nil || isClientNil(s.SettingsClient) {
			return nil
		}
		return settings.NewClient(s.SettingsClient, settings.ClientConfig{})
	}
	updateHandler := func(permission string, defs []settings.Definition) http.HandlerFunc {
		registry, err := settings.NewRegistry(defs...)
		if err != nil {
			panic(err)
		}
		return requireRuntimeSettingsPermission(s, permission, "无设置修改权限",
			HandleJSONToGRPC(nil, "", func(_ context.Context, in *runtimeSettingUpdate) (*runtimeSettingUpdate, error) {
				if in == nil || in.Enabled == nil || in.ExpectedVersion == nil || *in.ExpectedVersion < 0 {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "请提供有效的开关状态和期望版本号")
				}
				if _, ok := registry.Lookup(in.Key); !ok {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "未知设置键")
				}
				return in, nil
			}, func(ctx context.Context, in *runtimeSettingUpdate, _ ...grpc.CallOption) (*runtimeSettingView, error) {
				def, _ := registry.Lookup(in.Key)
				res, err := client().UpdateManagedBool(ctx, def, *in.Enabled, *in.ExpectedVersion)
				if err != nil {
					return nil, mapRuntimeSettingsError(err)
				}
				row := runtimeSettingVO(def, res)
				return &row, nil
			}, func(row *runtimeSettingView) runtimeSettingView { return *row }))
	}
	vpnItem := updateHandler(vpnv1.PermissionSettingsEdit, vpnv1.SettingsDefinitions())
	commerceItem := updateHandler(commercev1.PermissionSettingsEdit, commercev1.SettingsDefinitions())
	promoItem := updateHandler(commercev1.PermissionPromoEdit, []settings.Definition{commercev1.PromoRechargeEnabled})
	vpnGrant := requireRuntimeSettingsPermission(s, vpnv1.PermissionSettingsEdit, "无 VPN 设置修改权限",
		HandleJSONToGRPC(nil, "", validateVPNSettingUpdate,
			func(ctx context.Context, in *vpnOperatorGrantSettingUpdate, _ ...grpc.CallOption) (*settings.BoolResult, error) {
				res, err := client().UpdateManagedBool(ctx, vpnv1.OperatorGrantEnabled, *in.Enabled, *in.ExpectedVersion)
				if err != nil {
					return nil, mapRuntimeSettingsError(err)
				}
				return &res, nil
			},
			vpnOperatorGrantSettingVO))
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case vpnSettingsPath + "/item":
			vpnItem(w, r)
		case commerceSettingsPath + "/item":
			commerceItem(w, r)
		case commercePromoSettingsPath + "/item":
			promoItem(w, r)
		case vpnSettingsPath + "/operator-grant":
			vpnGrant(w, r)
		default:
			http.NotFound(w, r)
		}
	}
}

func requireRuntimeSettingsPermission(s *svc.ServiceContext, permission, denied string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		w.Header().Set("Cache-Control", "no-store")
		if !hasRuntimeSettingsPermission(ctx, permission) {
			response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, denied)
			return
		}
		if s == nil || isClientNil(s.SettingsClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
			return
		}
		if r.Method == http.MethodPost {
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
		}
		next(w, r)
	}
}

func hasRuntimeSettingsPermission(ctx context.Context, permission string) bool {
	return jwt.FromClaims(ctx) != nil && slices.Contains(pkgmiddleware.FromPermissions(ctx), permission)
}

func runtimeSettingVO(def settings.Definition, res settings.BoolResult) runtimeSettingView {
	base := vpnOperatorGrantSettingVO(&res)
	return runtimeSettingView{
		Key: base.Key, DisplayName: def.DisplayName, Description: def.Description,
		Enabled: base.Enabled, Source: base.Source, Version: base.Version,
		UpdatedAt: base.UpdatedAt, UpdatedBy: base.UpdatedBy, CacheMaxAgeSeconds: base.CacheMaxAgeSeconds,
	}
}
