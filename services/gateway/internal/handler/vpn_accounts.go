// Package handler 连接 VPN 账户查询与存量认领的网关接口。
package handler

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const vpnAccountsPath = "/blade-vpn/accounts"

type vpnBindingRequest struct {
	Username       string        `json:"username" validate:"required,min=3,max=32" label_en:"Username"`
	TenantID       string        `json:"tenantId" validate:"required,max=12" label_en:"Tenant ID"`
	OwnerUserID    snowflake.ID  `json:"ownerUserId" validate:"required" label_en:"Owner user ID"`
	PreviewVersion string        `json:"previewVersion" validate:"max=256" label_en:"Preview version"`
	PanelID        *snowflake.ID `json:"panelId,omitempty"`
}

func (*vpnBindingRequest) strictJSON() {}

type vpnSnapshotView struct {
	Status     string  `json:"status"`
	UsedBytes  string  `json:"usedBytes"`
	QuotaBytes *string `json:"quotaBytes"`
	ExpiresAt  *int64  `json:"expiresAt"`
}

type vpnAccountView struct {
	ID           snowflake.ID         `json:"id"`
	Username     string               `json:"username"`
	OwnerUserID  snowflake.ID         `json:"ownerUserId"`
	PanelID      snowflake.ID         `json:"panelId,omitempty"`
	PanelKey     string               `json:"panelKey,omitempty"`
	RemoteState  string               `json:"remoteState"`
	Snapshot     *vpnSnapshotView     `json:"snapshot,omitempty"`
	Subscription *vpnSubscriptionView `json:"subscription,omitempty"`
}

type vpnPreviewView struct {
	Snapshot *vpnSnapshotView `json:"snapshot"`
	Version  string           `json:"version"`
}

type vpnUsageView struct {
	UsedBytes string `json:"usedBytes"`
}

type vpnClaimableAccountsView struct {
	Usernames  []string `json:"usernames"`
	NextOffset *int32   `json:"nextOffset,omitempty"`
}

func handleListAccounts(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	list := HandleQueryToGRPC(client, unavailable, vpnAccountPageRequest,
		func(ctx context.Context, req *v1.ListAccountsRequest, opts ...grpc.CallOption) (*v1.ListAccountsResponse, error) {
			out, err := s.VPNClient.ListAccounts(ctx, req, opts...)
			return out, vpnAccountRPCError(err)
		},
		func(out *v1.ListAccountsResponse) *response.IPage[vpnAccountView] {
			rows := make([]vpnAccountView, 0, len(out.GetRecords()))
			for _, row := range out.GetRecords() {
				rows = append(rows, vpnAccountVO(row))
			}
			return response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))
		})
	panelList := requireVPNPermission(s, v1.PermissionPanelView, true, "无 VPN 面板查看权限", list)
	return requireVPNAccountPermission(s, v1.PermissionAccountView, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("panelId") {
			panelList(w, r)
			return
		}
		list(w, r)
	})
}

func handleGetAccount(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	return requireVPNAccountPermission(s, v1.PermissionAccountView,
		HandleQueryToGRPC(client, unavailable, vpnAccountIDRequest,
			func(ctx context.Context, req *v1.AccountIDRequest, opts ...grpc.CallOption) (*v1.AccountView, error) {
				out, err := s.VPNClient.GetAccount(ctx, req, opts...)
				return out, vpnAccountRPCError(err)
			}, vpnAccountVO))
}

func handleGetAccountUsage(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	return requireVPNAccountPermission(s, v1.PermissionAccountView,
		HandleQueryToGRPC(client, unavailable, vpnAccountIDRequest,
			func(ctx context.Context, req *v1.AccountIDRequest, opts ...grpc.CallOption) (*v1.AccountUsage, error) {
				out, err := s.VPNClient.GetAccountUsage(ctx, req, opts...)
				return out, vpnAccountRPCError(err)
			},
			func(out *v1.AccountUsage) vpnUsageView {
				return vpnUsageView{UsedBytes: strconv.FormatInt(out.GetUsedBytes(), 10)}
			}))
}

func handleListClaimableAccounts(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	claimable := HandleQueryToGRPC(client, unavailable, vpnClaimableAccountsRequest,
		func(ctx context.Context, req *v1.ListClaimableAccountsRequest, opts ...grpc.CallOption) (*v1.ListClaimableAccountsResponse, error) {
			out, err := s.VPNClient.ListClaimableAccounts(ctx, req, opts...)
			return out, vpnAccountRPCError(err)
		}, func(out *v1.ListClaimableAccountsResponse) vpnClaimableAccountsView {
			return vpnClaimableAccountsView{Usernames: append([]string{}, out.GetUsernames()...), NextOffset: out.NextOffset}
		})
	panelClaimable := requireVPNPermission(s, v1.PermissionPanelView, true, "无 VPN 面板查看权限", claimable)
	return requireVPNAccountPermission(s, v1.PermissionAccountBind, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("panelId") {
			panelClaimable(w, r)
			return
		}
		claimable(w, r)
	})
}

func handlePreviewAccount(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	return requireVPNAccountPermission(s, v1.PermissionAccountBind,
		HandleJSONToGRPC(client, unavailable, vpnBindingRPCRequest,
			func(ctx context.Context, req *v1.BindAccountRequest, opts ...grpc.CallOption) (*v1.AccountPreview, error) {
				out, err := s.VPNClient.PreviewAccount(ctx, req, opts...)
				return out, vpnAccountRPCError(err)
			},
			func(out *v1.AccountPreview) vpnPreviewView {
				return vpnPreviewView{Snapshot: vpnSnapshotVO(out.GetSnapshot()), Version: out.GetVersion()}
			}))
}

func handleBindAccount(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	return requireVPNAccountPermission(s, v1.PermissionAccountBind,
		HandleJSONToGRPC(client, unavailable, vpnBindingRPCRequest,
			func(ctx context.Context, req *v1.BindAccountRequest, opts ...grpc.CallOption) (*v1.AccountView, error) {
				out, err := s.VPNClient.BindAccount(ctx, req, append(opts, rpc.WithoutRetry())...)
				return out, vpnAccountRPCError(err)
			}, vpnAccountVO))
}

func requireVPNAccountPermission(s *svc.ServiceContext, permission string, next http.HandlerFunc) http.HandlerFunc {
	return requireVPNPermission(s, permission, permission == v1.PermissionAccountBind, "无 VPN 账户操作权限", next)
}

func requireVPNPermission(s *svc.ServiceContext, permission string, platformOnly bool, denied string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		w.Header().Set("Cache-Control", "no-store")
		if !hasVPNPermission(ctx, permission, platformOnly) {
			response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, denied)
			return
		}
		if s == nil || isClientNil(s.VPNClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServiceUnavailable, "VPN 服务暂不可用"))
			return
		}
		if r.Method == http.MethodPost {
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
		}
		next(w, r)
	}
}

func hasVPNPermission(ctx context.Context, permission string, platformOnly bool) bool {
	claims := jwt.FromClaims(ctx)
	return claims != nil && (!platformOnly || claims.TenantID == tenant.DefaultTenantID) &&
		slices.Contains(pkgmiddleware.FromPermissions(ctx), permission)
}

func vpnAccountRPCError(err error) error {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return xerr.NewCodeError(xerr.ServiceUnavailable, "VPN 账户数据暂不可用")
	case codes.AlreadyExists:
		return xerr.NewCodeError(xerr.RequestParamError, "该面板账户已有归属")
	case codes.FailedPrecondition:
		return xerr.NewCodeError(xerr.RequestParamError, status.Convert(err).Message())
	default:
		return err
	}
}

func vpnBindingRPCRequest(ctx context.Context, input *vpnBindingRequest) (*v1.BindAccountRequest, error) {
	req := &v1.BindAccountRequest{
		Username: input.Username, TenantId: input.TenantID, OwnerUserId: input.OwnerUserID.Int64(), PreviewVersion: input.PreviewVersion,
	}
	if input.PanelID != nil {
		if !hasVPNPermission(ctx, v1.PermissionPanelView, true) {
			return nil, status.Error(codes.PermissionDenied, "无 VPN 面板查看权限")
		}
		id := input.PanelID.Int64()
		if id <= 0 {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
		}
		req.PanelId = &id
	}
	return req, nil
}

func vpnQuery(r *http.Request, allowed ...string) (url.Values, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err == nil {
		for key, values := range query {
			if len(values) != 1 || !slices.Contains(allowed, key) || values[0] == "" {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "查询参数无效")
			}
		}
		return query, nil
	}
	return nil, xerr.NewCodeError(xerr.RequestParamError, "查询参数无效")
}

func vpnAccountPageRequest(r *http.Request) (*v1.ListAccountsRequest, error) {
	query, err := vpnQuery(r, "current", "size", "panelId")
	if err != nil {
		return nil, err
	}
	out := &v1.ListAccountsRequest{Current: 1, Size: 10}
	for key, target := range map[string]*int32{"current": &out.Current, "size": &out.Size} {
		if !query.Has(key) {
			continue
		}
		n, err := strconv.ParseInt(query.Get(key), 10, 32)
		if err != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "分页参数无效")
		}
		*target = int32(n)
	}
	if query.Has("panelId") {
		raw := query.Get("panelId")
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
		}
		out.PanelId = &id
	}
	return out, nil
}

func vpnAccountIDRequest(r *http.Request) (*v1.AccountIDRequest, error) {
	query, err := vpnQuery(r, "id")
	if err != nil {
		return nil, err
	}
	id, err := strconv.ParseInt(query.Get("id"), 10, 64)
	if err != nil || id <= 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "账户 ID 无效")
	}
	return &v1.AccountIDRequest{Id: id}, nil
}

func vpnClaimableAccountsRequest(r *http.Request) (*v1.ListClaimableAccountsRequest, error) {
	query, err := vpnQuery(r, "panelId", "keyword", "offset")
	if err != nil {
		return nil, err
	}
	out := &v1.ListClaimableAccountsRequest{Keyword: query.Get("keyword")}
	if query.Has("offset") {
		offset, err := strconv.ParseUint(query.Get("offset"), 10, 31)
		if err != nil {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "分页参数无效")
		}
		out.Offset = int32(offset)
	}
	if query.Has("panelId") {
		raw := query.Get("panelId")
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
		}
		out.PanelId = &id
	}
	return out, nil
}

func vpnSnapshotVO(in *v1.AccountSnapshot) *vpnSnapshotView {
	if in == nil {
		return nil
	}
	out := &vpnSnapshotView{Status: in.GetStatus(), UsedBytes: strconv.FormatInt(in.GetUsedBytes(), 10), ExpiresAt: in.ExpiresAt}
	if in.QuotaBytes != nil {
		value := strconv.FormatInt(in.GetQuotaBytes(), 10)
		out.QuotaBytes = &value
	}
	return out
}

func vpnAccountVO(in *v1.AccountView) vpnAccountView {
	out := vpnAccountView{
		ID: snowflake.ID(in.GetId()), Username: in.GetUsername(), OwnerUserID: snowflake.ID(in.GetOwnerUserId()),
		PanelID: snowflake.ID(in.GetPanelId()), PanelKey: in.GetPanelKey(),
		RemoteState: in.GetRemoteState(), Snapshot: vpnSnapshotVO(in.GetSnapshot()),
	}
	if in.GetSubscription() != nil {
		subscription := vpnSubscriptionVO(in.GetSubscription())
		out.Subscription = &subscription
	}
	return out
}
