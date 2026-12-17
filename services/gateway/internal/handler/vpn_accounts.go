// Package handler 连接 VPN 账户查询与存量认领的网关接口。
package handler

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/gateway"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

const vpnAccountsPath = "/blade-vpn/accounts"

type vpnSnapshotView struct {
	Status     string  `json:"status"`
	UsedBytes  string  `json:"usedBytes"`
	QuotaBytes *string `json:"quotaBytes"`
	ExpiresAt  *int64  `json:"expiresAt"`
}

type vpnAccountLifecycleSummaryVO struct {
	HasActiveSubscription   bool   `json:"hasActiveSubscription"`
	ActiveSubscriptionCount int32  `json:"activeSubscriptionCount"`
	PendingRenewalCount     int32  `json:"pendingRenewalCount"`
	HasScheduledDowngrade   bool   `json:"hasScheduledDowngrade"`
	LocalServiceExpiresAt   int64  `json:"localServiceExpiresAt"`
	CurrentCycleExpiresAt   int64  `json:"currentCycleExpiresAt"`
	ExpiryDrifted           bool   `json:"expiryDrifted"`
	HasInFlightBlock        bool   `json:"hasInFlightBlock"`
	InFlightBlockCode       string `json:"inFlightBlockCode,omitempty"`
}

type vpnAccountView struct {
	ID           snowflake.ID                  `json:"id"`
	Username     string                        `json:"username"`
	OwnerUserID  snowflake.ID                  `json:"ownerUserId"`
	PanelID      snowflake.ID                  `json:"panelId,omitempty"`
	PanelKey     string                        `json:"panelKey,omitempty"`
	RemoteState  string                        `json:"remoteState"`
	Frozen       bool                          `json:"frozen"`
	FreezeReason string                        `json:"freezeReason,omitempty"`
	Snapshot     *vpnSnapshotView              `json:"snapshot,omitempty"`
	Subscription *vpnSubscriptionView          `json:"subscription,omitempty"`
	Lifecycle    *vpnAccountLifecycleSummaryVO `json:"lifecycle,omitempty"`
}

type vpnPreviewView struct {
	Snapshot *vpnSnapshotView `json:"snapshot"`
	Version  string           `json:"version"`
}

type vpnUsageView struct {
	UsedBytes string `json:"usedBytes"`
}

type vpnAccountStatusCountsVO struct {
	All      int64 `json:"all"`
	Active   int64 `json:"active"`
	Warn     int64 `json:"warn"`
	Abnormal int64 `json:"abnormal"`
}

type vpnAccountPageVO struct {
	Records      []vpnAccountView          `json:"records"`
	Total        int64                     `json:"total"`
	Size         int64                     `json:"size"`
	Current      int64                     `json:"current"`
	Pages        int64                     `json:"pages"`
	StatusCounts *vpnAccountStatusCountsVO `json:"statusCounts,omitempty"`
	PanelKeys    []string                  `json:"panelKeys,omitempty"`
}

type vpnClaimableAccountsView struct {
	Usernames  []string `json:"usernames"`
	NextOffset *int32   `json:"nextOffset,omitempty"`
}

func vpnAccountPageBeforeInvoke(ctx context.Context, r *http.Request, req *v1.ListAccountsRequest) error {
	if !r.URL.Query().Has("current") {
		req.Current = 1
	}
	if !r.URL.Query().Has("size") {
		req.Size = 10
	}
	if req.PanelId != nil {
		if !hasVPNPermission(ctx, v1.PermissionPanelView, true) {
			return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 面板查看权限"))
		}
		if req.GetPanelId() <= 0 {
			return xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
		}
	}
	return nil
}

func vpnAccountsPageVO(out *v1.ListAccountsResponse) any {
	rows := make([]vpnAccountView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnAccountVO(row))
	}
	size := int64(out.GetSize())
	var pages int64
	if size > 0 {
		pages = (out.GetTotal() + size - 1) / size
	}
	page := &vpnAccountPageVO{
		Records:   rows,
		Total:     out.GetTotal(),
		Size:      size,
		Current:   int64(out.GetCurrent()),
		Pages:     pages,
		PanelKeys: append([]string{}, out.GetPanelKeys()...),
	}
	if sc := out.GetStatusCounts(); sc != nil {
		page.StatusCounts = &vpnAccountStatusCountsVO{
			All:      sc.GetAll(),
			Active:   sc.GetActive(),
			Warn:     sc.GetWarn(),
			Abnormal: sc.GetAbnormal(),
		}
	}
	return page
}

func vpnAccountIDBeforeInvoke(_ context.Context, _ *http.Request, req *v1.AccountIDRequest) error {
	if req.GetId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "账户 ID 无效")
	}
	return nil
}

func vpnAccountUsageVO(out *v1.AccountUsage) any {
	return vpnUsageView{UsedBytes: strconv.FormatInt(out.GetUsedBytes(), 10)}
}

func vpnClaimableAccountsBeforeInvoke(ctx context.Context, r *http.Request, req *v1.ListClaimableAccountsRequest) error {
	if r.URL.Query().Has("offset") && req.GetOffset() < 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "分页参数无效")
	}
	if req.PanelId != nil {
		if !hasVPNPermission(ctx, v1.PermissionPanelView, true) {
			return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 面板查看权限"))
		}
		if req.GetPanelId() <= 0 {
			return xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
		}
	}
	return nil
}

func vpnClaimableAccountsVO(out *v1.ListClaimableAccountsResponse) any {
	return vpnClaimableAccountsView{
		Usernames:  append([]string{}, out.GetUsernames()...),
		NextOffset: out.NextOffset,
	}
}

func vpnPreviewVO(out *v1.AccountPreview) any {
	return vpnPreviewView{Snapshot: vpnSnapshotVO(out.GetSnapshot()), Version: out.GetVersion()}
}

func vpnBindAccountBeforeInvoke(ctx context.Context, _ *http.Request, req *v1.BindAccountRequest) error {
	uLen := utf8.RuneCountInString(req.GetUsername())
	if strings.TrimSpace(req.GetUsername()) == "" || uLen < 3 || uLen > 32 {
		return xerr.NewCodeError(xerr.RequestParamError, "用户名长度须在 3 到 32 个字符之间")
	}
	if strings.TrimSpace(req.GetTenantId()) == "" || utf8.RuneCountInString(req.GetTenantId()) > 12 {
		return xerr.NewCodeError(xerr.RequestParamError, "租户 ID 无效")
	}
	if req.GetOwnerUserId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "归属用户 ID 无效")
	}
	if utf8.RuneCountInString(req.GetPreviewVersion()) > 256 {
		return xerr.NewCodeError(xerr.RequestParamError, "预览版本长度无效")
	}
	if req.PanelId != nil {
		if !hasVPNPermission(ctx, v1.PermissionPanelView, true) {
			return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 面板查看权限"))
		}
		if req.GetPanelId() <= 0 {
			return xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
		}
	}
	return nil
}

func vpnAccountVOAny(in *v1.AccountView) any {
	return vpnAccountVO(in)
}

func requireVPNPermission(s *svc.ServiceContext, permission string, platformOnly bool, denied string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		claims := jwt.FromClaims(ctx)
		if platformOnly && (claims == nil || claims.TenantID != tenant.DefaultTenantID) {
			response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, denied)
			return
		}
		if permission != "" && !hasVPNPermission(ctx, permission, platformOnly) {
			response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, denied)
			return
		}
		if s == nil || isClientNil(s.VPNClient) {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServiceUnavailable, "VPN 服务暂不可用"))
			return
		}
		next(w, r)
	}
}

func hasVPNPermission(ctx context.Context, permission string, platformOnly bool) bool {
	claims := jwt.FromClaims(ctx)
	return claims != nil && (!platformOnly || claims.TenantID == tenant.DefaultTenantID) &&
		slices.Contains(pkgmiddleware.FromPermissions(ctx), permission)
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
		RemoteState: in.GetRemoteState(), Frozen: in.GetFrozen(), FreezeReason: in.GetFreezeReason(),
		Snapshot: vpnSnapshotVO(in.GetSnapshot()),
	}
	if in.GetSubscription() != nil {
		subscription := vpnSubscriptionViewFromProto(in.GetSubscription())
		out.Subscription = &subscription
	}
	if lc := in.GetLifecycle(); lc != nil {
		out.Lifecycle = &vpnAccountLifecycleSummaryVO{
			HasActiveSubscription:   lc.GetHasActiveSubscription(),
			ActiveSubscriptionCount: lc.GetActiveSubscriptionCount(),
			PendingRenewalCount:     lc.GetPendingRenewalCount(),
			HasScheduledDowngrade:   lc.GetHasScheduledDowngrade(),
			LocalServiceExpiresAt:   lc.GetLocalServiceExpiresAt(),
			CurrentCycleExpiresAt:   lc.GetCurrentCycleExpiresAt(),
			ExpiryDrifted:           lc.GetExpiryDrifted(),
			HasInFlightBlock:        lc.GetHasInFlightBlock(),
			InFlightBlockCode:       lc.GetInFlightBlockCode(),
		}
	}
	return out
}
