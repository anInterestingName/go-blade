package handler

import (
	"context"
	"net/http"
	"strings"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/gateway"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
)

type vpnOperationView struct {
	ID        snowflake.ID `json:"id"`
	AccountID snowflake.ID `json:"accountId"`
	PanelKey  string       `json:"panelKey,omitempty"`
	Action    string       `json:"action"`
	State     string       `json:"state"`
	Reason    string       `json:"reason,omitempty"`
	XrayState string       `json:"xrayState"`
	UpdatedAt string       `json:"updatedAt"`
}

func submitAccountChangeBeforeInvoke(ctx context.Context, r *http.Request, req *v1.AccountChangeRequest) error {
	action := strings.TrimPrefix(r.URL.Path, vpnAccountsPath+"/manage/")
	req.Action = action
	perms := v1.AccountChangePermissions(req)
	if len(perms) == 0 {
		if action == "update" {
			return xerr.NewCodeError(xerr.RequestParamError, "至少需要指定一项变更内容")
		}
		return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 账户操作权限"))
	}
	for _, perm := range perms {
		if !hasVPNPermission(ctx, perm, false) {
			return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 账户操作权限"))
		}
	}
	reqLen := utf8.RuneCountInString(req.GetRequestId())
	if strings.TrimSpace(req.GetRequestId()) == "" || reqLen < 16 || reqLen > 64 {
		return xerr.NewCodeError(xerr.RequestParamError, "请求标识长度须在 16 到 64 个字符之间")
	}
	if action != "create" {
		if req.GetAccountId() <= 0 || req.GetOwnerUserId() != 0 {
			return xerr.NewCodeError(xerr.RequestParamError, "账户操作参数无效")
		}
	} else if req.GetAccountId() != 0 || req.GetOwnerUserId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "创建账户参数无效")
	}
	if req.PanelId != nil {
		if action != "create" || req.GetPanelId() <= 0 {
			return xerr.NewCodeError(xerr.RequestParamError, "只有创建账户时可指定有效面板")
		}
		if !hasVPNPermission(ctx, v1.PermissionPanelView, true) {
			return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 面板查看权限"))
		}
	}
	trimmedReason := strings.TrimSpace(req.GetReason())
	if trimmedReason != "" {
		if (action != "state" && action != "update") || req.Enabled == nil || *req.Enabled {
			return xerr.NewCodeError(xerr.RequestParamError, "仅停用或冻结账户时允许附带冻结原因")
		}
		if utf8.RuneCountInString(trimmedReason) > 200 {
			return xerr.NewCodeError(xerr.RequestParamError, "冻结原因长度不能超过 200 个字符")
		}
		req.Reason = trimmedReason
	} else {
		req.Reason = ""
	}
	return nil
}

func revokeAccountSubscriptionBeforeInvoke(ctx context.Context, _ *http.Request, req *v1.RevokeAccountSubscriptionRequest) error {
	if !hasVPNPermission(ctx, v1.PermissionAccountState, false) {
		return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 账户操作权限"))
	}
	if req.GetAccountId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "账户 ID 无效")
	}
	return nil
}

func resetAccountUsageBeforeInvoke(ctx context.Context, _ *http.Request, req *v1.ResetAccountUsageRequest) error {
	if !hasVPNPermission(ctx, v1.PermissionAccountQuota, false) {
		return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 账户配额操作权限"))
	}
	if req.GetAccountId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "账户 ID 无效")
	}
	return nil
}

func deleteAccountBeforeInvoke(ctx context.Context, _ *http.Request, req *v1.DeleteAccountRequest) error {
	if !hasVPNPermission(ctx, v1.PermissionAccountDelete, false) {
		return gateway.NewHTTPStatusError(http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "无 VPN 账户删除权限"))
	}
	if req.GetAccountId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "账户 ID 无效")
	}
	return nil
}

func vpnAccountOperationsVO(out *v1.ListAccountOperationsResponse) any {
	rows := make([]vpnOperationView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnOperationViewFromProto(row))
	}
	return rows
}

func reconcileAccountOperationBeforeInvoke(_ context.Context, _ *http.Request, req *v1.AccountOperationRequest) error {
	if req.GetId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "操作记录 ID 无效")
	}
	return nil
}

func vpnOperationVO(in *v1.AccountOperation) any {
	return vpnOperationViewFromProto(in)
}

func vpnOperationViewFromProto(in *v1.AccountOperation) vpnOperationView {
	return vpnOperationView{
		ID: snowflake.ID(in.GetId()), AccountID: snowflake.ID(in.GetAccountId()), Action: in.GetAction(),
		State: in.GetState(), Reason: in.GetReason(), XrayState: in.GetXrayState(), UpdatedAt: in.GetUpdatedAt(), PanelKey: in.GetPanelKey(),
	}
}
