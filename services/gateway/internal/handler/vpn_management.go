package handler

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vpnChangeInput struct {
	RequestID   string        `json:"requestId" validate:"required,min=16,max=64" label_en:"Request ID"`
	AccountID   snowflake.ID  `json:"accountId,omitempty"`
	OwnerUserID snowflake.ID  `json:"ownerUserId,omitempty"`
	PanelID     *snowflake.ID `json:"panelId,omitempty"`
	Enabled     *bool         `json:"enabled,omitempty"`
	QuotaBytes  *string       `json:"quotaBytes,omitempty"`
	ExpiresAt   *int64        `json:"expiresAt,omitempty"`
}

func (*vpnChangeInput) strictJSON() {}

type vpnOperationInput struct {
	ID snowflake.ID `json:"id" validate:"required" label_en:"ID"`
}

func (*vpnOperationInput) strictJSON() {}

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

func handleSubmitAccountChange(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	handlers := make(map[string]http.HandlerFunc, 4)
	for _, action := range []string{"create", "state", "quota", "expiry"} {
		act := action
		bridge := HandleJSONToGRPC(client, unavailable,
			func(ctx context.Context, in *vpnChangeInput) (*v1.AccountChangeRequest, error) {
				req := &v1.AccountChangeRequest{
					RequestId: in.RequestID, Action: act, AccountId: in.AccountID.Int64(),
					OwnerUserId: in.OwnerUserID.Int64(), Enabled: in.Enabled, ExpiresAt: in.ExpiresAt,
				}
				if in.PanelID != nil {
					id := in.PanelID.Int64()
					if act != "create" || id <= 0 {
						return nil, xerr.NewCodeError(xerr.RequestParamError, "只有创建账户时可指定有效面板")
					}
					if !hasVPNPermission(ctx, v1.PermissionPanelView, true) {
						return nil, status.Error(codes.PermissionDenied, "无 VPN 面板查看权限")
					}
					req.PanelId = &id
				}
				if in.QuotaBytes != nil {
					value, err := strconv.ParseInt(*in.QuotaBytes, 10, 64)
					if err != nil {
						return nil, xerr.NewCodeError(xerr.RequestParamError, "流量配额格式无效")
					}
					req.QuotaBytes = &value
				}
				return req, nil
			},
			func(ctx context.Context, req *v1.AccountChangeRequest, opts ...grpc.CallOption) (*v1.AccountOperation, error) {
				out, err := s.VPNClient.SubmitAccountChange(ctx, req, append(opts, rpc.WithoutRetry())...)
				return out, vpnManagedRPCError(err)
			}, vpnOperationVO)
		handlers[act] = requireVPNAccountPermission(s, v1.AccountChangePermission(act), bridge)
	}
	return func(w http.ResponseWriter, r *http.Request) {
		action := strings.TrimPrefix(r.URL.Path, vpnAccountsPath+"/manage/")
		h, ok := handlers[action]
		if !ok {
			http.NotFound(w, r)
			return
		}
		h(w, r)
	}
}

func handleListAccountOperations(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	return requireVPNAccountPermission(s, v1.PermissionAccountOperations,
		HandleQueryToGRPC(client, unavailable,
			func(r *http.Request) (*v1.ListAccountOperationsRequest, error) {
				if _, err := vpnQuery(r); err != nil {
					return nil, err
				}
				return &v1.ListAccountOperationsRequest{}, nil
			},
			func(ctx context.Context, req *v1.ListAccountOperationsRequest, opts ...grpc.CallOption) (*v1.ListAccountOperationsResponse, error) {
				out, err := s.VPNClient.ListAccountOperations(ctx, req, opts...)
				if err == nil && isClientNil(out) {
					err = status.Error(codes.Unavailable, "empty upstream")
				}
				return out, vpnManagedRPCError(err)
			}, vpnAccountOperationsVO))
}

func vpnAccountOperationsVO(out *v1.ListAccountOperationsResponse) []vpnOperationView {
	rows := make([]vpnOperationView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnOperationVO(row))
	}
	return rows
}

func handleReconcileAccountOperation(s *svc.ServiceContext) http.HandlerFunc {
	client := func() any { return s.VPNClient }
	const unavailable = "VPN 服务暂不可用"
	return requireVPNAccountPermission(s, v1.PermissionAccountOperations,
		HandleJSONToGRPC(client, unavailable,
			func(_ context.Context, in *vpnOperationInput) (*v1.AccountOperationRequest, error) {
				return &v1.AccountOperationRequest{Id: in.ID.Int64()}, nil
			},
			func(ctx context.Context, req *v1.AccountOperationRequest, opts ...grpc.CallOption) (*v1.AccountOperation, error) {
				out, err := s.VPNClient.ReconcileAccountOperation(ctx, req, append(opts, rpc.WithoutRetry())...)
				return out, vpnManagedRPCError(err)
			}, vpnOperationVO))
}

func vpnManagedRPCError(err error) error {
	if code, message, ok := xerr.ParseGrpcBizError(status.Convert(err).Message()); ok && code == xerr.VPNAccountManualWriteDisabled {
		if message == "" {
			message = xerr.MapErrMsg(code)
		}
		return xerr.NewCodeError(code, message)
	}
	switch status.Code(err) {
	case codes.AlreadyExists:
		return xerr.NewCodeError(xerr.RequestParamError, "请求标识已使用，或账户已有未完成操作")
	case codes.FailedPrecondition:
		return xerr.NewCodeError(xerr.RequestParamError, status.Convert(err).Message())
	default:
		return vpnAccountRPCError(err)
	}
}

func vpnOperationVO(in *v1.AccountOperation) vpnOperationView {
	return vpnOperationView{
		ID: snowflake.ID(in.GetId()), AccountID: snowflake.ID(in.GetAccountId()), Action: in.GetAction(),
		State: in.GetState(), Reason: in.GetReason(), XrayState: in.GetXrayState(), UpdatedAt: in.GetUpdatedAt(), PanelKey: in.GetPanelKey(),
	}
}
