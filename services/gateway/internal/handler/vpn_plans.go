package handler

import (
	"context"
	"net/http"
	"strconv"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const vpnPlansPath = "/blade-vpn/plans"

type vpnPlanTerms struct {
	Name         string `json:"name" validate:"required" label_en:"Name"`
	DurationDays int32  `json:"durationDays" validate:"min=1,max=3650" label_en:"Duration days"`
	QuotaBytes   string `json:"quotaBytes" validate:"required,max=19" label_en:"Quota in bytes"`
	PoolKey      string `json:"poolKey" validate:"oneof=hk" label_en:"Pool key"`
}

func (in vpnPlanTerms) rpcTerms() (*v1.PlanTerms, error) {
	quota, err := strconv.ParseInt(in.QuotaBytes, 10, 64)
	if err != nil || quota <= 0 || strconv.FormatInt(quota, 10) != in.QuotaBytes {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "流量必须为正整数字节数")
	}
	return &v1.PlanTerms{Name: in.Name, DurationDays: in.DurationDays, QuotaBytes: quota, PoolKey: in.PoolKey}, nil
}

type vpnCreatePlan struct {
	vpnPlanTerms
	Code string `json:"code" validate:"required,min=2,max=32" label_en:"Code"`
}

func (*vpnCreatePlan) strictJSON() {}

type vpnPlanRevision struct {
	ID       snowflake.ID `json:"id" validate:"required" label_en:"ID"`
	Revision string       `json:"revision" validate:"required,max=19" label_en:"Revision"`
}

func (*vpnPlanRevision) strictJSON() {}

func (in vpnPlanRevision) rpcRevision() (*v1.PlanRevisionRequest, error) {
	revision, err := strconv.ParseInt(in.Revision, 10, 64)
	if err != nil || revision <= 0 || strconv.FormatInt(revision, 10) != in.Revision || in.ID <= 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "套餐 ID 或修订无效")
	}
	return &v1.PlanRevisionRequest{Id: in.ID.Int64(), Revision: revision}, nil
}

type vpnSaveDraft struct {
	vpnPlanTerms
	vpnPlanRevision
}

func (*vpnSaveDraft) strictJSON() {}

type vpnPlanVersionView struct {
	vpnPlanTerms
	ID          snowflake.ID `json:"id"`
	Number      int32        `json:"number"`
	PublishedAt string       `json:"publishedAt,omitempty"`
}

type vpnPlanView struct {
	ID        snowflake.ID        `json:"id"`
	Code      string              `json:"code"`
	State     string              `json:"state"`
	Revision  string              `json:"revision"`
	Published *vpnPlanVersionView `json:"published,omitempty"`
	Draft     *vpnPlanVersionView `json:"draft,omitempty"`
}

func handleListPlans(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanView, false, "无 VPN 套餐操作权限",
		HandleQueryToGRPC(nil, "", vpnPlansListRequest,
			vpnPlanRPC(s, false, v1.VPNServiceClient.ListPlans), vpnPlansPageVO))
}

func handleGetPlan(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanView, false, "无 VPN 套餐操作权限",
		HandleQueryToGRPC(nil, "", vpnPlanDetailRequest,
			vpnPlanRPC(s, false, v1.VPNServiceClient.GetPlan), vpnPlanVO))
}

func handleListPlanVersions(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanView, false, "无 VPN 套餐操作权限",
		HandleQueryToGRPC(nil, "", vpnPlanVersionsRequest,
			vpnPlanRPC(s, false, v1.VPNServiceClient.ListPlanVersions), vpnPlanVersionsPageVO))
}

func handleCreatePlan(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanCreate, false, "无 VPN 套餐操作权限",
		HandleJSONToGRPC(nil, "",
			func(_ context.Context, in *vpnCreatePlan) (*v1.CreatePlanRequest, error) {
				terms, err := in.rpcTerms()
				return &v1.CreatePlanRequest{Code: in.Code, Terms: terms}, err
			}, vpnPlanRPC(s, true, v1.VPNServiceClient.CreatePlan), vpnPlanVO))
}

func handleSavePlanDraft(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanEdit, false, "无 VPN 套餐操作权限",
		HandleJSONToGRPC(nil, "",
			func(_ context.Context, in *vpnSaveDraft) (*v1.SavePlanDraftRequest, error) {
				plan, err := in.rpcRevision()
				if err != nil {
					return nil, err
				}
				terms, err := in.rpcTerms()
				return &v1.SavePlanDraftRequest{Plan: plan, Terms: terms}, err
			}, vpnPlanRPC(s, true, v1.VPNServiceClient.SavePlanDraft), vpnPlanVO))
}

func handlePublishPlan(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanPublish, false, "无 VPN 套餐操作权限",
		HandleJSONToGRPC(nil, "", func(_ context.Context, in *vpnPlanRevision) (*v1.PlanRevisionRequest, error) {
			return in.rpcRevision()
		}, vpnPlanRPC(s, true, v1.VPNServiceClient.PublishPlan), vpnPlanVO))
}

func handleRetirePlan(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanRetire, false, "无 VPN 套餐操作权限",
		HandleJSONToGRPC(nil, "", func(_ context.Context, in *vpnPlanRevision) (*v1.PlanRevisionRequest, error) {
			return in.rpcRevision()
		}, vpnPlanRPC(s, true, v1.VPNServiceClient.RetirePlan), vpnPlanVO))
}

func vpnPlanVersionsPageVO(out *v1.ListPlanVersionsResponse) *response.IPage[*vpnPlanVersionView] {
	rows := make([]*vpnPlanVersionView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnPlanVersionVO(row))
	}
	return response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))
}

func vpnPlanRPC[Req, Resp any](s *svc.ServiceContext, write bool, call func(v1.VPNServiceClient, context.Context, *Req, ...grpc.CallOption) (*Resp, error)) func(context.Context, *Req, ...grpc.CallOption) (*Resp, error) {
	return func(ctx context.Context, req *Req, opts ...grpc.CallOption) (*Resp, error) {
		if write {
			opts = append(opts, rpc.WithoutRetry())
		}
		out, err := call(s.VPNClient, ctx, req, opts...)
		if err == nil && isClientNil(out) {
			err = status.Error(codes.Unavailable, "empty upstream")
		}
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			return nil, xerr.NewCodeError(xerr.ServiceUnavailable, "VPN 套餐目录暂不可用")
		case codes.AlreadyExists, codes.Aborted, codes.FailedPrecondition:
			return nil, xerr.NewCodeError(xerr.RequestParamError, status.Convert(err).Message())
		default:
			return out, err
		}
	}
}

func vpnPlansListRequest(r *http.Request) (*v1.ListPlansRequest, error) {
	query, err := vpnQuery(r, "current", "size")
	if err != nil {
		return nil, err
	}
	current, size, err := vpnPlanPage(query.Get("current"), query.Get("size"))
	return &v1.ListPlansRequest{Current: current, Size: size}, err
}

func vpnPlanDetailRequest(r *http.Request) (*v1.PlanIDRequest, error) {
	query, err := vpnQuery(r, "id")
	if err != nil {
		return nil, err
	}
	id, err := vpnPlanID(query.Get("id"))
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(r.Context(), strconv.FormatInt(id, 10), "")
	return &v1.PlanIDRequest{Id: id}, nil
}

func vpnPlanVersionsRequest(r *http.Request) (*v1.ListPlanVersionsRequest, error) {
	query, err := vpnQuery(r, "id", "current", "size")
	if err != nil {
		return nil, err
	}
	id, err := vpnPlanID(query.Get("id"))
	if err != nil {
		return nil, err
	}
	current, size, err := vpnPlanPage(query.Get("current"), query.Get("size"))
	if err != nil {
		return nil, err
	}
	auditlog.SetOperationMetadata(r.Context(), strconv.FormatInt(id, 10), "")
	return &v1.ListPlanVersionsRequest{Id: id, Current: current, Size: size}, nil
}

func vpnPlanID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
		return 0, xerr.NewCodeError(xerr.RequestParamError, "套餐 ID 无效")
	}
	return id, nil
}

func vpnPlanPage(current, size string) (int32, int32, error) {
	if current == "" {
		current = "1"
	}
	if size == "" {
		size = "10"
	}
	c, ce := strconv.ParseInt(current, 10, 32)
	s, se := strconv.ParseInt(size, 10, 32)
	if ce != nil || se != nil || c < 1 || c > 100000 || s < 1 || s > 50 {
		return 0, 0, xerr.NewCodeError(xerr.RequestParamError, "分页参数无效")
	}
	return int32(c), int32(s), nil
}

func vpnPlanVersionVO(in *v1.PlanVersion) *vpnPlanVersionView {
	if in == nil {
		return nil
	}
	terms := in.GetTerms()
	return &vpnPlanVersionView{
		ID: snowflake.ID(in.GetId()), Number: in.GetNumber(), PublishedAt: in.GetPublishedAt(),
		vpnPlanTerms: vpnPlanTerms{Name: terms.GetName(), DurationDays: terms.GetDurationDays(), QuotaBytes: strconv.FormatInt(terms.GetQuotaBytes(), 10), PoolKey: terms.GetPoolKey()},
	}
}

func vpnPlanVO(in *v1.PlanView) vpnPlanView {
	return vpnPlanView{
		ID: snowflake.ID(in.GetId()), Code: in.GetCode(), State: in.GetState(), Revision: strconv.FormatInt(in.GetRevision(), 10),
		Published: vpnPlanVersionVO(in.GetPublished()), Draft: vpnPlanVersionVO(in.GetDraft()),
	}
}

func vpnPlansPageVO(out *v1.ListPlansResponse) *response.IPage[vpnPlanView] {
	rows := make([]vpnPlanView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnPlanVO(row))
	}
	return response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))
}
