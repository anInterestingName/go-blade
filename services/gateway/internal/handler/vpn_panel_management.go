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

const vpnPanelPath = "/blade-vpn/panel"

type vpnPanelID struct {
	ID snowflake.ID `json:"id" validate:"required" label_en:"ID"`
}

func (*vpnPanelID) strictJSON() {}

type vpnPanelRevision struct {
	ID       snowflake.ID `json:"id"`
	Revision string       `json:"revision"`
}

func (*vpnPanelRevision) strictJSON() {}

type vpnPanelSave struct {
	vpnPanelRevision
	Key            string `json:"key"`
	Name           string `json:"name"`
	Origin         string `json:"origin"`
	Username       string `json:"username"`
	Password       string `json:"password"`
	Enabled        *bool  `json:"enabled"`
	CreateProtocol string `json:"createProtocol"`
}

func (*vpnPanelSave) strictJSON() {}

type vpnPanelConfigView struct {
	ID             snowflake.ID    `json:"id"`
	Revision       string          `json:"revision"`
	Key            string          `json:"key"`
	Name           string          `json:"name"`
	Origin         string          `json:"origin"`
	MaskedUsername string          `json:"maskedUsername,omitempty"`
	CredentialsSet bool            `json:"credentialsSet"`
	Enabled        bool            `json:"enabled"`
	CreateProtocol string          `json:"createProtocol,omitempty"`
	Probe          *vpnPanelStatus `json:"probe,omitempty"`
}

func handleListPanels(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelView, true, "无 VPN 面板操作权限",
		HandleQueryToGRPC(nil, "", vpnPanelListRequest,
			vpnPanelRPC(s, false, v1.VPNServiceClient.ListPanels), func(out *v1.ListPanelsResponse) *response.IPage[vpnPanelConfigView] {
				rows := make([]vpnPanelConfigView, 0, len(out.GetRecords()))
				for _, row := range out.GetRecords() {
					rows = append(rows, vpnPanelConfigVO(row))
				}
				return response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))
			}))
}

func handleGetPanel(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelView, true, "无 VPN 面板操作权限",
		HandleQueryToGRPC(nil, "", vpnPanelDetailRequest,
			vpnPanelRPC(s, false, v1.VPNServiceClient.GetPanel), vpnPanelConfigVO))
}

func handleSavePanel(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelEdit, true, "无 VPN 面板操作权限",
		HandleJSONToGRPC(nil, "", vpnPanelSaveRequest,
			vpnPanelRPC(s, true, v1.VPNServiceClient.SavePanel), vpnPanelConfigVO,
			func(_ http.ResponseWriter, r *http.Request, out *v1.PanelView) error {
				auditlog.SetOperationMetadata(r.Context(), strconv.FormatInt(out.GetId(), 10), "")
				return nil
			}))
}

func handleDeletePanel(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelEdit, true, "无 VPN 面板操作权限",
		HandleJSONToGRPC(nil, "", vpnPanelDeleteRequest,
			vpnPanelRPC(s, true, v1.VPNServiceClient.DeletePanel), vpnPanelConfigVO))
}

func handleProbePanel(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelProbe, true, "无 VPN 面板操作权限",
		HandleJSONToGRPC(nil, "",
			func(ctx context.Context, in *vpnPanelID) (*v1.PanelIDRequest, error) {
				if in.ID <= 0 {
					return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
				}
				auditlog.SetOperationMetadata(ctx, strconv.FormatInt(in.ID.Int64(), 10), "")
				return &v1.PanelIDRequest{Id: in.ID.Int64()}, nil
			}, vpnPanelRPC(s, true, v1.VPNServiceClient.ProbePanel), vpnPanelConfigVO))
}

func vpnPanelRPC[Req, Resp any](s *svc.ServiceContext, write bool, call func(v1.VPNServiceClient, context.Context, *Req, ...grpc.CallOption) (*Resp, error)) func(context.Context, *Req, ...grpc.CallOption) (*Resp, error) {
	return func(ctx context.Context, req *Req, opts ...grpc.CallOption) (*Resp, error) {
		if write {
			opts = append(opts, rpc.WithoutRetry())
		}
		out, err := call(s.VPNClient, ctx, req, opts...)
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			return nil, xerr.NewCodeError(xerr.ServiceUnavailable, "VPN 面板管理暂不可用")
		case codes.AlreadyExists, codes.Aborted, codes.FailedPrecondition:
			return nil, xerr.NewCodeError(xerr.RequestParamError, status.Convert(err).Message())
		case codes.Internal, codes.Unknown, codes.DataLoss:
			return nil, status.Error(codes.Internal, "VPN 面板管理内部错误")
		default:
			return out, err
		}
	}
}

func vpnPanelListRequest(r *http.Request) (*v1.ListPanelsRequest, error) {
	query, err := vpnQuery(r, "current", "size")
	if err != nil {
		return nil, err
	}
	current, size, err := vpnPlanPage(query.Get("current"), query.Get("size"))
	return &v1.ListPanelsRequest{Current: current, Size: size}, err
}

func vpnPanelDetailRequest(r *http.Request) (*v1.PanelIDRequest, error) {
	query, err := vpnQuery(r, "id")
	if err != nil {
		return nil, err
	}
	id, err := strconv.ParseInt(query.Get("id"), 10, 64)
	if err != nil || id <= 0 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
	}
	return &v1.PanelIDRequest{Id: id}, nil
}

func vpnPanelDeleteRequest(ctx context.Context, in *vpnPanelRevision) (*v1.PanelRevisionRequest, error) {
	revision, err := strconv.ParseInt(in.Revision, 10, 64)
	if in.ID <= 0 || revision <= 0 || err != nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 或修订无效")
	}
	auditlog.SetOperationMetadata(ctx, strconv.FormatInt(in.ID.Int64(), 10), "")
	return &v1.PanelRevisionRequest{Id: in.ID.Int64(), Revision: revision}, nil
}

func vpnPanelSaveRequest(ctx context.Context, in *vpnPanelSave) (*v1.SavePanelRequest, error) {
	if in.Enabled == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "请选择启停状态")
	}
	var revision int64
	if in.ID != 0 || in.Revision != "" {
		target, err := vpnPanelDeleteRequest(ctx, &in.vpnPanelRevision)
		if err != nil {
			return nil, err
		}
		revision = target.Revision
	}
	return &v1.SavePanelRequest{Id: in.ID.Int64(), Revision: revision, Key: in.Key, Name: in.Name,
		Origin: in.Origin, Username: in.Username, Password: in.Password, Enabled: *in.Enabled, CreateProtocol: in.CreateProtocol}, nil
}

func vpnPanelConfigVO(in *v1.PanelView) vpnPanelConfigView {
	view := vpnPanelConfigView{
		ID: snowflake.ID(in.GetId()), Revision: strconv.FormatInt(in.GetRevision(), 10), Key: in.GetKey(),
		Name: in.GetName(), Origin: in.GetOrigin(), MaskedUsername: in.GetMaskedUsername(),
		CredentialsSet: in.GetCredentialsSet(), Enabled: in.GetEnabled(), CreateProtocol: in.GetCreateProtocol(),
	}
	if in.GetProbe() != nil {
		probe := vpnPanelView(in.GetProbe())
		view.Probe = &probe
	}
	return view
}
