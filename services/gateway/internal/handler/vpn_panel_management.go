package handler

import (
	"context"
	"net/http"
	"strconv"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

type vpnPanelStatusCountsVO struct {
	All       int64 `json:"all"`
	Connected int64 `json:"connected"`
	Alert     int64 `json:"alert"`
	Disabled  int64 `json:"disabled"`
}

type vpnPanelPageVO struct {
	Records      []vpnPanelConfigView    `json:"records"`
	Total        int64                   `json:"total"`
	Size         int64                   `json:"size"`
	Current      int64                   `json:"current"`
	Pages        int64                   `json:"pages"`
	StatusCounts *vpnPanelStatusCountsVO `json:"statusCounts,omitempty"`
}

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

func listPanelsBeforeInvoke(_ context.Context, r *http.Request, req *v1.ListPanelsRequest) error {
	current, size, err := vpnPlanPageApply(r, req.GetCurrent(), req.GetSize())
	if err != nil {
		return err
	}
	req.Current = current
	req.Size = size
	return nil
}

func vpnPanelsPageVO(out *v1.ListPanelsResponse) any {
	rows := make([]vpnPanelConfigView, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnPanelConfigViewFromProto(row))
	}
	size := int64(out.GetSize())
	var pages int64
	if size > 0 {
		pages = (out.GetTotal() + size - 1) / size
	}
	page := &vpnPanelPageVO{
		Records: rows,
		Total:   out.GetTotal(),
		Size:    size,
		Current: int64(out.GetCurrent()),
		Pages:   pages,
	}
	if sc := out.GetStatusCounts(); sc != nil {
		page.StatusCounts = &vpnPanelStatusCountsVO{
			All:       sc.GetAll(),
			Connected: sc.GetConnected(),
			Alert:     sc.GetAlert(),
			Disabled:  sc.GetDisabled(),
		}
	}
	return page
}

func panelIDBeforeInvoke(_ context.Context, _ *http.Request, req *v1.PanelIDRequest) error {
	if req.GetId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "面板 ID 无效")
	}
	return nil
}

func handleSavePanel(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, "", true, "无 VPN 面板操作权限",
		HandleJSONToGRPC(nil, "", vpnPanelSaveRequest,
			callVPNRPC(s, true, vpnPanelRPCErrOpts, v1.VPNServiceClient.SavePanel), vpnPanelConfigViewFromProto,
			func(_ http.ResponseWriter, r *http.Request, out *v1.PanelView) error {
				auditlog.SetOperationMetadata(r.Context(), strconv.FormatInt(out.GetId(), 10), "")
				return nil
			}))
}

func deletePanelBeforeInvoke(_ context.Context, _ *http.Request, req *v1.PanelRevisionRequest) error {
	if req.GetId() <= 0 || req.GetRevision() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "面板 ID 或修订无效")
	}
	return nil
}

func vpnPanelConfigVO(in *v1.PanelView) any {
	return vpnPanelConfigViewFromProto(in)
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

func vpnPanelConfigViewFromProto(in *v1.PanelView) vpnPanelConfigView {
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
