package handler

import (
	"context"
	"net/http"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
)

type vpnPanelPlanChange struct {
	PanelID       snowflake.ID `json:"panelId" validate:"required" label_en:"Panel ID"`
	PlanID        snowflake.ID `json:"planId" validate:"required" label_en:"Plan ID"`
	TenantID      string       `json:"tenantId" validate:"required,max=12" label_en:"Tenant ID"`
	Enabled       *bool        `json:"enabled"`
	DefaultForNew *bool        `json:"defaultForNew,omitempty"`
}

func (*vpnPanelPlanChange) strictJSON() {}

type vpnPanelPlanBinding struct {
	PanelID       snowflake.ID `json:"panelId"`
	PlanID        snowflake.ID `json:"planId"`
	TenantID      string       `json:"tenantId"`
	PlanCode      string       `json:"planCode"`
	PlanName      string       `json:"planName"`
	PlanState     string       `json:"planState"`
	Enabled       bool         `json:"enabled"`
	DefaultForNew bool         `json:"defaultForNew"`
}

type vpnProvisioningPanel struct {
	ID   snowflake.ID `json:"id"`
	Key  string       `json:"key"`
	Name string       `json:"name"`
}

func handleListPanelPlanBindings(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelPlanView, true, "无面板套餐绑定操作权限",
		HandleQueryToGRPC(nil, "", vpnPanelTenantPage,
			vpnPlanRPC(s, false, v1.VPNServiceClient.ListPanelPlanBindings),
			func(out *v1.ListPanelPlanBindingsResponse) *response.IPage[vpnPanelPlanBinding] {
				rows := make([]vpnPanelPlanBinding, 0, len(out.GetRecords()))
				for _, row := range out.GetRecords() {
					rows = append(rows, vpnPanelPlanBindingVO(row))
				}
				return response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))
			}))
}

func handleListPanelBindablePlans(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelPlanView, true, "无面板套餐绑定操作权限",
		HandleQueryToGRPC(nil, "", vpnPanelTenantPage, vpnPlanRPC(s, false, v1.VPNServiceClient.ListPanelBindablePlans), vpnPlansPageVO))
}

func handleSetPanelPlanBinding(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPanelPlanEdit, true, "无面板套餐绑定操作权限",
		HandleJSONToGRPC(nil, "", vpnPanelPlanChangeRequest, vpnPlanRPC(s, true, v1.VPNServiceClient.SetPanelPlanBinding), vpnPanelPlanBindingVO))
}

func handleListProvisioningPanels(s *svc.ServiceContext) http.HandlerFunc {
	return requireVPNPermission(s, v1.PermissionPlanView, false, "无 VPN 套餐查看权限",
		HandleQueryToGRPC(nil, "", vpnProvisioningPanelsRequest, vpnPlanRPC(s, false, v1.VPNServiceClient.ListProvisioningPanels),
			func(out *v1.ProvisioningPanelsResponse) []vpnProvisioningPanel {
				rows := make([]vpnProvisioningPanel, 0, len(out.GetPanels()))
				for _, row := range out.GetPanels() {
					rows = append(rows, vpnProvisioningPanel{ID: snowflake.ID(row.GetId()), Key: row.GetKey(), Name: row.GetName()})
				}
				return rows
			}))
}

func vpnPanelTenantPage(r *http.Request) (*v1.PanelTenantPageRequest, error) {
	query, err := vpnQuery(r, "panelId", "tenantId", "current", "size")
	if err != nil {
		return nil, err
	}
	panelID, err := vpnPlanID(query.Get("panelId"))
	if err != nil || query.Get("tenantId") == "" || len(query.Get("tenantId")) > 12 {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID 或目标租户无效")
	}
	current, size, err := vpnPlanPage(query.Get("current"), query.Get("size"))
	return &v1.PanelTenantPageRequest{PanelId: panelID, TenantId: query.Get("tenantId"), Current: current, Size: size}, err
}

func vpnProvisioningPanelsRequest(r *http.Request) (*v1.ProvisioningPanelsRequest, error) {
	query, err := vpnQuery(r, "planId", "versionId")
	if err != nil {
		return nil, err
	}
	planID, err := vpnPlanID(query.Get("planId"))
	if err != nil {
		return nil, err
	}
	versionID, err := vpnPlanID(query.Get("versionId"))
	return &v1.ProvisioningPanelsRequest{PlanId: planID, VersionId: versionID}, err
}

func vpnPanelPlanChangeRequest(_ context.Context, in *vpnPanelPlanChange) (*v1.SetPanelPlanBindingRequest, error) {
	if in.PanelID <= 0 || in.PlanID <= 0 || in.Enabled == nil {
		return nil, xerr.NewCodeError(xerr.RequestParamError, "面板 ID、套餐 ID 或绑定状态无效")
	}
	return &v1.SetPanelPlanBindingRequest{PanelId: in.PanelID.Int64(), PlanId: in.PlanID.Int64(), TenantId: in.TenantID, Enabled: *in.Enabled, DefaultForNew: in.DefaultForNew}, nil
}

func vpnPanelPlanBindingVO(row *v1.PanelPlanBinding) vpnPanelPlanBinding {
	return vpnPanelPlanBinding{
		PanelID: snowflake.ID(row.GetPanelId()), PlanID: snowflake.ID(row.GetPlanId()), TenantID: row.GetTenantId(),
		PlanCode: row.GetPlanCode(), PlanName: row.GetPlanName(), PlanState: row.GetPlanState(), Enabled: row.GetEnabled(),
		DefaultForNew: row.GetDefaultForNew(),
	}
}
