package handler

import (
	"context"
	"net/http"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
)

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

func panelTenantPageBeforeInvoke(_ context.Context, r *http.Request, req *v1.PanelTenantPageRequest) error {
	if req.GetPanelId() <= 0 || req.GetTenantId() == "" || utf8.RuneCountInString(req.GetTenantId()) > 12 {
		return xerr.NewCodeError(xerr.RequestParamError, "面板 ID 或目标租户无效")
	}
	current, size, err := vpnPlanPageApply(r, req.GetCurrent(), req.GetSize())
	if err != nil {
		return err
	}
	req.Current = current
	req.Size = size
	return nil
}

func listPanelPlanBindingsVO(out *v1.ListPanelPlanBindingsResponse) any {
	rows := make([]vpnPanelPlanBinding, 0, len(out.GetRecords()))
	for _, row := range out.GetRecords() {
		rows = append(rows, vpnPanelPlanBindingFromProto(row))
	}
	return response.NewIPage(rows, out.GetTotal(), int64(out.GetCurrent()), int64(out.GetSize()))
}

func setPanelPlanBindingBeforeInvoke(_ context.Context, _ *http.Request, req *v1.SetPanelPlanBindingRequest) error {
	if req.GetPanelId() <= 0 || req.GetPlanId() <= 0 || req.GetTenantId() == "" || utf8.RuneCountInString(req.GetTenantId()) > 12 {
		return xerr.NewCodeError(xerr.RequestParamError, "面板 ID、套餐 ID 或绑定状态无效")
	}
	return nil
}

func vpnPanelPlanBindingVO(row *v1.PanelPlanBinding) any {
	return vpnPanelPlanBindingFromProto(row)
}

func listProvisioningPanelsBeforeInvoke(_ context.Context, _ *http.Request, req *v1.ProvisioningPanelsRequest) error {
	if req.GetPlanId() <= 0 || req.GetVersionId() <= 0 {
		return xerr.NewCodeError(xerr.RequestParamError, "套餐或版本 ID 无效")
	}
	return nil
}

func listProvisioningPanelsVO(out *v1.ProvisioningPanelsResponse) any {
	rows := make([]vpnProvisioningPanel, 0, len(out.GetPanels()))
	for _, row := range out.GetPanels() {
		rows = append(rows, vpnProvisioningPanel{ID: snowflake.ID(row.GetId()), Key: row.GetKey(), Name: row.GetName()})
	}
	return rows
}

func vpnPanelPlanBindingFromProto(row *v1.PanelPlanBinding) vpnPanelPlanBinding {
	return vpnPanelPlanBinding{
		PanelID: snowflake.ID(row.GetPanelId()), PlanID: snowflake.ID(row.GetPlanId()), TenantID: row.GetTenantId(),
		PlanCode: row.GetPlanCode(), PlanName: row.GetPlanName(), PlanState: row.GetPlanState(), Enabled: row.GetEnabled(),
		DefaultForNew: row.GetDefaultForNew(),
	}
}
