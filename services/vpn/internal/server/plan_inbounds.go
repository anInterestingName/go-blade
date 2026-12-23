// Package server 实现 VPN 套餐与订阅的节点权益。
package server

import (
	"context"
	"sort"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type planInboundNode struct {
	ID  snowflake.ID `json:"id"`
	Tag string       `json:"tag"`
}

type planInboundScope struct {
	PanelID  snowflake.ID      `json:"panelId"`
	Protocol string            `json:"protocol"`
	Nodes    []planInboundNode `json:"nodes"`
}

func (scope *planInboundScope) view() *v1.PlanInboundScope {
	if scope == nil {
		return nil
	}
	out := &v1.PlanInboundScope{PanelId: scope.PanelID.Int64(), Protocol: scope.Protocol}
	for _, node := range scope.Nodes {
		out.Nodes = append(out.Nodes, &v1.PlanInboundNode{Id: node.ID.Int64(), Tag: node.Tag})
	}
	return out
}

func inboundPanelQuery(db *gorm.DB, plan catalogPlan) *gorm.DB {
	return provisionableBindings(db, plan.TenantID).Where("b.plan_id = ?", plan.ID)
}

// ListPlanInboundOptions 返回当前租户套餐已经启用的面板及可选节点。
func (s *Server) ListPlanInboundOptions(ctx context.Context, req *v1.PlanIDRequest) (*v1.PlanInboundOptions, error) {
	db, _, err := s.planAccess(ctx, v1.PermissionPlanEdit)
	if err != nil {
		return nil, err
	}
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "套餐 ID 无效")
	}
	var plan catalogPlan
	if err := planRows(db, tenant.FromTenant(ctx)).Select("id", "tenant_id").Where("id = ?", req.GetId()).Take(&plan).Error; err != nil {
		return nil, planDBError(err)
	}
	var panels []panelRow
	if err := inboundPanelQuery(db, plan).Select("h.id, h.name, h.create_protocol, h.inbound_sync_ok").Order("h.id").Find(&panels).Error; err != nil {
		return nil, planDBError(err)
	}
	out := &v1.PlanInboundOptions{}
	for _, panel := range panels {
		scope := &v1.PlanInboundScope{PanelId: panel.ID.Int64(), Protocol: panel.CreateProtocol}
		if panel.InboundSyncOK {
			var records []panelInbound
			if err := panelInbounds(ctx, db, panel.ID).Where("protocol = ? AND missing = ? AND status = ?",
				panel.CreateProtocol, false, inboundPublished).Order("tag").Find(&records).Error; err != nil {
				return nil, planDBError(err)
			}
			for _, row := range records {
				scope.Nodes = append(scope.Nodes, &v1.PlanInboundNode{Id: row.ID.Int64(), Tag: row.Tag})
			}
		}
		out.Panels = append(out.Panels, &v1.PlanInboundPanel{Name: panel.Name, Synced: panel.InboundSyncOK, Scope: scope})
	}
	return out, nil
}

func (plan catalogPlan) draftInboundScope(tx *gorm.DB, selection *v1.PlanInboundSelection) (*planInboundScope, error) {
	if selection == nil {
		if plan.Draft != nil {
			return plan.Draft.InboundScope, nil
		}
		if plan.Published != nil {
			return plan.Published.InboundScope, nil
		}
		return nil, nil
	}
	if selection.GetPanelId() <= 0 || len(selection.GetInboundIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "请选择面板及至少一个入站")
	}
	ids := make(map[int64]struct{}, len(selection.InboundIds))
	for _, id := range selection.InboundIds {
		if _, exists := ids[id]; id <= 0 || exists {
			return nil, status.Error(codes.InvalidArgument, "入站 ID 无效或重复")
		}
		ids[id] = struct{}{}
	}
	panel, err := plan.lockInboundPanel(tx, snowflake.ID(selection.PanelId))
	if err != nil {
		return nil, err
	}
	return selectedInboundScope(tx.Statement.Context, tx, panel, selection.InboundIds)
}

func (plan catalogPlan) lockInboundPanel(tx *gorm.DB, panelID snowflake.ID) (panelRow, error) {
	ctx := tx.Statement.Context
	var bindingCount int64
	if err := exactVPNTenant(tx.Model(&panelPlanBinding{}), "tenant_id", plan.TenantID).
		Where("plan_id = ? AND panel_id = ? AND status = ?", plan.ID, panelID, bindingEnabled).Count(&bindingCount).Error; err != nil {
		return panelRow{}, err
	}
	if bindingCount != 1 {
		return panelRow{}, status.Error(codes.FailedPrecondition, "所选面板未启用此套餐绑定")
	}
	panel, err := loadPanelShare(ctx, tx, panelID.Int64(), "")
	if err != nil {
		return panel, err
	}
	if panel.Status != 1 || panel.CreateProtocol == "" {
		return panel, status.Error(codes.FailedPrecondition, "所选面板未启用或未配置开户协议")
	}
	return panel, nil
}

func selectedInboundScope(ctx context.Context, tx *gorm.DB, panel panelRow, ids []int64) (*planInboundScope, error) {
	if !panel.InboundSyncOK {
		return nil, status.Error(codes.FailedPrecondition, "面板入站目录需要刷新")
	}
	var rows []panelInbound
	if err := panelInbounds(ctx, tx, panel.ID).Where("id IN ?", ids).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) != len(ids) {
		return nil, status.Error(codes.FailedPrecondition, "入站不属于所选面板或已不存在")
	}
	scope := &planInboundScope{PanelID: panel.ID, Protocol: panel.CreateProtocol}
	for _, row := range rows {
		switch {
		case row.Protocol != panel.CreateProtocol:
			return nil, status.Error(codes.FailedPrecondition, "入站与面板开户协议不匹配")
		case row.Missing:
			return nil, status.Error(codes.FailedPrecondition, "所选入站已缺失")
		case row.Status != inboundPublished:
			return nil, status.Error(codes.FailedPrecondition, "所选入站尚未上架")
		}
		scope.Nodes = append(scope.Nodes, planInboundNode{ID: row.ID, Tag: row.Tag})
	}
	sort.Slice(scope.Nodes, func(i, j int) bool { return scope.Nodes[i].Tag < scope.Nodes[j].Tag })
	return scope, nil
}

func validateInboundScope(ctx context.Context, tx *gorm.DB, panel panelRow, scope *planInboundScope) error {
	if scope == nil || len(scope.Nodes) == 0 {
		return status.Error(codes.FailedPrecondition, "发布前请选择至少一个已上架入站")
	}
	if scope.PanelID != panel.ID || scope.Protocol != panel.CreateProtocol {
		return status.Error(codes.FailedPrecondition, "入站与所选面板或开户协议不匹配")
	}
	ids := make([]int64, 0, len(scope.Nodes))
	for _, node := range scope.Nodes {
		ids = append(ids, node.ID.Int64())
	}
	current, err := selectedInboundScope(ctx, tx, panel, ids)
	if err != nil {
		return err
	}
	for i, node := range current.Nodes {
		if node != scope.Nodes[i] {
			return status.Error(codes.FailedPrecondition, "入站目录已变化，请重新选择")
		}
	}
	return nil
}
