package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	bindingEnabled  int16 = 1
	bindingDisabled int16 = 2
)

type panelPlanBinding struct {
	PanelID    snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	PlanID     snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	TenantID   string       `gorm:"primaryKey"`
	CreateUser snowflake.ID
	CreateDept snowflake.ID
	CreateTime time.Time
	UpdateUser snowflake.ID
	UpdateTime time.Time
	Status     int16
}

// TableName 返回租户套餐与平台面板的关系表。
func (panelPlanBinding) TableName() string { return "blade_vpn_panel_plan" }

func backfillHKPanelPlans(ctx context.Context, tx *gorm.DB, panelID snowflake.ID) error {
	// 仅读取已知 HK 的历史记录，复合外键保证套餐归属，重复执行保留既有启停状态。
	return tx.WithContext(ctx).Exec(`
		INSERT INTO blade_vpn_panel_plan (panel_id,plan_id,tenant_id,create_time,update_time,status)
		SELECT ?,p.id,p.tenant_id,date_trunc('milliseconds', statement_timestamp() AT TIME ZONE 'UTC'),
			date_trunc('milliseconds', statement_timestamp() AT TIME ZONE 'UTC'),1
		FROM blade_vpn_plan p
		WHERE p.is_deleted=0
		AND EXISTS (SELECT 1 FROM blade_vpn_plan_version v WHERE v.tenant_id=p.tenant_id AND v.plan_id=p.id AND v.pool_key='hk')
		ON CONFLICT (panel_id, tenant_id, plan_id) DO NOTHING`, panelID).Error
}

func checkPanelPlanReferences(ctx context.Context, tx *gorm.DB, key string) error {
	// 面板锁由调用方持有。只有启用的绑定阻止删除，停用记录随套餐保留。
	var count int64
	err := tx.WithContext(ctx).Table("blade_vpn_panel_plan AS b").
		Joins("JOIN blade_vpn_panel AS h ON h.id = b.panel_id AND h.is_deleted = 0").
		Where("h.panel_key = ? AND b.status = ?", key, bindingEnabled).Count(&count).Error
	if err != nil {
		return err
	}
	if count > 0 {
		return status.Error(codes.FailedPrecondition, "面板仍有启用的套餐绑定")
	}
	return nil
}

func (s *Server) panelBindingDB(ctx context.Context, permission, tid string, panelID int64) (*gorm.DB, *systemv1.ResolveBusinessAccessResponse, error) {
	if !tenant.IsValidTenantID(tid) || panelID <= 0 {
		return nil, nil, status.Error(codes.InvalidArgument, "面板 ID 或目标租户无效")
	}
	_, actor, err := s.authorizePanel(ctx, permission, tid)
	if err != nil {
		return nil, nil, err
	}
	if s.panels == nil || s.inventoryOff {
		return nil, nil, status.Error(codes.Unavailable, "面板套餐绑定未启用")
	}
	scoped := database.WithDataScope(tenant.WithTenant(ctx, tid), database.DataScope{Type: database.DataScopeAll})
	return s.db.WithContext(database.WithSensitiveSQL(scoped)), actor, nil
}

// ListPanelPlanBindings 分页查询面板在指定租户配置的绑定。
func (s *Server) ListPanelPlanBindings(ctx context.Context, req *v1.PanelTenantPageRequest) (*v1.ListPanelPlanBindingsResponse, error) {
	db, _, err := s.panelBindingDB(ctx, v1.PermissionPanelPlanView, req.GetTenantId(), req.GetPanelId())
	if err != nil {
		return nil, err
	}
	current, size, err := catalogPage(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	var rows []struct {
		PanelID       snowflake.ID
		PlanID        snowflake.ID
		PlanCode      string
		PlanName      string
		Status        int16
		PlanStatus    int16
		DefaultForNew bool
	}
	out := &v1.ListPanelPlanBindingsResponse{Current: int32(current), Size: int32(size)}
	err = db.Transaction(func(tx *gorm.DB) error {
		if _, err := loadPanel(ctx, tx, req.GetPanelId(), "", false); err != nil {
			return err
		}
		query := tx.Table("blade_vpn_panel_plan AS b").
			Joins("JOIN blade_vpn_plan AS p ON p.tenant_id = b.tenant_id AND p.id = b.plan_id AND p.is_deleted = 0").
			Where("b.panel_id = ? AND b.tenant_id = ?", req.GetPanelId(), req.GetTenantId())
		if err := query.Count(&out.Total).Error; err != nil {
			return err
		}
		return query.
			Joins("LEFT JOIN blade_vpn_plan_version AS v ON v.tenant_id = p.tenant_id AND v.plan_id = p.id AND v.id = COALESCE(p.published_version_id,p.draft_version_id)").
			Select("b.panel_id,b.plan_id,p.code AS plan_code,COALESCE(v.name,'') AS plan_name,b.status,p.status AS plan_status,COALESCE(p.default_panel_id = b.panel_id AND b.status = 1,FALSE) AS default_for_new").
			Order("b.plan_id DESC").Limit(size).Offset((current - 1) * size).Scan(&rows).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	for _, row := range rows {
		out.Records = append(out.Records, &v1.PanelPlanBinding{
			PanelId: row.PanelID.Int64(), TenantId: req.GetTenantId(), PlanId: row.PlanID.Int64(), PlanCode: row.PlanCode,
			PlanName: row.PlanName, PlanState: planState(row.PlanStatus), Enabled: row.Status == bindingEnabled, DefaultForNew: row.DefaultForNew,
		})
	}
	return out, nil
}

// ListPanelBindablePlans 查询目标租户中可配置绑定的套餐。
func (s *Server) ListPanelBindablePlans(ctx context.Context, req *v1.PanelTenantPageRequest) (*v1.ListPlansResponse, error) {
	db, _, err := s.panelBindingDB(ctx, v1.PermissionPanelPlanView, req.GetTenantId(), req.GetPanelId())
	if err != nil {
		return nil, err
	}
	current, size, err := catalogPage(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	var rows []catalogPlan
	out := &v1.ListPlansResponse{Current: int32(current), Size: int32(size)}
	err = db.Transaction(func(tx *gorm.DB) error {
		if _, err := loadPanel(ctx, tx, req.GetPanelId(), "", false); err != nil {
			return err
		}
		tid := req.GetTenantId()
		if err := planRows(tx, tid).Where("status IN ?", []int16{planDraft, planPublished}).Count(&out.Total).Error; err != nil {
			return err
		}
		return planWithVersions(tx, tid).Where("status IN ?", []int16{planDraft, planPublished}).
			Order("id DESC").Limit(size).Offset((current - 1) * size).Find(&rows).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	for _, row := range rows {
		out.Records = append(out.Records, row.view())
	}
	return out, nil
}

// SetPanelPlanBinding 幂等设置一个组合的启停状态，保留历史关系与创建信息。
func (s *Server) SetPanelPlanBinding(ctx context.Context, req *v1.SetPanelPlanBindingRequest) (*v1.PanelPlanBinding, error) {
	db, actor, err := s.panelBindingDB(ctx, v1.PermissionPanelPlanEdit, req.GetTenantId(), req.GetPanelId())
	if err != nil {
		return nil, err
	}
	if req.GetPlanId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "套餐 ID 无效")
	}
	if req.GetDefaultForNew() && !req.GetEnabled() {
		return nil, status.Error(codes.InvalidArgument, "默认面板必须启用绑定")
	}
	var plan catalogPlan
	tid := req.GetTenantId()
	desired := bindingDisabled
	if req.GetEnabled() {
		desired = bindingEnabled
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		// 统一锁序为 plan(U) -> panel(U)，与 provisioningRoute 的 plan -> panel 顺序保持一致，消除反向锁序死锁。
		if err := planWithVersions(tx, tid).Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", req.GetPlanId()).Take(&plan).Error; err != nil {
			return err
		}
		panel, err := loadPanel(ctx, tx, req.GetPanelId(), "", true)
		if err != nil {
			return err
		}
		if req.GetEnabled() && (panel.Status != 1 || plan.Status == planRetired) {
			return status.Error(codes.FailedPrecondition, "面板已停用或套餐已停售")
		}
		if req.GetDefaultForNew() && panel.CreateProtocol == "" {
			return status.Error(codes.FailedPrecondition, "默认面板需要配置创建协议")
		}
		key := "panel_id = ? AND tenant_id = ? AND plan_id = ?"
		var binding panelPlanBinding
		now := time.Now().UTC().Truncate(time.Millisecond)
		actorID := snowflake.ID(actor.GetUserId())
		bindings := tx.Model(&panelPlanBinding{}).Where(key, panel.ID, tid, plan.ID)
		err = bindings.Take(&binding).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if desired == bindingDisabled {
				return status.Error(codes.NotFound, "套餐绑定不存在")
			}
			err = tx.Create(&panelPlanBinding{
				PanelID: panel.ID, PlanID: plan.ID, TenantID: tid, Status: desired,
				CreateUser: actorID, CreateDept: snowflake.ID(actor.GetDeptId()), CreateTime: now, UpdateUser: actorID, UpdateTime: now,
			}).Error
		} else if err == nil && binding.Status != desired {
			err = tx.Model(&panelPlanBinding{}).Where(key, panel.ID, tid, plan.ID).Updates(map[string]any{
				"status": desired, "update_user": actorID, "update_time": now,
			}).Error
		}
		if err != nil {
			return err
		}
		isDefault := plan.DefaultPanelID != nil && *plan.DefaultPanelID == panel.ID
		switch {
		case req.GetDefaultForNew() && !isDefault:
			plan.DefaultPanelID = &panel.ID
		case isDefault && (!req.GetEnabled() || (req.DefaultForNew != nil && !req.GetDefaultForNew())):
			plan.DefaultPanelID = nil
		default:
			return nil
		}
		return tx.Exec("UPDATE blade_vpn_plan SET default_panel_id = ?, update_user = ?, update_time = ? WHERE tenant_id = ? AND id = ? AND is_deleted = 0",
			plan.DefaultPanelID, actorID, now, tid, plan.ID).Error
	})
	if err != nil {
		return nil, planDBError(err)
	}
	name := ""
	if plan.Published != nil {
		name = plan.Published.Name
	} else if plan.Draft != nil {
		name = plan.Draft.Name
	}
	return &v1.PanelPlanBinding{
		PanelId: req.GetPanelId(), TenantId: tid, PlanId: plan.ID.Int64(), PlanCode: plan.Code, PlanName: name,
		PlanState: planState(plan.Status), Enabled: desired == bindingEnabled,
		DefaultForNew: plan.DefaultPanelID != nil && plan.DefaultPanelID.Int64() == req.GetPanelId(),
	}, nil
}

// ListProvisioningPanels 返回租户套餐版本可用于新开通的脱敏候选。
func (s *Server) ListProvisioningPanels(ctx context.Context, req *v1.ProvisioningPanelsRequest) (*v1.ProvisioningPanelsResponse, error) {
	db, _, err := s.planAccess(ctx, v1.PermissionPlanView)
	if err != nil {
		return nil, err
	}
	if s.panels == nil {
		return nil, status.Error(codes.Unavailable, "面板套餐绑定未启用")
	}
	if req.GetPlanId() <= 0 || req.GetVersionId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "套餐或版本 ID 无效")
	}
	var rows []panelRow
	tid := tenant.FromTenant(ctx)
	err = db.Transaction(func(tx *gorm.DB) error {
		var plan catalogPlan
		if err := planRows(tx, tid).Select("id", "status").Where("id = ?", req.GetPlanId()).Take(&plan).Error; err != nil {
			return err
		}
		var version catalogVersion
		if err := tx.Model(&catalogVersion{}).Select("id", "published_at", "inbound_scope").
			Where("tenant_id = ? AND plan_id = ? AND id = ?", tid, plan.ID, req.GetVersionId()).Take(&version).Error; err != nil {
			return err
		}
		if version.PublishedAt == nil || plan.Status != planPublished {
			return status.Error(codes.FailedPrecondition, "套餐版本尚未发布或套餐已停售")
		}
		query := tx.Table("blade_vpn_panel_plan AS b").
			Joins("JOIN blade_vpn_panel AS h ON h.id = b.panel_id AND h.status = 1 AND h.is_deleted = 0").
			Where("b.tenant_id = ? AND b.status = ?", tid, bindingEnabled)
		if s.subscriptionsEnabled {
			query = provisionableBindings(tx, tid)
		}
		query = query.Where("b.plan_id = ?", plan.ID)
		if version.InboundScope != nil {
			query = query.Where("b.panel_id = ?", version.InboundScope.PanelID)
		}
		if err := query.Select("h.id,h.panel_key,h.name,h.create_protocol,h.inbound_sync_ok").Order("h.panel_key ASC").Scan(&rows).Error; err != nil {
			return err
		}
		if version.InboundScope != nil && len(rows) == 1 {
			return validateInboundScope(ctx, tx, rows[0], version.InboundScope)
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	out := &v1.ProvisioningPanelsResponse{}
	for _, row := range rows {
		out.Panels = append(out.Panels, &v1.ProvisioningPanel{Id: row.ID.Int64(), Key: row.PanelKey, Name: row.Name})
	}
	return out, nil
}
