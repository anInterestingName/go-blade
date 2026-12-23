package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	planDraft int16 = iota + 1
	planPublished
	planRetired
)

var planCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,31}$`)

type catalogPlan struct {
	ID                 snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	Code               string
	Tier               int32
	PublishedVersionID *snowflake.ID
	DraftVersionID     *snowflake.ID
	DefaultPanelID     *snowflake.ID `gorm:"->"`
	Revision           int64
	TenantID           string
	CreateUser         snowflake.ID
	CreateDept         snowflake.ID
	CreateTime         time.Time
	UpdateUser         snowflake.ID
	UpdateTime         time.Time
	Status             int16
	IsDeleted          int16
	// 仅用于 GORM Preload 关联查询拼装，不在数据库创建任何外键约束。
	Published *catalogVersion `gorm:"foreignKey:PublishedVersionID;references:ID"`
	Draft     *catalogVersion `gorm:"foreignKey:DraftVersionID;references:ID"`
}

// TableName 返回套餐目录表名。
func (catalogPlan) TableName() string { return "blade_vpn_plan" }

type catalogVersion struct {
	ID           snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	PlanID       snowflake.ID
	VersionNo    int32
	Name         string
	DurationDays int32
	QuotaBytes   int64
	PoolKey      string
	Tier         int32
	InboundScope *planInboundScope `gorm:"type:jsonb;serializer:json"`
	PublishedAt  *time.Time
	TenantID     string
	CreateUser   snowflake.ID
	CreateDept   snowflake.ID
	CreateTime   time.Time
	UpdateUser   snowflake.ID
	UpdateTime   time.Time
}

// TableName 返回套餐草稿及已发布快照表名。
func (catalogVersion) TableName() string { return "blade_vpn_plan_version" }

func (s *Server) planAccess(ctx context.Context, permission string) (*gorm.DB, *systemv1.ResolveBusinessAccessResponse, error) {
	claims, err := requestClaims(ctx)
	if err != nil {
		return nil, nil, err
	}
	if s.db == nil || s.inventoryOff {
		return nil, nil, status.Error(codes.Unavailable, "VPN 套餐目录未启用")
	}
	req := &systemv1.ResolveBusinessAccessRequest{Permission: permission}
	if policy, ok := rpc.ResolvedBusinessAccess(ctx, req); ok {
		if !policy.GetAllowed() || !policy.GetAllData() || policy.GetUserId() != claims.UserID {
			return nil, nil, status.Error(codes.PermissionDenied, "无套餐操作权限")
		}
		ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
		return s.db.WithContext(ctx), policy, nil
	}
	policy, err := s.access.ResolveBusinessAccess(ctx, req)
	switch status.Code(err) {
	case codes.OK:
	case codes.PermissionDenied, codes.Unauthenticated:
		return nil, nil, err
	default:
		return nil, nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	if !policy.GetAllowed() || !policy.GetAllData() || policy.GetUserId() != claims.UserID {
		return nil, nil, status.Error(codes.PermissionDenied, "无套餐操作权限")
	}
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	return s.db.WithContext(ctx), policy, nil
}

func planRows(db *gorm.DB, tid string) *gorm.DB {
	return exactVPNTenant(db.Model(&catalogPlan{}), "tenant_id", tid).Where("is_deleted = 0")
}

func planWithVersions(db *gorm.DB, tid string) *gorm.DB {
	return preloadPlanVersions(planRows(db, tid), tid)
}

func preloadPlanVersions(db *gorm.DB, tid string) *gorm.DB {
	scope := func(tx *gorm.DB) *gorm.DB { return exactVPNTenant(tx, "tenant_id", tid) }
	return db.Preload("Published", scope).Preload("Draft", scope)
}

func catalogPage(current, size int32) (int, int, error) {
	c, s, err := database.ValidatePageWithDefault(int64(current), int64(size), 10, 50)
	if err != nil || c > 100000 {
		return 0, 0, status.Error(codes.InvalidArgument, "分页参数无效")
	}
	return int(c), int(s), nil
}

// ListPlans 返回当前租户的套餐目录，支持关键字与状态筛选及全量状态计数。
func (s *Server) ListPlans(ctx context.Context, req *v1.ListPlansRequest) (*v1.ListPlansResponse, error) {
	db, _, err := s.planAccess(ctx, v1.PermissionPlanView)
	if err != nil {
		return nil, err
	}
	current, size, err := catalogPage(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	keyword := strings.TrimSpace(req.GetKeyword())
	if utf8.RuneCountInString(keyword) > 100 {
		return nil, status.Error(codes.InvalidArgument, "搜索关键字过长")
	}
	filterStatus := strings.TrimSpace(req.GetStatus())
	switch filterStatus {
	case "", "all", "published", "has_draft", "retired":
	default:
		return nil, status.Error(codes.InvalidArgument, "套餐状态筛选无效")
	}
	tid := tenant.FromTenant(ctx)
	out := &v1.ListPlansResponse{Current: int32(current), Size: int32(size)}
	var plans []catalogPlan
	err = db.Transaction(func(tx *gorm.DB) error {
		baseQ := planRows(tx, tid)
		if keyword != "" {
			like := "%" + strings.ToLower(keyword) + "%"
			baseQ = baseQ.Where(
				"(LOWER(code) LIKE ? OR EXISTS (SELECT 1 FROM blade_vpn_plan_version v WHERE v.tenant_id = blade_vpn_plan.tenant_id AND (v.id = blade_vpn_plan.published_version_id OR v.id = blade_vpn_plan.draft_version_id) AND LOWER(v.name) LIKE ?))",
				like, like,
			)
		}
		var counts struct {
			AllCount       int64 `gorm:"column:all_count"`
			PublishedCount int64 `gorm:"column:published_count"`
			HasDraftCount  int64 `gorm:"column:has_draft_count"`
			RetiredCount   int64 `gorm:"column:retired_count"`
		}
		if err := baseQ.Session(&gorm.Session{}).Select(
			"COUNT(*) AS all_count, "+
				"COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0) AS published_count, "+
				"COALESCE(SUM(CASE WHEN draft_version_id IS NOT NULL AND status <> ? THEN 1 ELSE 0 END), 0) AS has_draft_count, "+
				"COALESCE(SUM(CASE WHEN status = ? THEN 1 ELSE 0 END), 0) AS retired_count",
			planPublished, planRetired, planRetired,
		).Scan(&counts).Error; err != nil {
			return err
		}
		out.StatusCounts = &v1.PlanStatusCounts{
			All:       counts.AllCount,
			Published: counts.PublishedCount,
			HasDraft:  counts.HasDraftCount,
			Retired:   counts.RetiredCount,
		}
		listQ := baseQ.Session(&gorm.Session{})
		switch filterStatus {
		case "published":
			listQ = listQ.Where("status = ?", planPublished)
		case "has_draft":
			listQ = listQ.Where("draft_version_id IS NOT NULL AND status <> ?", planRetired)
		case "retired":
			listQ = listQ.Where("status = ?", planRetired)
		}
		if err := listQ.Count(&out.Total).Error; err != nil {
			return err
		}
		return preloadPlanVersions(listQ, tid).
			Order("id DESC").Limit(size).Offset((current - 1) * size).Find(&plans).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	for _, plan := range plans {
		out.Records = append(out.Records, plan.view())
	}
	return out, nil
}

// GetPlan 返回指定套餐的发布版本和待发布草稿。
func (s *Server) GetPlan(ctx context.Context, req *v1.PlanIDRequest) (*v1.PlanView, error) {
	db, _, err := s.planAccess(ctx, v1.PermissionPlanView)
	if err != nil {
		return nil, err
	}
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "套餐 ID 无效")
	}
	var plan catalogPlan
	err = db.Transaction(func(tx *gorm.DB) error {
		return planWithVersions(tx, tenant.FromTenant(ctx)).Where("id = ?", req.GetId()).Take(&plan).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	return plan.view(), nil
}

// ListPlanVersions 返回指定套餐已发布的历史快照。
func (s *Server) ListPlanVersions(ctx context.Context, req *v1.ListPlanVersionsRequest) (*v1.ListPlanVersionsResponse, error) {
	db, _, err := s.planAccess(ctx, v1.PermissionPlanView)
	if err != nil {
		return nil, err
	}
	current, size, err := catalogPage(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "套餐 ID 无效")
	}
	tid := tenant.FromTenant(ctx)
	out := &v1.ListPlanVersionsResponse{Current: int32(current), Size: int32(size)}
	var versions []catalogVersion
	err = db.Transaction(func(tx *gorm.DB) error {
		var plan catalogPlan
		if err := planRows(tx, tid).Select("id").Where("id = ?", req.GetId()).Take(&plan).Error; err != nil {
			return err
		}
		history := exactVPNTenant(tx.Model(&catalogVersion{}), "tenant_id", tid).Where("plan_id = ? AND published_at IS NOT NULL", plan.ID)
		if err := history.Count(&out.Total).Error; err != nil {
			return err
		}
		return history.Order("version_no DESC").Limit(size).Offset((current - 1) * size).Find(&versions).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, planDBError(err)
	}
	for i := range versions {
		out.Records = append(out.Records, versions[i].view())
	}
	return out, nil
}

// CreatePlan 建立租户内永久编码及首个草稿。
func (s *Server) CreatePlan(ctx context.Context, req *v1.CreatePlanRequest) (*v1.PlanView, error) {
	db, actor, err := s.planAccess(ctx, v1.PermissionPlanCreate)
	if err != nil {
		return nil, err
	}
	if !planCodePattern.MatchString(req.GetCode()) {
		return nil, status.Error(codes.InvalidArgument, "套餐编码以小写字母开头，可含小写字母、数字、下划线及连字符")
	}
	terms, err := validatePlanTerms(req.GetTerms())
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	plan := catalogPlan{
		ID: snowflake.NextID(), Code: req.GetCode(), Status: planDraft, Revision: 1, TenantID: tenant.FromTenant(ctx),
		CreateUser: snowflake.ID(actor.GetUserId()), CreateDept: snowflake.ID(actor.GetDeptId()), CreateTime: now,
		UpdateUser: snowflake.ID(actor.GetUserId()), UpdateTime: now,
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&plan).Error; err != nil {
			return err
		}
		if err := plan.saveDraft(tx, terms, actor, now); err != nil {
			return err
		}
		return tx.Model(&catalogPlan{}).Where("id = ? AND tenant_id = ? AND is_deleted = 0", plan.ID, plan.TenantID).
			UpdateColumn("draft_version_id", plan.DraftVersionID).Error
	})
	if err != nil {
		if isDuplicate(err) {
			return nil, status.Error(codes.AlreadyExists, "该租户已使用此套餐编码")
		}
		return nil, planDBError(err)
	}
	return plan.view(), nil
}

// SavePlanDraft 更新草稿权益，已发布版本保留原值。
func (s *Server) SavePlanDraft(ctx context.Context, req *v1.SavePlanDraftRequest) (*v1.PlanView, error) {
	terms, err := validatePlanTerms(req.GetTerms())
	if err != nil {
		return nil, err
	}
	return s.mutatePlan(ctx, v1.PermissionPlanEdit, req.GetPlan(), func(tx *gorm.DB, plan *catalogPlan, actor *systemv1.ResolveBusinessAccessResponse, now time.Time) error {
		var err error
		terms.InboundScope, err = plan.draftInboundScope(tx, req.GetInboundSelection())
		if err != nil {
			return err
		}
		return plan.saveDraft(tx, terms, actor, now)
	})
}

// PublishPlan 将请求指向的草稿固化为新的可引用版本。
func (s *Server) PublishPlan(ctx context.Context, req *v1.PlanRevisionRequest) (*v1.PlanView, error) {
	return s.mutatePlan(ctx, v1.PermissionPlanPublish, req, func(tx *gorm.DB, plan *catalogPlan, actor *systemv1.ResolveBusinessAccessResponse, now time.Time) error {
		if plan.Draft == nil {
			return status.Error(codes.FailedPrecondition, "没有可发布的草稿")
		}
		scope := plan.Draft.InboundScope
		if scope == nil || len(scope.Nodes) == 0 {
			return status.Error(codes.FailedPrecondition, "发布前请选择至少一个已上架入站")
		}
		panel, err := plan.lockInboundPanel(tx, scope.PanelID)
		if err != nil {
			return err
		}
		if err := validateInboundScope(ctx, tx, panel, scope); err != nil {
			return err
		}
		return plan.publishDraft(tx, actor.GetUserId(), now)
	})
}

func (plan *catalogPlan) publishDraft(tx *gorm.DB, actor int64, now time.Time) error {
	if err := plan.updateDraft(tx, map[string]any{"published_at": now, "update_user": actor, "update_time": now}); err != nil {
		return err
	}
	plan.Draft.PublishedAt = &now
	plan.Status, plan.Tier, plan.PublishedVersionID, plan.Published = planPublished, plan.Draft.Tier, plan.DraftVersionID, plan.Draft
	plan.DraftVersionID, plan.Draft = nil, nil
	return nil
}

// RetirePlan 停售已发布套餐并保留所有版本。
func (s *Server) RetirePlan(ctx context.Context, req *v1.PlanRevisionRequest) (*v1.PlanView, error) {
	return s.mutatePlan(ctx, v1.PermissionPlanRetire, req, func(_ *gorm.DB, plan *catalogPlan, _ *systemv1.ResolveBusinessAccessResponse, _ time.Time) error {
		if plan.Status != planPublished {
			return status.Error(codes.FailedPrecondition, "仅已发布套餐可以停售")
		}
		plan.Status = planRetired
		return nil
	})
}

func (s *Server) mutatePlan(ctx context.Context, permission string, req *v1.PlanRevisionRequest, apply func(*gorm.DB, *catalogPlan, *systemv1.ResolveBusinessAccessResponse, time.Time) error) (*v1.PlanView, error) {
	db, actor, err := s.planAccess(ctx, permission)
	if err != nil {
		return nil, err
	}
	if req.GetId() <= 0 || req.GetRevision() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "套餐 ID 或修订无效")
	}
	tid := tenant.FromTenant(ctx)
	var plan catalogPlan
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := planWithVersions(tx, tid).Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", req.GetId()).Take(&plan).Error; err != nil {
			return err
		}
		if plan.Revision != req.GetRevision() {
			return status.Error(codes.Aborted, "套餐已变化，请刷新后重试")
		}
		if plan.Status == planRetired {
			return status.Error(codes.FailedPrecondition, "套餐已停售")
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		if err := apply(tx, &plan, actor, now); err != nil {
			return err
		}
		plan.Revision++
		return planRows(tx, tid).Where("id = ?", plan.ID).Updates(map[string]any{
			"revision": plan.Revision, "status": plan.Status, "tier": plan.Tier, "published_version_id": plan.PublishedVersionID,
			"draft_version_id": plan.DraftVersionID, "update_user": actor.GetUserId(), "update_time": now,
		}).Error
	})
	if err != nil {
		return nil, planDBError(err)
	}
	return plan.view(), nil
}

func validatePlanTerms(in *v1.PlanTerms) (catalogVersion, error) {
	name := strings.TrimSpace(in.GetName())
	if name == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > 80 || strings.ContainsFunc(name, unicode.IsControl) ||
		in.GetDurationDays() < 1 || in.GetDurationDays() > 3650 || in.GetQuotaBytes() <= 0 ||
		in.GetTier() < 0 || in.GetTier() > 1000000 ||
		(in.GetPoolKey() != "" && in.GetPoolKey() != panelKey) {
		return catalogVersion{}, status.Error(codes.InvalidArgument, "套餐名称、期限、流量、等级或资源池无效")
	}
	return catalogVersion{Name: name, DurationDays: in.GetDurationDays(), QuotaBytes: in.GetQuotaBytes(), PoolKey: in.GetPoolKey(), Tier: in.GetTier()}, nil
}

func (plan *catalogPlan) saveDraft(tx *gorm.DB, terms catalogVersion, actor *systemv1.ResolveBusinessAccessResponse, now time.Time) error {
	if plan.Draft != nil {
		var scopeJSON any
		if terms.InboundScope != nil {
			raw, err := json.Marshal(terms.InboundScope)
			if err != nil {
				return err
			}
			scopeJSON = string(raw)
		}
		if err := plan.updateDraft(tx, map[string]any{
			"name": terms.Name, "duration_days": terms.DurationDays, "quota_bytes": terms.QuotaBytes,
			"pool_key": terms.PoolKey, "tier": terms.Tier, "inbound_scope": scopeJSON, "update_user": actor.GetUserId(), "update_time": now,
		}); err != nil {
			return err
		}
		plan.Draft.Name, plan.Draft.DurationDays, plan.Draft.QuotaBytes, plan.Draft.PoolKey, plan.Draft.Tier =
			terms.Name, terms.DurationDays, terms.QuotaBytes, terms.PoolKey, terms.Tier
		plan.Draft.InboundScope = terms.InboundScope
		return nil
	}
	terms.ID, terms.PlanID, terms.TenantID = snowflake.NextID(), plan.ID, plan.TenantID
	terms.VersionNo = 1
	if plan.Published != nil {
		terms.VersionNo = plan.Published.VersionNo + 1
	}
	terms.CreateUser, terms.CreateDept, terms.CreateTime = snowflake.ID(actor.GetUserId()), snowflake.ID(actor.GetDeptId()), now
	terms.UpdateUser, terms.UpdateTime = terms.CreateUser, now
	if err := tx.Create(&terms).Error; err != nil {
		return err
	}
	plan.DraftVersionID, plan.Draft = &terms.ID, &terms
	return nil
}

func (plan *catalogPlan) updateDraft(tx *gorm.DB, values map[string]any) error {
	result := tx.Model(&catalogVersion{}).Where("id = ? AND plan_id = ? AND tenant_id = ? AND published_at IS NULL",
		plan.Draft.ID, plan.ID, plan.TenantID).Updates(values)
	return result.Error
}

func (plan catalogPlan) view() *v1.PlanView {
	return &v1.PlanView{Id: plan.ID.Int64(), Code: plan.Code, State: planState(plan.Status), Revision: plan.Revision, Tier: plan.Tier,
		Draft: plan.Draft.view(), Published: plan.Published.view()}
}

func planState(value int16) string {
	switch value {
	case planPublished:
		return "published"
	case planRetired:
		return "retired"
	default:
		return "draft"
	}
}

func (version *catalogVersion) view() *v1.PlanVersion {
	if version == nil {
		return nil
	}
	out := &v1.PlanVersion{Id: version.ID.Int64(), Number: version.VersionNo, InboundScope: version.InboundScope.view(), Terms: &v1.PlanTerms{
		Name: version.Name, DurationDays: version.DurationDays, QuotaBytes: version.QuotaBytes, PoolKey: version.PoolKey, Tier: version.Tier,
	}}
	if version.PublishedAt != nil {
		out.PublishedAt = version.PublishedAt.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func planDBError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return status.Error(codes.NotFound, "套餐不存在")
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, "VPN 套餐目录暂不可用")
}
