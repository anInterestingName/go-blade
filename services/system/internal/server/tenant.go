package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func (s *SystemServer) isTenantActive(ctx context.Context, tenantID string) (bool, error) {
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return false, nil
	}
	checkCtx := database.WithDataScope(tenant.WithTenant(ctx, tid), database.DataScope{Type: database.DataScopeAll})
	load := func(loadCtx context.Context) (bool, error) {
		var operating model.Tenant
		err := s.svcCtx.DB.WithContext(loadCtx).
			Select("id", "tenant_id").
			Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tid).
			Take(&operating).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return false, cache.ErrNotFound
		}
		if err != nil {
			return false, err
		}
		return operating.TenantID == tid, nil
	}
	if s.tenantActiveCache != nil {
		if key, kErr := cache.FormatKey("system", "tenant_active", tid, "ok"); kErr == nil {
			active, err := s.tenantActiveCache.GetOrLoadWithGeneration(checkCtx, key, 30*time.Second, load)
			if errors.Is(err, cache.ErrNotFound) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			return active, nil
		}
	}
	active, err := load(checkCtx)
	if errors.Is(err, cache.ErrNotFound) {
		return false, nil
	}
	return active, err
}

func (s *SystemServer) invalidateTenantActiveCache(ctx context.Context, tenantID string) {
	tid := strings.TrimSpace(tenantID)
	if s == nil || s.tenantActiveCache == nil || tid == "" {
		return
	}
	if key, err := cache.FormatKey("system", "tenant_active", tid, "ok"); err == nil {
		_ = s.tenantActiveCache.InvalidateKey(ctx, key)
	}
}

func (s *SystemServer) invalidateTenantDerivedCaches(ctx context.Context, tenantID string) {
	s.invalidateTenantActiveCache(ctx, tenantID)
	if s != nil && s.settingDocCache != nil && s.settingsRedis != nil {
		s.settingDocCache.InvalidatePublicSite(ctx, tenantID)
	}
}

// GetTenant 查询指定租户的配置与元数据。
func (s *SystemServer) GetTenant(ctx context.Context, req *systemv1.GetTenantRequest) (*systemv1.GetTenantResponse, error) {
	if req == nil || strings.TrimSpace(req.TenantId) == "" {
		return nil, status.Errorf(codes.InvalidArgument, "tenant_id cannot be empty")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	requestedTenant := strings.TrimSpace(req.TenantId)
	if caller := pkgrpc.MachineCaller(ctx); caller != "" && requestedTenant != tenant.FromTenant(ctx) {
		actor, err := s.currentActor(ctx)
		if err != nil {
			return nil, err
		}
		authPlatform := caller == "auth" && tenant.FromTenant(ctx) == tenant.DefaultTenantID && slices.Contains(actor.Roles, "administrator")
		gatewayAdmin := caller == "gateway" && tenant.FromTenant(ctx) == tenant.DefaultTenantID && actorCanRead(actor, "tenant:list")
		if !authPlatform && !gatewayAdmin {
			return nil, status.Error(codes.PermissionDenied, "无权查询其他租户信息")
		}
	}

	var t model.Tenant
	err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND is_deleted = 0", requestedTenant).First(&t).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "租户不存在")
		}
		logger.Component("system.tenant").Error(ctx, "query tenant failed",
			logger.Event("system.tenant.get.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query tenant failed")
	}

	return &systemv1.GetTenantResponse{
		Tenant: &systemv1.TenantInfo{
			Id:            t.ID.Int64(),
			TenantId:      t.TenantID,
			TenantName:    t.TenantName,
			Linkman:       t.Linkman,
			ContactNumber: t.ContactNumber,
			Address:       t.Address,
			Status:        int32(t.Status),
		},
	}, nil
}

func (s *SystemServer) requirePlatformAdmin(ctx context.Context, deniedMsg string) error {
	if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
		return status.Error(codes.PermissionDenied, deniedMsg)
	}
	actor, err := s.currentActor(ctx)
	if err != nil {
		return err
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) {
		return status.Error(codes.PermissionDenied, deniedMsg)
	}
	return nil
}

// ListTenants 分页查询系统租户列表。
func (s *SystemServer) ListTenants(ctx context.Context, req *systemv1.ListTenantsRequest) (*systemv1.ListTenantsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if err := s.requirePlatformAdmin(ctx, "仅平台租户超级管理员可查看租户列表"); err != nil {
		return nil, err
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Where("is_deleted = 0")
	if tid := strings.TrimSpace(req.GetTenantId()); tid != "" {
		query = query.Where("tenant_id LIKE ?", "%"+tid+"%")
	}
	if tname := strings.TrimSpace(req.GetTenantName()); tname != "" {
		query = query.Where("tenant_name LIKE ?", "%"+tname+"%")
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.tenant").Error(ctx, "count tenants failed",
			logger.Event("system.tenant.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count tenants failed")
	}

	var tenants []model.Tenant
	offset := int((current - 1) * size)
	if err := query.Order("id asc").Offset(offset).Limit(int(size)).Find(&tenants).Error; err != nil {
		logger.Component("system.tenant").Error(ctx, "list tenants failed",
			logger.Event("system.tenant.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list tenants failed")
	}

	records := make([]*systemv1.TenantInfo, 0, len(tenants))
	for _, t := range tenants {
		records = append(records, &systemv1.TenantInfo{
			Id:            t.ID.Int64(),
			TenantId:      t.TenantID,
			TenantName:    t.TenantName,
			Linkman:       t.Linkman,
			ContactNumber: t.ContactNumber,
			Address:       t.Address,
			Status:        int32(t.Status),
		})
	}

	return &systemv1.ListTenantsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SaveTenant 新增或更新系统租户（未指定 tenant_id 时自动生成 6 位数字租户编号）。
func (s *SystemServer) SaveTenant(ctx context.Context, req *systemv1.SaveTenantRequest) (*systemv1.SaveTenantResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if err := s.requirePlatformAdmin(ctx, "仅平台租户超级管理员可维护租户"); err != nil {
		return nil, err
	}
	tenantName := strings.TrimSpace(req.TenantName)
	if tenantName == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_name cannot be empty")
	}

	tenantStatus := int(req.Status)
	if tenantStatus <= 0 {
		tenantStatus = 1
	}

	if req.Status != 0 && req.Status != 1 && req.Status != 2 {
		return nil, status.Error(codes.InvalidArgument, "租户状态必须为1或2")
	}
	if req.Id == 0 {
		newID := snowflake.NextID()
		tenantCode := strings.TrimSpace(req.TenantId)
		if tenantCode == "" {
			tenantCode = fmt.Sprintf("%06d", (newID.Int64()%900000)+100000)
		}
		var duplicate int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Where("tenant_id = ?", tenantCode).Count(&duplicate).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询租户编码失败")
		}
		if duplicate > 0 {
			return nil, status.Error(codes.InvalidArgument, "租户编码已存在")
		}
		t := model.Tenant{
			ID:            newID,
			TenantID:      tenantCode,
			TenantName:    tenantName,
			Linkman:       strings.TrimSpace(req.Linkman),
			ContactNumber: strings.TrimSpace(req.ContactNumber),
			Address:       strings.TrimSpace(req.Address),
			Status:        tenantStatus,
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&t).Error; err != nil {
			logger.Component("system.tenant").Error(ctx, "create tenant failed",
				logger.Event("system.tenant.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create tenant failed")
		}
		s.invalidateTenantDerivedCaches(ctx, t.TenantID)
		return &systemv1.SaveTenantResponse{
			Id:       t.ID.Int64(),
			TenantId: t.TenantID,
		}, nil
	}

	var existing model.Tenant
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "租户不存在")
		}
		return nil, status.Error(codes.Internal, "query tenant failed")
	}

	if existing.TenantID == tenant.DefaultTenantID && tenantStatus != 1 {
		return nil, status.Error(codes.InvalidArgument, "管理租户不可冻结")
	}
	if req.TenantId != "" && req.TenantId != existing.TenantID {
		return nil, status.Error(codes.InvalidArgument, "租户编码不可修改")
	}
	updates := map[string]any{
		"tenant_name":       tenantName,
		"linkman":           strings.TrimSpace(req.Linkman),
		"contact_number":    strings.TrimSpace(req.ContactNumber),
		"address":           strings.TrimSpace(req.Address),
		"status":            tenantStatus,
		"security_revision": gorm.Expr("security_revision + 1"),
	}
	statusChanged := tenantStatus != existing.Status
	updateFn := func(tx *gorm.DB) error {
		return tx.Model(&model.Tenant{}).Where("id = ? AND is_deleted = 0", req.Id).Updates(updates).Error
	}
	var updateErr error
	if statusChanged {
		updateErr = s.executeWithRBACOutboxForTenant(ctx, existing.TenantID, "save_tenant", nil, nil, updateFn)
	} else {
		updateErr = updateFn(s.svcCtx.DB.WithContext(ctx))
	}
	if updateErr != nil {
		logger.Component("system.tenant").Error(ctx, "update tenant failed",
			logger.Event("system.tenant.update.failed"),
			logger.Err(updateErr),
		)
		return nil, status.Error(codes.Internal, "update tenant failed")
	}

	s.invalidateTenantDerivedCaches(ctx, existing.TenantID)
	if statusChanged {
		s.invalidateRBACActorScope(ctx, existing.TenantID)
	}
	return &systemv1.SaveTenantResponse{
		Id:       existing.ID.Int64(),
		TenantId: existing.TenantID,
	}, nil
}

// DeleteTenants 批量逻辑删除系统租户（强制保护顶级管理租户 "000000" 不可被删除）。
func (s *SystemServer) DeleteTenants(ctx context.Context, req *systemv1.DeleteTenantsRequest) (*systemv1.DeleteTenantsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if err := s.requirePlatformAdmin(ctx, "仅平台租户超级管理员可删除租户"); err != nil {
		return nil, err
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteTenantsResponse{Affected: 0}, nil
	}

	var protected int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Tenant{}).Where("id IN ? AND tenant_id = ?", req.Ids, tenant.DefaultTenantID).Count(&protected).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询管理租户失败")
	}
	if protected > 0 {
		return nil, status.Error(codes.InvalidArgument, "管理租户不可删除")
	}
	var affected int64
	var deletedTenants []string
	hasOutbox := s.svcCtx.MQBroker != nil && sysHasTable(s.svcCtx.DB, &mq.OutboxRecord{}, "blade_mq_outbox")
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []model.Tenant
		if err := tx.Select("id", "tenant_id").
			Where("id IN ? AND tenant_id <> ? AND is_deleted = 0", req.Ids, tenant.DefaultTenantID).
			Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		res := tx.Model(&model.Tenant{}).
			Where("id IN ? AND tenant_id <> ? AND is_deleted = 0", req.Ids, tenant.DefaultTenantID).
			Updates(map[string]any{"is_deleted": 1, "security_revision": gorm.Expr("security_revision + 1")})
		if res.Error != nil {
			return res.Error
		}
		affected = res.RowsAffected
		if affected == 0 {
			return nil
		}
		seenTenant := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if row.TenantID == "" {
				continue
			}
			if _, ok := seenTenant[row.TenantID]; !ok {
				seenTenant[row.TenantID] = struct{}{}
				deletedTenants = append(deletedTenants, row.TenantID)
				if hasOutbox {
					ev := events.RBACChangedEvent{TenantID: row.TenantID, Action: "delete_tenants"}
					if err := mq.PublishInTx(ctx, tx, events.TopicRBACChanged, ev, mq.WithKey(row.TenantID)); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		logger.Component("system.tenant").Error(ctx, "delete tenants failed",
			logger.Event("system.tenant.delete.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "delete tenants failed")
	}

	if affected > 0 {
		for _, tid := range deletedTenants {
			s.invalidateTenantDerivedCaches(ctx, tid)
			s.invalidateRBACActorScope(ctx, tid)
			if !hasOutbox {
				s.publishRBACChangedForTenant(ctx, tid, "delete_tenants", nil, nil)
			}
		}
		if hasOutbox {
			s.flushOutboxOnce(ctx)
		}
	}

	return &systemv1.DeleteTenantsResponse{Affected: affected}, nil
}
