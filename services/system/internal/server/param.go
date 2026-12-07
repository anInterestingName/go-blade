package server

import (
	"context"
	"errors"
	"strings"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ListParams 分页查询系统动态参数列表，默认排除受管配置保留键。
func (s *SystemServer) ListParams(ctx context.Context, req *systemv1.ListParamsRequest) (*systemv1.ListParamsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	tid := tenant.FromTenant(ctx)

	query := paramTenantFilter(s.svcCtx.DB, s.svcCtx.DB.WithContext(ctx).Model(&model.Param{}), tid).Where("is_deleted = 0")
	query = excludeManagedParamRows(s.svcCtx.DB, query)
	if name := strings.TrimSpace(req.GetParamName()); name != "" {
		query = query.Where("param_name LIKE ?", "%"+name+"%")
	}
	if key := strings.TrimSpace(req.GetParamKey()); key != "" {
		query = query.Where("param_key LIKE ?", "%"+key+"%")
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.param").Error(ctx, "count params failed",
			logger.Event("system.param.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count params failed")
	}

	var params []model.Param
	offset := int((current - 1) * size)
	if err := query.Order("id desc").Offset(offset).Limit(int(size)).Find(&params).Error; err != nil {
		logger.Component("system.param").Error(ctx, "list params failed",
			logger.Event("system.param.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list params failed")
	}

	records := make([]*systemv1.ParamInfo, 0, len(params))
	for _, p := range params {
		records = append(records, &systemv1.ParamInfo{
			Id:         p.ID.Int64(),
			TenantId:   p.TenantID,
			ParamName:  p.ParamName,
			ParamKey:   p.ParamKey,
			ParamValue: p.ParamValue,
			Remark:     p.Remark,
		})
	}

	return &systemv1.ListParamsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SaveParam 新增或修改系统动态参数并同步刷新缓存，禁止触及 `settings.` 受管配置保留键。
func (s *SystemServer) SaveParam(ctx context.Context, req *systemv1.SaveParamRequest) (*systemv1.SaveParamResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if req.Id < 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid param id")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	paramName := strings.TrimSpace(req.ParamName)
	paramKey := strings.TrimSpace(req.ParamKey)
	paramValue := strings.TrimSpace(req.ParamValue)
	remark := strings.TrimSpace(req.Remark)

	if isReservedParamKey(req.ParamKey) {
		return nil, status.Error(codes.PermissionDenied, "受管配置键禁止通过通用参数接口修改")
	}

	tid := tenant.FromTenant(ctx)
	var actorUserID, actorDeptID snowflake.ID
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		actorUserID = snowflake.ID(claims.UserID)
		actorDeptID = snowflake.ID(claims.DeptID)
	}
	now := time.Now()

	if req.Id == 0 {
		if paramName == "" || paramKey == "" {
			return nil, status.Error(codes.InvalidArgument, "param_name and param_key cannot be empty")
		}
		param := model.Param{
			ID:         snowflake.ID(snowflake.GenID()),
			TenantID:   tid,
			ParamName:  paramName,
			ParamKey:   paramKey,
			ParamValue: paramValue,
			Remark:     remark,
			Status:     1,
			IsDeleted:  0,
			CreateUser: actorUserID,
			CreateDept: actorDeptID,
			UpdateUser: actorUserID,
			CreateTime: now,
			UpdateTime: now,
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&param).Error; err != nil {
			logger.Component("system.param").Error(ctx, "create param failed",
				logger.Event("system.param.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create param failed")
		}
		if s.svcCtx.ParamCache != nil {
			_ = s.svcCtx.ParamCache.Set(ctx, tid+":"+paramKey, paramValue, 0)
		}
		return &systemv1.SaveParamResponse{Id: param.ID.Int64()}, nil
	}

	if paramName == "" || paramKey == "" {
		return nil, status.Error(codes.InvalidArgument, "param_name and param_key cannot be empty")
	}

	var existing model.Param
	if err := paramTenantFilter(s.svcCtx.DB, s.svcCtx.DB.WithContext(ctx), tid).
		Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "系统参数不存在")
		}
		return nil, status.Error(codes.Internal, "query param failed")
	}
	if isReservedParamKey(existing.ParamKey) {
		return nil, status.Error(codes.PermissionDenied, "受管配置键禁止通过通用参数接口修改")
	}

	updates := map[string]any{
		"param_name":  paramName,
		"param_key":   paramKey,
		"param_value": paramValue,
		"remark":      remark,
		"update_user": actorUserID,
		"update_time": now,
	}
	updateQuery := paramTenantFilter(s.svcCtx.DB, s.svcCtx.DB.WithContext(ctx).Model(&model.Param{}), tid).
		Where("id = ? AND is_deleted = 0", req.Id)
	updateQuery = excludeManagedParamRows(s.svcCtx.DB, updateQuery)
	res := updateQuery.Updates(updates)
	if res.Error != nil {
		logger.Component("system.param").Error(ctx, "update param failed",
			logger.Event("system.param.update.failed"),
			logger.Err(res.Error),
		)
		return nil, status.Error(codes.Internal, "update param failed")
	}
	if res.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "系统参数不存在")
	}

	if s.svcCtx.ParamCache != nil {
		_ = s.svcCtx.ParamCache.Delete(ctx, tid+":"+existing.ParamKey)
		if paramKey != "" {
			_ = s.svcCtx.ParamCache.Set(ctx, tid+":"+paramKey, paramValue, 0)
		}
	}
	return &systemv1.SaveParamResponse{Id: req.Id}, nil
}

// DeleteParams 批量逻辑删除系统动态参数并清理缓存；若包含任一受管配置保留键则整批拒绝。
func (s *SystemServer) DeleteParams(ctx context.Context, req *systemv1.DeleteParamsRequest) (*systemv1.DeleteParamsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteParamsResponse{Affected: 0}, nil
	}

	seen := make(map[int64]struct{}, len(req.Ids))
	ids := make([]int64, 0, len(req.Ids))
	for _, id := range req.Ids {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "参数 ID 无效")
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}

	tid := tenant.FromTenant(ctx)
	var actorUserID snowflake.ID
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		actorUserID = snowflake.ID(claims.UserID)
	}

	var affected int64
	var deletedKeys []string
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []model.Param
		q := paramTenantFilter(tx, tx.Model(&model.Param{}), tid).Where("id IN ? AND is_deleted = 0", ids)
		q = q.Clauses(clause.Locking{Strength: "UPDATE"})
		if err := q.Find(&rows).Error; err != nil {
			return status.Error(codes.Internal, "query params failed")
		}
		allowedIDs := make([]snowflake.ID, 0, len(rows))
		for _, row := range rows {
			if isReservedParamKey(row.ParamKey) {
				return status.Error(codes.PermissionDenied, "受管配置键禁止通过通用参数接口删除")
			}
			allowedIDs = append(allowedIDs, row.ID)
			deletedKeys = append(deletedKeys, tid+":"+row.ParamKey)
		}
		if len(allowedIDs) == 0 {
			return nil
		}
		delQ := paramTenantFilter(tx, tx.Model(&model.Param{}), tid).Where("id IN ? AND is_deleted = 0", allowedIDs)
		delQ = excludeManagedParamRows(tx, delQ)
		res := delQ.Updates(map[string]any{
			"is_deleted":  1,
			"update_user": actorUserID,
			"update_time": time.Now(),
		})
		if res.Error != nil {
			return status.Error(codes.Internal, "delete params failed")
		}
		affected = res.RowsAffected
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.param").Error(ctx, "delete params failed",
			logger.Event("system.param.delete.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "delete params failed")
	}

	if s.svcCtx.ParamCache != nil && affected > 0 {
		_ = s.svcCtx.ParamCache.Delete(ctx, deletedKeys...)
		_ = s.svcCtx.ParamCache.DeleteByPrefix(ctx, tid+":")
	}
	return &systemv1.DeleteParamsResponse{Affected: affected}, nil
}
