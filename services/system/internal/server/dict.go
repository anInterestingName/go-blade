package server

import (
	"context"
	"errors"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ListDicts 分页查询字典列表。
func (s *SystemServer) ListDicts(ctx context.Context, req *systemv1.ListDictsRequest) (*systemv1.ListDictsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	code := strings.TrimSpace(req.GetCode())
	value := strings.TrimSpace(req.GetDictValue())
	exact := req.GetExactCode()
	if exact && code == "" {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.RequestParamError))
	}
	if exact && value == "" && req.GetParentId() <= 0 && s.dictCache != nil {
		rows, err := s.dictCache.read(ctx, code, func(loadCtx context.Context) ([]model.Dict, error) {
			loadCtx = database.WithDataScope(loadCtx, database.DataScope{Type: database.DataScopeAll})
			var group []model.Dict
			err := s.dictQuery(loadCtx, code, true).Order("sort asc, id asc").Limit(maxPageSize + 1).Find(&group).Error
			return group, err
		})
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(err, cache.ErrNotFound) {
			return dictPage(nil, 0, current, size), nil
		}
		if err != nil && !errors.Is(err, errDictGroupTooLarge) {
			logger.Component("system.dict").Warn(ctx, "load dictionary group from cache failed",
				logger.Event("system.dict.cache_load.failed"),
				logger.String("code", code),
				logger.Err(err),
			)
		}
		if err == nil && len(rows) > 0 {
			total := int64(len(rows))
			if current-1 > (total-1)/size {
				return dictPage(nil, total, current, size), nil
			}
			start := (current - 1) * size
			return dictPage(rows[start:min(start+size, total)], total, current, size), nil
		}
	}

	query := s.dictQuery(ctx, code, exact)
	if value != "" {
		pattern := "%" + value + "%"
		query = query.Where("(dict_value LIKE ? OR LOWER(dict_value_en) LIKE LOWER(?))", pattern, pattern)
	}
	if req.GetParentId() > 0 {
		query = query.Where("parent_id = ?", req.GetParentId())
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.dict").Error(ctx, "count dicts failed",
			logger.Event("system.dict.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count dicts failed")
	}
	if total == 0 || current-1 > (total-1)/size {
		return dictPage(nil, total, current, size), nil
	}

	var dicts []model.Dict
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, id asc").Offset(offset).Limit(int(size)).Find(&dicts).Error; err != nil {
		logger.Component("system.dict").Error(ctx, "list dicts failed",
			logger.Event("system.dict.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list dicts failed")
	}
	return dictPage(dicts, total, current, size), nil
}

func (s *SystemServer) dictQuery(ctx context.Context, code string, exact bool) *gorm.DB {
	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Dict{}).Where("is_deleted = 0")
	if exact {
		if query.Dialector.Name() == "postgres" {
			return query.Where(`code COLLATE "C" = ?`, code)
		}
		return query.Where("code = ?", code)
	}
	if code != "" {
		query = query.Where("code LIKE ?", "%"+code+"%")
	}
	return query
}

func dictPage(dicts []model.Dict, total, current, size int64) *systemv1.ListDictsResponse {
	records := make([]*systemv1.DictInfo, 0, len(dicts))
	for i := range dicts {
		d := dicts[i]
		records = append(records, &systemv1.DictInfo{
			Id:          d.ID.Int64(),
			ParentId:    d.ParentID.Int64(),
			Code:        d.Code,
			DictKey:     d.DictKey,
			DictValue:   d.DictValue,
			DictValueEn: d.DictValueEn,
			Sort:        int32(d.Sort),
			Remark:      d.Remark,
		})
	}

	return &systemv1.ListDictsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}
}

// SaveDict 新增或更新字典项。
func (s *SystemServer) SaveDict(ctx context.Context, req *systemv1.SaveDictRequest) (*systemv1.SaveDictResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
		return nil, status.Error(codes.PermissionDenied, "仅平台租户可维护全局字典")
	}
	if req.ParentId < 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "父字典ID无效", "Invalid parent dictionary ID"))
	}
	dictValueEn := strings.TrimSpace(req.GetDictValueEn())
	if len([]rune(dictValueEn)) > 255 {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.RequestParamError))
	}
	if err := s.validateDictParent(ctx, req.Id, req.ParentId); err != nil {
		return nil, err
	}

	if req.Id == 0 {
		code := strings.TrimSpace(req.Code)
		if code == "" {
			return nil, status.Error(codes.InvalidArgument, "dict code cannot be empty")
		}
		dict := model.Dict{
			ID:          snowflake.ID(snowflake.GenID()),
			ParentID:    snowflake.ID(req.ParentId),
			Code:        code,
			DictKey:     strings.TrimSpace(req.DictKey),
			DictValue:   strings.TrimSpace(req.DictValue),
			DictValueEn: dictValueEn,
			Sort:        int(req.Sort),
			Remark:      strings.TrimSpace(req.Remark),
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&dict).Error; err != nil {
			logger.Component("system.dict").Error(ctx, "create dict failed",
				logger.Event("system.dict.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create dict failed")
		}
		s.dictCache.invalidate(ctx, code)
		return &systemv1.SaveDictResponse{Id: dict.ID.Int64()}, nil
	}

	code := strings.TrimSpace(req.Code)
	if code == "" {
		return nil, status.Error(codes.InvalidArgument, "dict code cannot be empty")
	}
	var existing model.Dict
	var previousCode string
	updates := map[string]any{
		"parent_id":  snowflake.ID(req.ParentId),
		"code":       code,
		"dict_key":   strings.TrimSpace(req.DictKey),
		"dict_value": strings.TrimSpace(req.DictValue),
		"sort":       int(req.Sort),
		"remark":     strings.TrimSpace(req.Remark),
	}
	if req.DictValueEn != nil {
		updates["dict_value_en"] = dictValueEn
	}
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
			return err
		}
		previousCode = existing.Code
		return tx.Model(&existing).Updates(updates).Error
	})
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, i18n.Text(ctx, "字典不存在", "Dictionary entry not found"))
		}
		logger.Component("system.dict").Error(ctx, "update dict failed",
			logger.Event("system.dict.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update dict failed")
	}

	s.dictCache.invalidate(ctx, previousCode, code)
	return &systemv1.SaveDictResponse{Id: req.Id}, nil
}

// DeleteDicts 批量逻辑删除字典项。
func (s *SystemServer) DeleteDicts(ctx context.Context, req *systemv1.DeleteDictsRequest) (*systemv1.DeleteDictsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
		return nil, status.Error(codes.PermissionDenied, "仅平台租户可删除全局字典")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteDictsResponse{Affected: 0}, nil
	}

	var affected int64
	var groups []string
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []model.Dict
		if err := tx.Select("id", "code").Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("id IN ? AND is_deleted = 0", req.Ids).Order("id asc").Find(&rows).Error; err != nil {
			return err
		}
		var childCount int64
		if err := tx.Model(&model.Dict{}).Where("parent_id IN ? AND is_deleted = 0", req.Ids).Count(&childCount).Error; err != nil {
			return err
		}
		if childCount > 0 {
			return status.Error(codes.InvalidArgument, "存在子字典项，无法直接删除")
		}
		if len(rows) == 0 {
			return nil
		}
		ids := make([]snowflake.ID, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
			groups = append(groups, row.Code)
		}
		res := tx.Model(&model.Dict{}).Where("id IN ? AND is_deleted = 0", ids).Update("is_deleted", 1)
		affected = res.RowsAffected
		return res.Error
	})
	if err != nil {
		if status.Code(err) == codes.InvalidArgument {
			return nil, err
		}
		logger.Component("system.dict").Error(ctx, "delete dicts failed",
			logger.Event("system.dict.delete.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "delete dicts failed")
	}

	s.dictCache.invalidate(ctx, groups...)
	return &systemv1.DeleteDictsResponse{Affected: affected}, nil
}

// validateDictParent 校验父字典存在且未删除，并防止将父字典设为自身或后代字典形成环。
func (s *SystemServer) validateDictParent(ctx context.Context, selfID, parentID int64) error {
	if parentID <= 0 {
		return nil
	}
	if selfID > 0 && parentID == selfID {
		return status.Error(codes.InvalidArgument, "上级字典不能选择当前字典自身")
	}
	var dicts []model.Dict
	if err := s.svcCtx.DB.WithContext(ctx).
		Select("id", "parent_id").
		Where("is_deleted = 0").
		Find(&dicts).Error; err != nil {
		logger.Component("system.dict").Error(ctx, "query dicts for parent check failed",
			logger.Event("system.dict.parent_check.failed"),
			logger.Err(err),
		)
		return status.Error(codes.Internal, "查询上级字典失败")
	}
	parentMap := make(map[int64]int64, len(dicts))
	for _, d := range dicts {
		parentMap[d.ID.Int64()] = d.ParentID.Int64()
	}
	if _, ok := parentMap[parentID]; !ok {
		return status.Error(codes.InvalidArgument, "上级字典不存在或已删除")
	}
	if selfID > 0 {
		visited := make(map[int64]struct{}, len(dicts))
		curr := parentID
		for curr > 0 {
			if curr == selfID {
				return status.Error(codes.InvalidArgument, "上级字典不能为当前字典或其子字典项")
			}
			if _, seen := visited[curr]; seen {
				return status.Error(codes.InvalidArgument, "字典层级存在循环引用")
			}
			visited[curr] = struct{}{}
			next, exists := parentMap[curr]
			if !exists {
				break
			}
			curr = next
		}
	}
	return nil
}
