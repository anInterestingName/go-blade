// Package server 实现 Batch 4B 系统管理扩展能力：租户级标签分类与多级标签树管理（工单 24–25）。
package server

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	tagStatusDisabled = 0
	tagStatusEnabled  = 1

	tagSelectionSingle   = 1
	tagSelectionMultiple = 2

	tagMaxSelectUpper = 100
	tagMaxDepth       = 8
	tagNameMaxRunes   = 100
	tagRemarkMaxRunes = 500

	permTagCategoryView   = "system:tag-category:view"
	permTagCategoryCreate = "system:tag-category:create"
	permTagCategoryEdit   = "system:tag-category:edit"
	permTagCategoryStatus = "system:tag-category:status"
	permTagCategoryDelete = "system:tag-category:delete"

	permTagView   = "system:tag:view"
	permTagCreate = "system:tag:create"
	permTagEdit   = "system:tag:edit"
	permTagStatus = "system:tag:status"
	permTagDelete = "system:tag:delete"
)

var tagCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func tagBizErr(code int) error {
	return xerr.ToGrpcError(xerr.NewCodeError(code, xerr.MapErrMsg(code)))
}

func tagParamErr(msg string) error {
	return xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, msg))
}

func formatTagTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format("2006-01-02 15:04:05")
}

func tagStatusLabel(st int) string {
	if st == tagStatusEnabled {
		return "启用"
	}
	return "停用"
}

func tagSelectionModeLabel(mode int) string {
	if mode == tagSelectionMultiple {
		return "多选"
	}
	return "单选"
}

func normalizeTagCode(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "" || !tagCodePattern.MatchString(normalized) {
		return "", tagBizErr(xerr.TagCodeInvalid)
	}
	return normalized, nil
}

func validateTagNameAndRemark(rawName, rawRemark string, sortVal int32) (string, string, error) {
	name := strings.TrimSpace(rawName)
	if name == "" {
		return "", "", tagParamErr("名称不能为空")
	}
	if len([]rune(name)) > tagNameMaxRunes {
		return "", "", tagParamErr("名称长度不能超过100个字符")
	}
	if sortVal < 0 {
		return "", "", tagParamErr("排序必须为非负整数")
	}
	remark := strings.TrimSpace(rawRemark)
	if len([]rune(remark)) > tagRemarkMaxRunes {
		return "", "", tagParamErr("说明长度不能超过500个字符")
	}
	return name, remark, nil
}

func validateTagSelectionRule(mode, maxSelectCount int32) error {
	if (mode != tagSelectionSingle && mode != tagSelectionMultiple) ||
		maxSelectCount < 1 || maxSelectCount > tagMaxSelectUpper ||
		(mode == tagSelectionSingle && maxSelectCount != 1) {
		return tagBizErr(xerr.TagSelectionRuleInvalid)
	}
	return nil
}

func validateTagStatus(st int32) error {
	if st != tagStatusDisabled && st != tagStatusEnabled {
		return tagBizErr(xerr.TagStatusInvalid)
	}
	return nil
}

func (s *SystemServer) requireTagPermission(ctx context.Context, requiredPerm string) (string, int64, error) {
	actor, err := s.currentActor(ctx)
	if err != nil {
		return "", 0, err
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) && !hasPermission(actor.Permissions, requiredPerm) {
		return "", 0, status.Error(codes.PermissionDenied, "无权执行当前标签操作")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return "", 0, status.Error(codes.Unauthenticated, "缺少有效租户或用户上下文")
	}
	return claims.TenantID, claims.UserID, nil
}

func isUniqueConstraintErr(err error) bool {
	return database.ClassifyError(err) == database.ErrorDuplicateKey
}

func toTagCategoryInfo(c *model.TagCategory, tagCount int64) *systemv1.TagCategoryInfo {
	if c == nil {
		return nil
	}
	return &systemv1.TagCategoryInfo{
		Id:                c.ID.Int64(),
		TenantId:          c.TenantID,
		CategoryCode:      c.CategoryCode,
		CategoryName:      c.CategoryName,
		SelectionMode:     int32(c.SelectionMode),
		SelectionModeName: tagSelectionModeLabel(c.SelectionMode),
		MaxSelectCount:    int32(c.MaxSelectCount),
		Sort:              int32(c.Sort),
		Remark:            c.Remark,
		Status:            int32(c.Status),
		StatusName:        tagStatusLabel(c.Status),
		TagCount:          tagCount,
		LockVersion:       c.LockVersion,
		CreateTime:        formatTagTime(c.CreateTime),
		UpdateTime:        formatTagTime(c.UpdateTime),
	}
}

func toTagInfo(t *model.Tag) *systemv1.TagInfo {
	if t == nil {
		return nil
	}
	return &systemv1.TagInfo{
		Id:          t.ID.Int64(),
		TenantId:    t.TenantID,
		CategoryId:  t.CategoryID.Int64(),
		ParentId:    t.ParentID.Int64(),
		Ancestors:   t.Ancestors,
		Depth:       int32(t.Depth),
		TagCode:     t.TagCode,
		TagName:     t.TagName,
		Sort:        int32(t.Sort),
		Remark:      t.Remark,
		Status:      int32(t.Status),
		StatusName:  tagStatusLabel(t.Status),
		LockVersion: t.LockVersion,
		CreateTime:  formatTagTime(t.CreateTime),
		UpdateTime:  formatTagTime(t.UpdateTime),
		Children:    make([]*systemv1.TagInfo, 0),
	}
}

// ListTagCategories 分页查询当前租户标签分类列表。
func (s *SystemServer) ListTagCategories(ctx context.Context, req *systemv1.ListTagCategoriesRequest) (*systemv1.ListTagCategoriesResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, _, err := s.requireTagPermission(ctx, permTagCategoryView)
	if err != nil {
		return nil, err
	}
	if req != nil && req.GetHasStatus() {
		if err := validateTagStatus(req.GetStatus()); err != nil {
			return nil, err
		}
	}

	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	query := s.svcCtx.DB.WithContext(ctx).Model(&model.TagCategory{}).
		Where("tenant_id = ? AND is_deleted = 0", tenantID)
	if name := strings.TrimSpace(req.GetName()); name != "" {
		query = query.Where("category_name LIKE ?", "%"+name+"%")
	}
	if code := strings.ToLower(strings.TrimSpace(req.GetCode())); code != "" {
		query = query.Where("category_code LIKE ?", "%"+code+"%")
	}
	if req.GetHasStatus() {
		query = query.Where("status = ?", req.GetStatus())
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "count tag categories failed",
			logger.Event("system.tag_category.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count tag categories failed")
	}

	var categories []model.TagCategory
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, create_time asc, id asc").Offset(offset).Limit(int(size)).Find(&categories).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "list tag categories failed",
			logger.Event("system.tag_category.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list tag categories failed")
	}

	countMap := make(map[int64]int64, len(categories))
	if len(categories) > 0 {
		catIDs := make([]int64, 0, len(categories))
		for i := range categories {
			catIDs = append(catIDs, categories[i].ID.Int64())
		}
		type catCountRow struct {
			CategoryID int64 `gorm:"column:category_id"`
			Cnt        int64 `gorm:"column:cnt"`
		}
		var rows []catCountRow
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Tag{}).
			Select("category_id, COUNT(1) AS cnt").
			Where("tenant_id = ? AND category_id IN ? AND is_deleted = 0", tenantID, catIDs).
			Group("category_id").
			Scan(&rows).Error; err != nil {
			logger.Component("system.tag").Error(ctx, "count tags by category failed",
				logger.Event("system.tag_category.count_tags.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "count tags by category failed")
		}
		for _, r := range rows {
			countMap[r.CategoryID] = r.Cnt
		}
	}

	records := make([]*systemv1.TagCategoryInfo, 0, len(categories))
	for i := range categories {
		c := &categories[i]
		records = append(records, toTagCategoryInfo(c, countMap[c.ID.Int64()]))
	}
	return &systemv1.ListTagCategoriesResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetTagCategoryDetail 查询当前租户标签分类详情。
func (s *SystemServer) GetTagCategoryDetail(ctx context.Context, req *systemv1.GetTagCategoryDetailRequest) (*systemv1.GetTagCategoryDetailResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, _, err := s.requireTagPermission(ctx, permTagCategoryView)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("分类ID必须为正整数")
	}

	var category model.TagCategory
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
		First(&category).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, tagBizErr(xerr.TagCategoryNotFound)
		}
		logger.Component("system.tag").Error(ctx, "query tag category detail failed",
			logger.Event("system.tag_category.detail.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query tag category detail failed")
	}

	var tagCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Tag{}).
		Where("tenant_id = ? AND category_id = ? AND is_deleted = 0", tenantID, category.ID).
		Count(&tagCount).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "count category tags failed",
			logger.Event("system.tag_category.detail_count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count category tags failed")
	}

	return &systemv1.GetTagCategoryDetailResponse{
		Category: toTagCategoryInfo(&category, tagCount),
	}, nil
}

// CreateTagCategory 新增当前租户标签分类。
func (s *SystemServer) CreateTagCategory(ctx context.Context, req *systemv1.CreateTagCategoryRequest) (*systemv1.TagMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagCategoryCreate)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, tagParamErr("请求参数不能为空")
	}

	code, err := normalizeTagCode(req.GetCategoryCode())
	if err != nil {
		return nil, err
	}
	name, remark, err := validateTagNameAndRemark(req.GetCategoryName(), req.GetRemark(), req.GetSort())
	if err != nil {
		return nil, err
	}
	if err := validateTagSelectionRule(req.GetSelectionMode(), req.GetMaxSelectCount()); err != nil {
		return nil, err
	}

	// 编码在租户内唯一，且被逻辑删除记录占用后仍不可复用
	var dupCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.TagCategory{}).
		Where("tenant_id = ? AND category_code = ?", tenantID, code).
		Count(&dupCount).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "check tag category code duplicate failed",
			logger.Event("system.tag_category.dup_check.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "check tag category duplicate failed")
	}
	if dupCount > 0 {
		return nil, tagBizErr(xerr.TagCategoryCodeDuplicate)
	}

	now := time.Now()
	category := model.TagCategory{
		ID:             snowflake.ID(snowflake.GenID()),
		TenantID:       tenantID,
		CategoryCode:   code,
		CategoryName:   name,
		SelectionMode:  int(req.GetSelectionMode()),
		MaxSelectCount: int(req.GetMaxSelectCount()),
		Sort:           int(req.GetSort()),
		Remark:         remark,
		LockVersion:    0,
		Status:         tagStatusEnabled,
		IsDeleted:      0,
		CreateUser:     snowflake.ID(userID),
		UpdateUser:     snowflake.ID(userID),
		CreateTime:     now,
		UpdateTime:     now,
	}
	if err := s.svcCtx.DB.WithContext(ctx).Create(&category).Error; err != nil {
		if isUniqueConstraintErr(err) {
			return nil, tagBizErr(xerr.TagCategoryCodeDuplicate)
		}
		logger.Component("system.tag").Error(ctx, "create tag category failed",
			logger.Event("system.tag_category.create.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "create tag category failed")
	}

	return &systemv1.TagMutationResponse{
		Id:          category.ID.Int64(),
		Status:      int32(category.Status),
		LockVersion: category.LockVersion,
	}, nil
}

// UpdateTagCategory 按乐观锁版本更新当前租户标签分类。
func (s *SystemServer) UpdateTagCategory(ctx context.Context, req *systemv1.UpdateTagCategoryRequest) (*systemv1.TagMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagCategoryEdit)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("分类ID必须为正整数")
	}
	if req.GetLockVersion() < 0 {
		return nil, tagParamErr("并发版本号无效")
	}

	name, remark, err := validateTagNameAndRemark(req.GetCategoryName(), req.GetRemark(), req.GetSort())
	if err != nil {
		return nil, err
	}
	if err := validateTagSelectionRule(req.GetSelectionMode(), req.GetMaxSelectCount()); err != nil {
		return nil, err
	}

	var result systemv1.TagMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.TagCategory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&existing).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagCategoryNotFound)
			}
			return err
		}
		if existing.LockVersion != req.GetLockVersion() {
			return tagBizErr(xerr.TagConflict)
		}
		nextVer := existing.LockVersion + 1
		res := tx.Model(&model.TagCategory{}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND lock_version = ?", tenantID, req.GetId(), req.GetLockVersion()).
			Updates(map[string]any{
				"category_name":    name,
				"selection_mode":   int(req.GetSelectionMode()),
				"max_select_count": int(req.GetMaxSelectCount()),
				"sort":             int(req.GetSort()),
				"remark":           remark,
				"lock_version":     nextVer,
				"update_user":      snowflake.ID(userID),
				"update_time":      time.Now(),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return tagBizErr(xerr.TagConflict)
		}
		result = systemv1.TagMutationResponse{
			Id:          existing.ID.Int64(),
			Status:      int32(existing.Status),
			LockVersion: nextVer,
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.tag").Error(ctx, "update tag category failed",
			logger.Event("system.tag_category.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update tag category failed")
	}
	return &result, nil
}

// ChangeTagCategoryStatus 按乐观锁版本切换标签分类状态（同状态幂等返回，不级联改写下级标签状态）。
func (s *SystemServer) ChangeTagCategoryStatus(ctx context.Context, req *systemv1.ChangeTagCategoryStatusRequest) (*systemv1.TagMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagCategoryStatus)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("分类ID必须为正整数")
	}
	if req.GetLockVersion() < 0 {
		return nil, tagParamErr("并发版本号无效")
	}
	if err := validateTagStatus(req.GetStatus()); err != nil {
		return nil, err
	}

	var result systemv1.TagMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.TagCategory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&existing).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagCategoryNotFound)
			}
			return err
		}
		if existing.Status == int(req.GetStatus()) {
			result = systemv1.TagMutationResponse{
				Id:          existing.ID.Int64(),
				Status:      int32(existing.Status),
				LockVersion: existing.LockVersion,
			}
			return nil
		}
		if existing.LockVersion != req.GetLockVersion() {
			return tagBizErr(xerr.TagConflict)
		}
		nextVer := existing.LockVersion + 1
		res := tx.Model(&model.TagCategory{}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND lock_version = ?", tenantID, req.GetId(), req.GetLockVersion()).
			Updates(map[string]any{
				"status":       int(req.GetStatus()),
				"lock_version": nextVer,
				"update_user":  snowflake.ID(userID),
				"update_time":  time.Now(),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return tagBizErr(xerr.TagConflict)
		}
		result = systemv1.TagMutationResponse{
			Id:          existing.ID.Int64(),
			Status:      req.GetStatus(),
			LockVersion: nextVer,
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.tag").Error(ctx, "change tag category status failed",
			logger.Event("system.tag_category.status.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "change tag category status failed")
	}
	return &result, nil
}

// RemoveTagCategory 按乐观锁版本逻辑删除空标签分类（若仍有未删除标签则拒绝删除）。
func (s *SystemServer) RemoveTagCategory(ctx context.Context, req *systemv1.RemoveTagCategoryRequest) (*systemv1.RemoveTagResultResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagCategoryDelete)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("分类ID必须为正整数")
	}
	if req.GetLockVersion() < 0 {
		return nil, tagParamErr("并发版本号无效")
	}

	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.TagCategory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&existing).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagCategoryNotFound)
			}
			return err
		}
		if existing.LockVersion != req.GetLockVersion() {
			return tagBizErr(xerr.TagConflict)
		}
		var tagCount int64
		if err := tx.Model(&model.Tag{}).
			Where("tenant_id = ? AND category_id = ? AND is_deleted = 0", tenantID, existing.ID).
			Count(&tagCount).Error; err != nil {
			return err
		}
		if tagCount > 0 {
			return tagBizErr(xerr.TagCategoryNotEmpty)
		}
		res := tx.Model(&model.TagCategory{}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND lock_version = ?", tenantID, existing.ID, req.GetLockVersion()).
			Updates(map[string]any{
				"is_deleted":   1,
				"lock_version": existing.LockVersion + 1,
				"update_user":  snowflake.ID(userID),
				"update_time":  time.Now(),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return tagBizErr(xerr.TagConflict)
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.tag").Error(ctx, "remove tag category failed",
			logger.Event("system.tag_category.remove.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "remove tag category failed")
	}
	return &systemv1.RemoveTagResultResponse{Success: true}, nil
}

// ListTags 分页查询当前租户标签平铺列表。
func (s *SystemServer) ListTags(ctx context.Context, req *systemv1.ListTagsRequest) (*systemv1.ListTagsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, _, err := s.requireTagPermission(ctx, permTagView)
	if err != nil {
		return nil, err
	}
	if req != nil && req.GetHasStatus() {
		if err := validateTagStatus(req.GetStatus()); err != nil {
			return nil, err
		}
	}

	current, size := normalizePage(req.GetCurrent(), req.GetSize())
	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Tag{}).
		Where("tenant_id = ? AND is_deleted = 0", tenantID)
	if req.GetCategoryId() > 0 {
		query = query.Where("category_id = ?", req.GetCategoryId())
	}
	if req.GetHasParentId() {
		query = query.Where("parent_id = ?", req.GetParentId())
	}
	if name := strings.TrimSpace(req.GetName()); name != "" {
		query = query.Where("tag_name LIKE ?", "%"+name+"%")
	}
	if code := strings.ToLower(strings.TrimSpace(req.GetCode())); code != "" {
		query = query.Where("tag_code LIKE ?", "%"+code+"%")
	}
	if req.GetHasStatus() {
		query = query.Where("status = ?", req.GetStatus())
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "count tags failed",
			logger.Event("system.tag.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count tags failed")
	}

	var tags []model.Tag
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, create_time asc, id asc").Offset(offset).Limit(int(size)).Find(&tags).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "list tags failed",
			logger.Event("system.tag.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list tags failed")
	}

	records := make([]*systemv1.TagInfo, 0, len(tags))
	for i := range tags {
		records = append(records, toTagInfo(&tags[i]))
	}
	return &systemv1.ListTagsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// GetTagDetail 查询当前租户标签详情。
func (s *SystemServer) GetTagDetail(ctx context.Context, req *systemv1.GetTagDetailRequest) (*systemv1.GetTagDetailResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, _, err := s.requireTagPermission(ctx, permTagView)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("标签ID必须为正整数")
	}

	var tag model.Tag
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
		First(&tag).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, tagBizErr(xerr.TagNotFound)
		}
		logger.Component("system.tag").Error(ctx, "query tag detail failed",
			logger.Event("system.tag.detail.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query tag detail failed")
	}
	return &systemv1.GetTagDetailResponse{
		Tag: toTagInfo(&tag),
	}, nil
}

// GetTagTree 查询指定分类的完整标签管理树（包含启用与停用节点，过滤结构孤立节点）。
func (s *SystemServer) GetTagTree(ctx context.Context, req *systemv1.GetTagTreeRequest) (*systemv1.GetTagTreeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, _, err := s.requireTagPermission(ctx, permTagView)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetCategoryId() <= 0 {
		return nil, tagParamErr("分类ID必须为正整数")
	}

	var category model.TagCategory
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetCategoryId()).
		First(&category).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, tagBizErr(xerr.TagCategoryNotFound)
		}
		logger.Component("system.tag").Error(ctx, "query category for tag tree failed",
			logger.Event("system.tag.tree_category_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query category for tag tree failed")
	}

	var tags []model.Tag
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND category_id = ? AND is_deleted = 0", tenantID, category.ID).
		Order("sort asc, create_time asc, id asc").
		Find(&tags).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "query tags for tree failed",
			logger.Event("system.tag.tree.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query tags for tree failed")
	}

	nodes := make(map[int64]*systemv1.TagInfo, len(tags))
	for i := range tags {
		nodes[tags[i].ID.Int64()] = toTagInfo(&tags[i])
	}

	roots := make([]*systemv1.TagInfo, 0)
	for i := range tags {
		t := &tags[i]
		node := nodes[t.ID.Int64()]
		pid := t.ParentID.Int64()
		if pid == 0 {
			roots = append(roots, node)
		} else if parent, ok := nodes[pid]; ok {
			parent.Children = append(parent.Children, node)
		}
	}

	return &systemv1.GetTagTreeResponse{
		Tree: roots,
	}, nil
}

// GetTagOptions 查询指定分类下分类、祖先链与自身均启用的有效标签选项。
func (s *SystemServer) GetTagOptions(ctx context.Context, req *systemv1.GetTagOptionsRequest) (*systemv1.GetTagOptionsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, _, err := s.requireTagPermission(ctx, permTagView)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetCategoryId() <= 0 {
		return nil, tagParamErr("分类ID必须为正整数")
	}

	var category model.TagCategory
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetCategoryId()).
		First(&category).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, tagBizErr(xerr.TagCategoryNotFound)
		}
		logger.Component("system.tag").Error(ctx, "query category for tag options failed",
			logger.Event("system.tag.options_category_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query category for tag options failed")
	}

	if category.Status != tagStatusEnabled {
		return &systemv1.GetTagOptionsResponse{Options: []*systemv1.TagOptionInfo{}}, nil
	}

	var tags []model.Tag
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("tenant_id = ? AND category_id = ? AND is_deleted = 0", tenantID, category.ID).
		Order("sort asc, create_time asc, id asc").
		Find(&tags).Error; err != nil {
		logger.Component("system.tag").Error(ctx, "query tags for options failed",
			logger.Event("system.tag.options.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query tags for options failed")
	}

	tagMap := make(map[int64]*model.Tag, len(tags))
	for i := range tags {
		tagMap[tags[i].ID.Int64()] = &tags[i]
	}

	options := make([]*systemv1.TagOptionInfo, 0)
	for i := range tags {
		t := &tags[i]
		if t.Status != tagStatusEnabled {
			continue
		}
		if !isValidEnabledTagPath(&category, t, tagMap) {
			continue
		}
		options = append(options, &systemv1.TagOptionInfo{
			Id:       t.ID.Int64(),
			TagCode:  t.TagCode,
			TagName:  t.TagName,
			ParentId: t.ParentID.Int64(),
			Depth:    int32(t.Depth),
			Sort:     int32(t.Sort),
		})
	}
	return &systemv1.GetTagOptionsResponse{Options: options}, nil
}

func isValidEnabledTagPath(category *model.TagCategory, tag *model.Tag, tagMap map[int64]*model.Tag) bool {
	visited := map[int64]struct{}{tag.ID.Int64(): {}}
	var reversedParents []string
	pid := tag.ParentID.Int64()
	for pid != 0 {
		if _, dup := visited[pid]; dup {
			return false
		}
		visited[pid] = struct{}{}
		parent, ok := tagMap[pid]
		if !ok || parent.CategoryID != category.ID {
			return false
		}
		if parent.Status != tagStatusEnabled {
			return false
		}
		reversedParents = append(reversedParents, strconv.FormatInt(parent.ID.Int64(), 10))
		pid = parent.ParentID.Int64()
	}
	for l, r := 0, len(reversedParents)-1; l < r; l, r = l+1, r-1 {
		reversedParents[l], reversedParents[r] = reversedParents[r], reversedParents[l]
	}
	expectedAncestors := "0"
	if len(reversedParents) > 0 {
		expectedAncestors = "0," + strings.Join(reversedParents, ",")
	}
	return tag.Ancestors == expectedAncestors && tag.Depth == len(reversedParents)+1
}

func ancestorsContainID(ancestors string, targetID int64) bool {
	if ancestors == "" || targetID <= 0 {
		return false
	}
	needle := strconv.FormatInt(targetID, 10)
	for _, seg := range strings.Split(ancestors, ",") {
		if seg == needle {
			return true
		}
	}
	return false
}

func resolveTagPlacement(parentID, categoryID, movingTagID int64, tagMap map[int64]*model.Tag) (string, int, error) {
	if parentID < 0 {
		return "", 0, tagBizErr(xerr.TagParentInvalid)
	}
	if parentID == 0 {
		return "0", 1, nil
	}
	parent, ok := tagMap[parentID]
	if !ok || parent.CategoryID.Int64() != categoryID {
		return "", 0, tagBizErr(xerr.TagParentInvalid)
	}
	if movingTagID > 0 && (parent.ID.Int64() == movingTagID || ancestorsContainID(parent.Ancestors, movingTagID)) {
		return "", 0, tagBizErr(xerr.TagCycleDetected)
	}
	depth := parent.Depth + 1
	if depth > tagMaxDepth {
		return "", 0, tagBizErr(xerr.TagDepthExceeded)
	}
	return fmt.Sprintf("%s,%d", parent.Ancestors, parent.ID.Int64()), depth, nil
}

// CreateTag 在分类锁保护下新增根标签或子标签。
func (s *SystemServer) CreateTag(ctx context.Context, req *systemv1.CreateTagRequest) (*systemv1.TagMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagCreate)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetCategoryId() <= 0 {
		return nil, tagParamErr("所属分类ID必须为正整数")
	}

	code, err := normalizeTagCode(req.GetTagCode())
	if err != nil {
		return nil, err
	}
	name, remark, err := validateTagNameAndRemark(req.GetTagName(), req.GetRemark(), req.GetSort())
	if err != nil {
		return nil, err
	}

	var result systemv1.TagMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var category model.TagCategory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetCategoryId()).
			First(&category).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagCategoryNotFound)
			}
			return err
		}

		var tags []model.Tag
		if err := tx.Where("tenant_id = ? AND category_id = ? AND is_deleted = 0", tenantID, category.ID).Find(&tags).Error; err != nil {
			return err
		}
		tagMap := make(map[int64]*model.Tag, len(tags))
		for i := range tags {
			tagMap[tags[i].ID.Int64()] = &tags[i]
		}

		ancestors, depth, err := resolveTagPlacement(req.GetParentId(), category.ID.Int64(), 0, tagMap)
		if err != nil {
			return err
		}

		// 同租户同分类下编码唯一，且逻辑删除后仍不可复用
		var dupCount int64
		if err := tx.Model(&model.Tag{}).
			Where("tenant_id = ? AND category_id = ? AND tag_code = ?", tenantID, category.ID, code).
			Count(&dupCount).Error; err != nil {
			return err
		}
		if dupCount > 0 {
			return tagBizErr(xerr.TagCodeDuplicate)
		}

		now := time.Now()
		tag := model.Tag{
			ID:          snowflake.ID(snowflake.GenID()),
			TenantID:    tenantID,
			CategoryID:  category.ID,
			ParentID:    snowflake.ID(req.GetParentId()),
			Ancestors:   ancestors,
			Depth:       depth,
			TagCode:     code,
			TagName:     name,
			Sort:        int(req.GetSort()),
			Remark:      remark,
			LockVersion: 0,
			Status:      tagStatusEnabled,
			IsDeleted:   0,
			CreateUser:  snowflake.ID(userID),
			UpdateUser:  snowflake.ID(userID),
			CreateTime:  now,
			UpdateTime:  now,
		}
		if err := tx.Create(&tag).Error; err != nil {
			if isUniqueConstraintErr(err) {
				return tagBizErr(xerr.TagCodeDuplicate)
			}
			return err
		}
		result = systemv1.TagMutationResponse{
			Id:          tag.ID.Int64(),
			Status:      int32(tag.Status),
			LockVersion: tag.LockVersion,
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.tag").Error(ctx, "create tag failed",
			logger.Event("system.tag.create.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "create tag failed")
	}
	return &result, nil
}

// UpdateTag 在分类聚合锁与资源乐观锁保护下编辑标签或移动标签子树。
func (s *SystemServer) UpdateTag(ctx context.Context, req *systemv1.UpdateTagRequest) (*systemv1.TagMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagEdit)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("标签ID必须为正整数")
	}
	if req.GetLockVersion() < 0 {
		return nil, tagParamErr("并发版本号无效")
	}

	name, remark, err := validateTagNameAndRemark(req.GetTagName(), req.GetRemark(), req.GetSort())
	if err != nil {
		return nil, err
	}

	var result systemv1.TagMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var snapshot model.Tag
		if err := tx.Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).First(&snapshot).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagNotFound)
			}
			return err
		}

		// 先锁定所属分类行作为树聚合锁
		var category model.TagCategory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, snapshot.CategoryID).
			First(&category).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagCategoryNotFound)
			}
			return err
		}

		var current model.Tag
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&current).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagNotFound)
			}
			return err
		}
		if current.LockVersion != req.GetLockVersion() {
			return tagBizErr(xerr.TagConflict)
		}

		var tags []model.Tag
		if err := tx.Where("tenant_id = ? AND category_id = ? AND is_deleted = 0", tenantID, current.CategoryID).Find(&tags).Error; err != nil {
			return err
		}
		tagMap := make(map[int64]*model.Tag, len(tags))
		for i := range tags {
			tagMap[tags[i].ID.Int64()] = &tags[i]
		}

		newAncestors, newDepth, err := resolveTagPlacement(req.GetParentId(), current.CategoryID.Int64(), current.ID.Int64(), tagMap)
		if err != nil {
			return err
		}

		depthDelta := newDepth - current.Depth
		var descendants []*model.Tag
		for i := range tags {
			t := &tags[i]
			if ancestorsContainID(t.Ancestors, current.ID.Int64()) {
				if t.Depth+depthDelta > tagMaxDepth {
					return tagBizErr(xerr.TagDepthExceeded)
				}
				descendants = append(descendants, t)
			}
		}

		now := time.Now()
		nextVer := current.LockVersion + 1
		res := tx.Model(&model.Tag{}).
			Where("tenant_id = ? AND category_id = ? AND id = ? AND is_deleted = 0 AND lock_version = ?",
				tenantID, current.CategoryID, current.ID, req.GetLockVersion()).
			Updates(map[string]any{
				"parent_id":    snowflake.ID(req.GetParentId()),
				"ancestors":    newAncestors,
				"depth":        newDepth,
				"tag_name":     name,
				"sort":         int(req.GetSort()),
				"remark":       remark,
				"lock_version": nextVer,
				"update_user":  snowflake.ID(userID),
				"update_time":  now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return tagBizErr(xerr.TagConflict)
		}

		// 若父节点发生变化，原子更新全部后代节点的 ancestors、depth 与 lock_version
		if current.ParentID.Int64() != req.GetParentId() && len(descendants) > 0 {
			sort.Slice(descendants, func(i, j int) bool {
				return descendants[i].Depth < descendants[j].Depth
			})
			oldPrefix := fmt.Sprintf("%s,%d", current.Ancestors, current.ID.Int64())
			newPrefix := fmt.Sprintf("%s,%d", newAncestors, current.ID.Int64())
			for _, desc := range descendants {
				if !strings.HasPrefix(desc.Ancestors, oldPrefix) {
					return tagBizErr(xerr.TagParentInvalid)
				}
				updatedAncestors := newPrefix + desc.Ancestors[len(oldPrefix):]
				descRes := tx.Model(&model.Tag{}).
					Where("tenant_id = ? AND category_id = ? AND id = ? AND is_deleted = 0 AND lock_version = ?",
						tenantID, current.CategoryID, desc.ID, desc.LockVersion).
					Updates(map[string]any{
						"ancestors":    updatedAncestors,
						"depth":        desc.Depth + depthDelta,
						"lock_version": desc.LockVersion + 1,
						"update_user":  snowflake.ID(userID),
						"update_time":  now,
					})
				if descRes.Error != nil {
					return descRes.Error
				}
				if descRes.RowsAffected != 1 {
					return tagBizErr(xerr.TagConflict)
				}
			}
		}

		result = systemv1.TagMutationResponse{
			Id:          current.ID.Int64(),
			Status:      int32(current.Status),
			LockVersion: nextVer,
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.tag").Error(ctx, "update tag failed",
			logger.Event("system.tag.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update tag failed")
	}
	return &result, nil
}

// ChangeTagStatus 按乐观锁版本切换标签自身状态（同状态幂等返回，不级联改写子标签保存状态）。
func (s *SystemServer) ChangeTagStatus(ctx context.Context, req *systemv1.ChangeTagStatusRequest) (*systemv1.TagMutationResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagStatus)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("标签ID必须为正整数")
	}
	if req.GetLockVersion() < 0 {
		return nil, tagParamErr("并发版本号无效")
	}
	if err := validateTagStatus(req.GetStatus()); err != nil {
		return nil, err
	}

	var result systemv1.TagMutationResponse
	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var snapshot model.Tag
		if err := tx.Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).First(&snapshot).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagNotFound)
			}
			return err
		}

		var category model.TagCategory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, snapshot.CategoryID).
			First(&category).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagCategoryNotFound)
			}
			return err
		}

		var current model.Tag
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&current).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagNotFound)
			}
			return err
		}
		if current.Status == int(req.GetStatus()) {
			result = systemv1.TagMutationResponse{
				Id:          current.ID.Int64(),
				Status:      int32(current.Status),
				LockVersion: current.LockVersion,
			}
			return nil
		}
		if current.LockVersion != req.GetLockVersion() {
			return tagBizErr(xerr.TagConflict)
		}

		nextVer := current.LockVersion + 1
		res := tx.Model(&model.Tag{}).
			Where("tenant_id = ? AND category_id = ? AND id = ? AND is_deleted = 0 AND lock_version = ?",
				tenantID, current.CategoryID, current.ID, req.GetLockVersion()).
			Updates(map[string]any{
				"status":       int(req.GetStatus()),
				"lock_version": nextVer,
				"update_user":  snowflake.ID(userID),
				"update_time":  time.Now(),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return tagBizErr(xerr.TagConflict)
		}
		result = systemv1.TagMutationResponse{
			Id:          current.ID.Int64(),
			Status:      req.GetStatus(),
			LockVersion: nextVer,
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.tag").Error(ctx, "change tag status failed",
			logger.Event("system.tag.status.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "change tag status failed")
	}
	return &result, nil
}

// RemoveTag 按乐观锁版本逻辑删除叶子标签（若存在未删除子标签则拒绝删除）。
func (s *SystemServer) RemoveTag(ctx context.Context, req *systemv1.RemoveTagRequest) (*systemv1.RemoveTagResultResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	tenantID, userID, err := s.requireTagPermission(ctx, permTagDelete)
	if err != nil {
		return nil, err
	}
	if req == nil || req.GetId() <= 0 {
		return nil, tagParamErr("标签ID必须为正整数")
	}
	if req.GetLockVersion() < 0 {
		return nil, tagParamErr("并发版本号无效")
	}

	err = s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var snapshot model.Tag
		if err := tx.Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).First(&snapshot).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagNotFound)
			}
			return err
		}

		var category model.TagCategory
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, snapshot.CategoryID).
			First(&category).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagCategoryNotFound)
			}
			return err
		}

		var current model.Tag
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND id = ? AND is_deleted = 0", tenantID, req.GetId()).
			First(&current).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return tagBizErr(xerr.TagNotFound)
			}
			return err
		}
		if current.LockVersion != req.GetLockVersion() {
			return tagBizErr(xerr.TagConflict)
		}

		var childCount int64
		if err := tx.Model(&model.Tag{}).
			Where("tenant_id = ? AND category_id = ? AND parent_id = ? AND is_deleted = 0",
				tenantID, current.CategoryID, current.ID).
			Count(&childCount).Error; err != nil {
			return err
		}
		if childCount > 0 {
			return tagBizErr(xerr.TagHasChildren)
		}

		res := tx.Model(&model.Tag{}).
			Where("tenant_id = ? AND category_id = ? AND id = ? AND is_deleted = 0 AND lock_version = ?",
				tenantID, current.CategoryID, current.ID, req.GetLockVersion()).
			Updates(map[string]any{
				"is_deleted":   1,
				"lock_version": current.LockVersion + 1,
				"update_user":  snowflake.ID(userID),
				"update_time":  time.Now(),
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return tagBizErr(xerr.TagConflict)
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		logger.Component("system.tag").Error(ctx, "remove tag failed",
			logger.Event("system.tag.remove.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "remove tag failed")
	}
	return &systemv1.RemoveTagResultResponse{Success: true}, nil
}
