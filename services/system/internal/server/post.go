package server

import (
	"context"
	"errors"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// ListPosts 分页查询系统岗位列表（自动遵循多租户隔离）。
func (s *SystemServer) ListPosts(ctx context.Context, req *systemv1.ListPostsRequest) (*systemv1.ListPostsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	current, size := normalizePage(req.GetCurrent(), req.GetSize())

	query := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).Where("is_deleted = 0")
	if code := strings.TrimSpace(req.GetPostCode()); code != "" {
		query = query.Where("post_code LIKE ?", "%"+code+"%")
	}
	if name := strings.TrimSpace(req.GetPostName()); name != "" {
		query = query.Where("post_name LIKE ?", "%"+name+"%")
	}
	if req.GetCategory() > 0 {
		query = query.Where("category = ?", req.GetCategory())
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		logger.Component("system.post").Error(ctx, "count posts failed",
			logger.Event("system.post.count.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "count posts failed")
	}

	var posts []model.Post
	offset := int((current - 1) * size)
	if err := query.Order("sort asc, id desc").Offset(offset).Limit(int(size)).Find(&posts).Error; err != nil {
		logger.Component("system.post").Error(ctx, "list posts failed",
			logger.Event("system.post.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "list posts failed")
	}

	records := make([]*systemv1.PostInfo, 0, len(posts))
	for _, p := range posts {
		records = append(records, &systemv1.PostInfo{
			Id:       p.ID.Int64(),
			TenantId: p.TenantID,
			Category: int32(p.Category),
			PostCode: p.PostCode,
			PostName: p.PostName,
			Sort:     int32(p.Sort),
			Remark:   p.Remark,
			Status:   int32(p.Status),
		})
	}

	return &systemv1.ListPostsResponse{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
	}, nil
}

// SavePost 新增或修改系统岗位（校验同租户下 post_code 唯一性）。
func (s *SystemServer) SavePost(ctx context.Context, req *systemv1.SavePostRequest) (*systemv1.SavePostResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	postCode := strings.TrimSpace(req.GetPostCode())
	postName := strings.TrimSpace(req.GetPostName())
	if postCode == "" || postName == "" {
		return nil, status.Error(codes.InvalidArgument, "post_code and post_name cannot be empty")
	}

	category := int(req.GetCategory())
	if category <= 0 {
		category = 1
	}
	postStatus := int(req.GetStatus())
	if postStatus <= 0 {
		postStatus = 1
	}

	if req.GetId() <= 0 {
		var dupCount int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).
			Where("post_code = ? AND is_deleted = 0", postCode).
			Count(&dupCount).Error; err != nil {
			return nil, status.Error(codes.Internal, "check duplicate post_code failed")
		}
		if dupCount > 0 {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "当前租户下该岗位编码已存在"))
		}

		post := model.Post{
			ID:       snowflake.NextID(),
			Category: category,
			PostCode: postCode,
			PostName: postName,
			Sort:     int(req.GetSort()),
			Remark:   strings.TrimSpace(req.GetRemark()),
			Status:   postStatus,
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&post).Error; err != nil {
			logger.Component("system.post").Error(ctx, "create post failed",
				logger.Event("system.post.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create post failed")
		}
		return &systemv1.SavePostResponse{Id: post.ID.Int64()}, nil
	}

	var existing model.Post
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.GetId()).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "岗位不存在")
		}
		return nil, status.Error(codes.Internal, "query post failed")
	}

	var dupCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).
		Where("post_code = ? AND id <> ? AND is_deleted = 0", postCode, req.GetId()).
		Count(&dupCount).Error; err != nil {
		return nil, status.Error(codes.Internal, "check duplicate post_code failed")
	}
	if dupCount > 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, "当前租户下该岗位编码已存在"))
	}

	updates := map[string]any{
		"category":  category,
		"post_code": postCode,
		"post_name": postName,
		"sort":      int(req.GetSort()),
		"remark":    strings.TrimSpace(req.GetRemark()),
		"status":    postStatus,
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).Where("id = ? AND is_deleted = 0", req.GetId()).Updates(updates).Error; err != nil {
		logger.Component("system.post").Error(ctx, "update post failed",
			logger.Event("system.post.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update post failed")
	}
	return &systemv1.SavePostResponse{Id: existing.ID.Int64()}, nil
}

// DeletePosts 批量逻辑删除系统岗位。
func (s *SystemServer) DeletePosts(ctx context.Context, req *systemv1.DeletePostsRequest) (*systemv1.DeletePostsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.GetIds()) == 0 {
		return &systemv1.DeletePostsResponse{Affected: 0}, nil
	}

	res := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).Where("id IN ? AND is_deleted = 0", req.GetIds()).Update("is_deleted", 1)
	if res.Error != nil {
		logger.Component("system.post").Error(ctx, "delete posts failed",
			logger.Event("system.post.delete.failed"),
			logger.Err(res.Error),
		)
		return nil, status.Error(codes.Internal, "delete posts failed")
	}
	return &systemv1.DeletePostsResponse{Affected: res.RowsAffected}, nil
}
