// Package server 实现受租户、管理权限和行级数据范围保护的目标用户查询。
package server

import (
	"context"
	"errors"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// GetUserDetail 按主键读取管理范围内的目标用户，冻结账号仍可查看和管理。
func (s *SystemServer) GetUserDetail(ctx context.Context, req *systemv1.GetUserDetailRequest) (*systemv1.GetUserDetailResponse, error) {
	if req == nil || req.UserId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "用户ID无效")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "系统数据库不可用")
	}
	actor, actorCtx, err := s.currentActorWithScope(ctx)
	if err != nil {
		return nil, err
	}
	if !actorCanRead(actor, "user:list") && !actorCanRead(actor, "user:edit") {
		return nil, status.Error(codes.PermissionDenied, "无权查询目标用户")
	}
	scopedCtx, err := s.resolveUserDataScopeForActor(actorCtx, actor)
	if err != nil {
		return nil, err
	}
	var user model.User
	if err := s.svcCtx.DB.WithContext(scopedCtx).Where("tenant_id = ? AND id = ? AND is_deleted = 0", actor.GetUser().GetTenantId(), req.UserId).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "用户不存在或不在可见范围内")
		}
		return nil, status.Error(codes.Internal, "查询用户失败")
	}
	record := toUserInfo(&user)
	if req.GetIncludeTranslations() {
		if err := s.attachUserTranslations(scopedCtx, []*systemv1.UserInfo{record}); err != nil {
			return nil, err
		}
	}
	return &systemv1.GetUserDetailResponse{User: record}, nil
}

func (s *SystemServer) validateUserRelations(ctx context.Context, req *systemv1.SaveUserRequest) error {
	if req.Status < 0 || req.Status > 2 {
		return status.Error(codes.InvalidArgument, "账号状态必须为1或2")
	}
	if req.DeptId < 0 {
		return status.Error(codes.InvalidArgument, "部门ID无效")
	}
	if req.DeptId > 0 {
		var count int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).Where("id = ? AND is_deleted = 0", req.DeptId).Count(&count).Error; err != nil {
			return status.Error(codes.Internal, "查询部门失败")
		}
		if count != 1 {
			return status.Error(codes.InvalidArgument, "部门不存在或不属于当前租户")
		}
	}
	_, ids, err := normalizeRoleIDs(req.PostId)
	if err != nil {
		return status.Error(codes.InvalidArgument, "岗位ID列表格式错误")
	}
	if len(ids) > 0 {
		var count int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Post{}).Where("id IN ? AND is_deleted = 0", ids).Count(&count).Error; err != nil {
			return status.Error(codes.Internal, "查询岗位失败")
		}
		if count != int64(len(ids)) {
			return status.Error(codes.InvalidArgument, "岗位不存在或不属于当前租户")
		}
	}
	return nil
}
