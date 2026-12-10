package server

import (
	"context"
	"errors"
	"strings"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// GetDeptTree 获取系统部门树形结构。
func (s *SystemServer) GetDeptTree(ctx context.Context, req *systemv1.GetDeptTreeRequest) (*systemv1.GetDeptTreeResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}

	name := strings.TrimSpace(req.GetDeptName())
	var depts []model.Dept
	var err error
	if name == "" {
		depts, err = s.loadTenantDepts(ctx)
	} else {
		err = s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).
			Where("is_deleted = 0 AND dept_name LIKE ?", "%"+name+"%").
			Order("sort asc, id asc").
			Find(&depts).Error
	}
	if err != nil {
		logger.Component("system.dept").Error(ctx, "query depts failed",
			logger.Event("system.dept.list.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query depts failed")
	}

	return &systemv1.GetDeptTreeResponse{
		Tree: buildDeptTree(depts),
	}, nil
}

func (s *SystemServer) loadTenantDepts(ctx context.Context) ([]model.Dept, error) {
	load := func(loadCtx context.Context) ([]model.Dept, error) {
		loadCtx = database.WithDataScope(loadCtx, database.DataScope{Type: database.DataScopeAll})
		var depts []model.Dept
		if err := s.svcCtx.DB.WithContext(loadCtx).
			Model(&model.Dept{}).
			Where("is_deleted = 0").
			Order("sort asc, id asc").
			Find(&depts).Error; err != nil {
			return nil, err
		}
		return depts, nil
	}
	tid := tenant.FromTenant(ctx)
	if s.deptTreeCache != nil && tid != "" {
		return s.deptTreeCache.GetOrLoadInScopeWithGeneration(ctx, tid, "all", 5*time.Minute, load)
	}
	return load(ctx)
}

func (s *SystemServer) invalidateDeptTreeCache(ctx context.Context, tenantID string) {
	if s == nil || s.deptTreeCache == nil || strings.TrimSpace(tenantID) == "" {
		return
	}
	_ = s.deptTreeCache.InvalidateScope(ctx, tenantID)
}

// SaveDept 新增或更新部门信息。
func (s *SystemServer) SaveDept(ctx context.Context, req *systemv1.SaveDeptRequest) (*systemv1.SaveDeptResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req.ParentId < 0 {
		return nil, status.Error(codes.InvalidArgument, "父部门ID无效")
	}
	if err := s.validateDeptParent(ctx, req.Id, req.ParentId); err != nil {
		return nil, err
	}

	if req.Id == 0 {
		deptName := strings.TrimSpace(req.DeptName)
		if deptName == "" {
			return nil, status.Error(codes.InvalidArgument, "dept_name cannot be empty")
		}
		fullName := strings.TrimSpace(req.FullName)
		if fullName == "" {
			fullName = deptName
		}
		dept := model.Dept{
			ID:       snowflake.ID(snowflake.GenID()),
			ParentID: snowflake.ID(req.ParentId),
			DeptName: deptName,
			FullName: fullName,
			Sort:     int(req.Sort),
			Remark:   strings.TrimSpace(req.Remark),
		}
		if err := s.svcCtx.DB.WithContext(ctx).Create(&dept).Error; err != nil {
			logger.Component("system.dept").Error(ctx, "create dept failed",
				logger.Event("system.dept.create.failed"),
				logger.Err(err),
			)
			return nil, status.Error(codes.Internal, "create dept failed")
		}
		s.invalidateDeptTreeCache(ctx, tenant.FromTenant(ctx))
		return &systemv1.SaveDeptResponse{Id: dept.ID.Int64()}, nil
	}

	deptName := strings.TrimSpace(req.DeptName)
	if deptName == "" {
		return nil, status.Error(codes.InvalidArgument, "dept_name cannot be empty")
	}
	var existing model.Dept
	if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&existing).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "部门不存在")
		}
		logger.Component("system.dept").Error(ctx, "query dept for update failed",
			logger.Event("system.dept.update_query.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "query dept failed")
	}

	fullName := strings.TrimSpace(req.FullName)
	if fullName == "" {
		fullName = deptName
	}
	updates := map[string]any{
		"parent_id": snowflake.ID(req.ParentId),
		"dept_name": deptName,
		"full_name": fullName,
		"sort":      int(req.Sort),
		"remark":    strings.TrimSpace(req.Remark),
	}
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).Where("id = ? AND is_deleted = 0", req.Id).Updates(updates).Error; err != nil {
		logger.Component("system.dept").Error(ctx, "update dept failed",
			logger.Event("system.dept.update.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "update dept failed")
	}

	s.invalidateDeptTreeCache(ctx, tenant.FromTenant(ctx))
	return &systemv1.SaveDeptResponse{Id: req.Id}, nil
}

// DeleteDepts 批量逻辑删除部门。
func (s *SystemServer) DeleteDepts(ctx context.Context, req *systemv1.DeleteDeptsRequest) (*systemv1.DeleteDeptsResponse, error) {
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "system database not initialized")
	}
	if req == nil || len(req.Ids) == 0 {
		return &systemv1.DeleteDeptsResponse{Affected: 0}, nil
	}

	var childCount int64
	if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).
		Where("parent_id IN ? AND is_deleted = 0", req.Ids).
		Count(&childCount).Error; err != nil {
		logger.Component("system.dept").Error(ctx, "check child depts failed",
			logger.Event("system.dept.child_check.failed"),
			logger.Err(err),
		)
		return nil, status.Error(codes.Internal, "check child depts failed")
	}
	if childCount > 0 {
		return nil, status.Error(codes.InvalidArgument, "存在子部门，无法直接删除")
	}

	res := s.svcCtx.DB.WithContext(ctx).Model(&model.Dept{}).Where("id IN ? AND is_deleted = 0", req.Ids).Update("is_deleted", 1)
	if res.Error != nil {
		logger.Component("system.dept").Error(ctx, "delete depts failed",
			logger.Event("system.dept.delete.failed"),
			logger.Err(res.Error),
		)
		return nil, status.Error(codes.Internal, "delete depts failed")
	}

	if res.RowsAffected > 0 {
		s.invalidateDeptTreeCache(ctx, tenant.FromTenant(ctx))
	}
	return &systemv1.DeleteDeptsResponse{Affected: res.RowsAffected}, nil
}

func buildDeptTree(depts []model.Dept) []*systemv1.DeptInfo {
	if len(depts) == 0 {
		return nil
	}

	nodes := make([]*systemv1.DeptInfo, len(depts))
	nodeMap := make(map[int64]*systemv1.DeptInfo, len(depts))
	for i, d := range depts {
		node := &systemv1.DeptInfo{
			Id:       d.ID.Int64(),
			TenantId: d.TenantID,
			ParentId: d.ParentID.Int64(),
			DeptName: d.DeptName,
			FullName: d.FullName,
			Sort:     int32(d.Sort),
			Remark:   d.Remark,
		}
		nodes[i] = node
		nodeMap[node.Id] = node
	}

	var roots []*systemv1.DeptInfo
	for _, node := range nodes {
		if node.ParentId != 0 {
			if parent, ok := nodeMap[node.ParentId]; ok {
				parent.Children = append(parent.Children, node)
				continue
			}
		}
		roots = append(roots, node)
	}
	return roots
}

// collectDeptAndChildIDs 递归收集当前租户下指定部门及其所有子孙部门的主键 ID 列表。
func (s *SystemServer) collectDeptAndChildIDs(ctx context.Context, rootDeptID int64) ([]int64, error) {
	if rootDeptID <= 0 {
		return nil, nil
	}
	depts, err := s.loadTenantDepts(ctx)
	if err != nil {
		return nil, status.Error(codes.Internal, "查询部门范围失败")
	}
	childrenMap := make(map[int64][]int64, len(depts))
	for _, d := range depts {
		pid := d.ParentID.Int64()
		childrenMap[pid] = append(childrenMap[pid], d.ID.Int64())
	}

	result := make([]int64, 0, 8)
	visited := make(map[int64]struct{})
	queue := []int64{rootDeptID}
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		if _, ok := visited[curr]; ok {
			continue
		}
		visited[curr] = struct{}{}
		result = append(result, curr)
		for _, childID := range childrenMap[curr] {
			if _, ok := visited[childID]; !ok {
				queue = append(queue, childID)
			}
		}
	}
	return result, nil
}

// validateDeptParent 校验父部门在当前租户存在且未删除，并防止将父部门设为自身或后代部门形成环。
func (s *SystemServer) validateDeptParent(ctx context.Context, selfID, parentID int64) error {
	if parentID <= 0 {
		return nil
	}
	if selfID > 0 && parentID == selfID {
		return status.Error(codes.InvalidArgument, "上级部门不能选择当前部门自身")
	}
	var depts []model.Dept
	if err := s.svcCtx.DB.WithContext(ctx).
		Select("id", "parent_id").
		Where("is_deleted = 0").
		Find(&depts).Error; err != nil {
		logger.Component("system.dept").Error(ctx, "query depts for parent check failed",
			logger.Event("system.dept.parent_check.failed"),
			logger.Err(err),
		)
		return status.Error(codes.Internal, "查询上级部门失败")
	}
	parentMap := make(map[int64]int64, len(depts))
	for _, d := range depts {
		parentMap[d.ID.Int64()] = d.ParentID.Int64()
	}
	if _, ok := parentMap[parentID]; !ok {
		return status.Error(codes.InvalidArgument, "上级部门不存在或不属于当前租户")
	}
	if selfID > 0 {
		visited := make(map[int64]struct{}, len(depts))
		curr := parentID
		for curr > 0 {
			if curr == selfID {
				return status.Error(codes.InvalidArgument, "上级部门不能为当前部门或其子部门")
			}
			if _, seen := visited[curr]; seen {
				return status.Error(codes.InvalidArgument, "部门层级存在循环引用")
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
