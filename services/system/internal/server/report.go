// Package server 提供部门月报的受权数据集，报表引擎不得直接查询用户表。
package server

import (
	"context"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sort"
	"strings"
	"time"
)

// GetDepartmentMonthlyReport 从真实用户记录按DataScope取数后聚合，最多处理5000条可见用户。
func (s *SystemServer) GetDepartmentMonthlyReport(ctx context.Context, req *systemv1.DepartmentMonthlyReportRequest) (*systemv1.DepartmentMonthlyReportResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "月份不能为空")
	}
	start, err := time.ParseInLocation("2006-01", req.Month, time.FixedZone("Asia/Shanghai", 8*60*60))
	if err != nil || start.Year() < 2000 || start.Year() > 2100 {
		return nil, status.Error(codes.InvalidArgument, "月份格式应为YYYY-MM，范围2000–2100")
	}
	actor, actorCtx, err := s.currentActorWithScope(ctx)
	if err != nil {
		return nil, err
	}
	if !isSuperAdmin(strings.Join(actor.Roles, ",")) && !hasPermission(actor.Permissions, "report:preview") {
		return nil, status.Error(codes.PermissionDenied, "无报表预览权限")
	}
	scoped, err := s.resolveUserDataScopeForActor(actorCtx, actor)
	if err != nil {
		return nil, err
	}
	startUTC := start.UTC()
	endUTC := start.AddDate(0, 1, 0).UTC()

	var visibleCount int64
	if err = s.svcCtx.DB.WithContext(scoped).Model(&model.User{}).
		Where("is_deleted = 0 AND create_time < ?", endUTC).
		Count(&visibleCount).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询报表数据失败")
	}
	if visibleCount > 5000 {
		return nil, status.Error(codes.ResourceExhausted, "可见数据超过首期报表5000行上限")
	}
	if visibleCount == 0 {
		return &systemv1.DepartmentMonthlyReportResponse{}, nil
	}

	type deptMonthlyAgg struct {
		DeptID      int64 `gorm:"column:dept_id"`
		TotalUsers  int64 `gorm:"column:total_users"`
		NewUsers    int64 `gorm:"column:new_users"`
		ActiveUsers int64 `gorm:"column:active_users"`
	}
	var aggs []deptMonthlyAgg
	if err = s.svcCtx.DB.WithContext(scoped).Model(&model.User{}).
		Select(
			"COALESCE(dept_id, 0) AS dept_id, "+
				"COUNT(*) AS total_users, "+
				"COUNT(CASE WHEN create_time >= ? THEN 1 END) AS new_users, "+
				"COUNT(CASE WHEN status = 1 THEN 1 END) AS active_users",
			startUTC,
		).
		Where("is_deleted = 0 AND create_time < ?", endUTC).
		Group("dept_id").
		Find(&aggs).Error; err != nil {
		return nil, status.Error(codes.Internal, "查询报表数据失败")
	}

	rows := make(map[int64]*systemv1.DepartmentMonthlyReportRow, len(aggs))
	ids := make([]int64, 0, len(aggs))
	for _, agg := range aggs {
		r := rows[agg.DeptID]
		if r == nil {
			r = &systemv1.DepartmentMonthlyReportRow{DeptId: agg.DeptID, DeptName: "未分配部门"}
			rows[agg.DeptID] = r
			ids = append(ids, agg.DeptID)
		}
		r.TotalUsers += agg.TotalUsers
		r.NewUsers += agg.NewUsers
		r.ActiveUsers += agg.ActiveUsers
	}
	if len(ids) > 0 {
		var depts []model.Dept
		if err = s.svcCtx.DB.WithContext(ctx).Select("id", "dept_name").Where("id IN ? AND is_deleted = 0", ids).Find(&depts).Error; err != nil {
			return nil, status.Error(codes.Internal, "查询报表部门失败")
		}
		for _, dept := range depts {
			if r := rows[dept.ID.Int64()]; r != nil {
				r.DeptName = dept.DeptName
			}
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := &systemv1.DepartmentMonthlyReportResponse{}
	for _, id := range ids {
		out.Rows = append(out.Rows, rows[id])
	}
	return out, nil
}
