// Package report 验证报表目录在保存、失败恢复和远端删除中的基础元数据。
package report

import (
	"testing"

	reportv1 "github.com/go-blade/api/proto/report/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestReportDirectoryPersistsBaseFields 验证报表创建、失败恢复和删除中的基础元数据。
func TestReportDirectoryPersistsBaseFields(t *testing.T) {
	s, db, ctx, _, engine := fixture(t)
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1, DeptID: 101})
	created, err := s.SaveReport(ctx, &reportv1.SaveReportRequest{Name: "部门月报", Content: safeTemplate, OperationKey: "report-base-create-001"})
	require.NoError(t, err)
	var before Record
	require.NoError(t, db.WithContext(ctx).First(&before, created.Id).Error)
	require.Equal(t, snowflake.ID(1), before.CreateUser)
	require.Equal(t, snowflake.ID(101), before.CreateDept)
	require.Equal(t, snowflake.ID(1), before.UpdateUser)
	require.NotNil(t, before.CreateTime)
	require.NotNil(t, before.UpdateTime)
	require.False(t, before.CreateTime.IsZero())

	editor := &jwt.BladeClaims{TenantID: "100001", UserID: 2, DeptID: 202}
	editor.ID = "base-fields-editor-token"
	ctx = jwt.WithClaims(ctx, editor)
	session, err := s.OpenDesignSession(ctx, &reportv1.ReportRequest{Id: created.Id})
	require.NoError(t, err)
	edit := &reportv1.SaveReportRequest{Id: created.Id, Revision: created.Revision, Name: "新版月报", Content: safeTemplate, OperationKey: "report-base-edit-001", Session: session.Session}
	engine.failPut = true
	_, err = s.SaveReport(ctx, edit)
	require.Equal(t, codes.Unavailable, status.Code(err))
	var failed Record
	require.NoError(t, db.WithContext(ctx).First(&failed, created.Id).Error)
	require.Equal(t, "sync_failed", failed.State)
	require.Equal(t, snowflake.ID(2), failed.UpdateUser)
	require.Equal(t, before.CreateUser, failed.CreateUser)
	require.Equal(t, before.CreateDept, failed.CreateDept)
	require.True(t, before.CreateTime.Equal(*failed.CreateTime))
	engine.failPut = false
	saved, err := s.SaveReport(ctx, edit)
	require.NoError(t, err)
	_, err = s.RemoveReport(ctx, &reportv1.RemoveReportRequest{Id: saved.Id, Revision: saved.Revision})
	require.NoError(t, err)
	var deleted Record
	require.NoError(t, db.WithContext(ctx).First(&deleted, saved.Id).Error)
	require.Equal(t, "deleted", deleted.State)
	require.Equal(t, snowflake.ID(2), deleted.UpdateUser)
	require.Equal(t, before.CreateDept, deleted.CreateDept)
	require.True(t, before.CreateTime.Equal(*deleted.CreateTime))
	require.NotNil(t, deleted.UpdateTime)
}
