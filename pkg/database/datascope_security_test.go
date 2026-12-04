// Package database 验证行级权限在复合查询和写入中保持租户隔离。
package database

import (
	"testing"

	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
)

// TestDataScope_UnionRestrictsReadsAndWrites 验证部门与本人并集不会放宽租户或原有查询条件。
func TestDataScope_UnionRestrictsReadsAndWrites(t *testing.T) {
	db := setupAuditAndDataScopeDB(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	rows := []auditBusinessRecord{
		{ID: 1, Title: "department", DeptID: 10, CreateUser: 99},
		{ID: 2, Title: "self", DeptID: 20, CreateUser: 7},
		{ID: 3, Title: "outside", DeptID: 20, CreateUser: 99},
	}
	require.NoError(t, db.WithContext(ctx).Create(&rows).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(ctx, "100002")).Create(&auditBusinessRecord{ID: 4, Title: "other tenant", DeptID: 10, CreateUser: 7}).Error)
	scoped := WithDataScope(ctx, DataScope{Type: DataScopeUnion, DeptIDs: []int64{10}, UserID: 7, IncludeSelf: true})
	var selected []auditBusinessRecord
	require.NoError(t, db.WithContext(scoped).Where("id > 0 OR title = ?", "outside").Find(&selected).Error)
	require.Len(t, selected, 2)
	updated := db.WithContext(scoped).Model(&auditBusinessRecord{}).Where("id > 0").Update("title", "updated")
	require.NoError(t, updated.Error)
	require.EqualValues(t, 2, updated.RowsAffected)
	deleted := db.WithContext(scoped).Where("id > 0").Delete(&auditBusinessRecord{})
	require.NoError(t, deleted.Error)
	require.EqualValues(t, 2, deleted.RowsAffected)
	var remaining []auditBusinessRecord
	require.NoError(t, db.WithContext(ctx).Find(&remaining).Error)
	require.Len(t, remaining, 1)
	require.EqualValues(t, 3, remaining[0].ID)
}

// TestDataScope_EmptyOrInvalidScopeNeverReadsAll 验证空范围和错误配置不会退化为全表访问。
func TestDataScope_EmptyOrInvalidScopeNeverReadsAll(t *testing.T) {
	db := setupAuditAndDataScopeDB(t)
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(ctx).Create(&auditBusinessRecord{ID: 1, Title: "zero owner"}).Error)
	for _, scope := range []DataScope{{Type: DataScopeUnion}, {Type: DataScopeSelf}, {Type: DataScopeDept}, {Type: DataScopeNone}} {
		var selected []auditBusinessRecord
		require.NoError(t, db.WithContext(WithDataScope(ctx, scope)).Find(&selected).Error)
		require.Empty(t, selected)
	}
	var selected []auditBusinessRecord
	require.Error(t, db.WithContext(WithDataScope(ctx, DataScope{Type: 999})).Find(&selected).Error)
}
