// Package model 验证业务写模型的基础字段通过公共插件真实持久化。
package model

import (
	"reflect"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestBusinessModelsPersistBaseFields 验证系统业务模型的身份元数据和状态真实落库。
func TestBusinessModelsPersistBaseFields(t *testing.T) {
	cases := []struct {
		name   string
		entity any
		column string
	}{
		{"tenant", &Tenant{ID: 1, TenantID: "100001", TenantName: "before", Status: 2}, "tenant_name"},
		{"menu", &Menu{ID: 1, Code: "entry", Name: "before", Status: 2}, "name"},
		{"role", &Role{ID: 1, TenantID: "100001", RoleName: "before", RoleAlias: "staff", Status: 2}, "role_name"},
		{"dept", &Dept{ID: 1, TenantID: "100001", DeptName: "before", Status: 2}, "dept_name"},
		{"dict", &Dict{ID: 1, Code: "kind", DictKey: "1", DictValue: "before", Status: 2}, "dict_value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = sqlDB.Close() })
			require.NoError(t, db.Use(database.NewAuditPlugin()))
			require.NoError(t, db.Use(tenant.NewTenantPlugin()))
			require.NoError(t, db.AutoMigrate(tc.entity))
			ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 101, DeptID: 201})
			require.NoError(t, db.WithContext(ctx).Create(tc.entity).Error)
			var created struct {
				CreateUser snowflake.ID
				CreateDept snowflake.ID
				CreateTime time.Time
				UpdateUser snowflake.ID
				UpdateTime time.Time
				Status     int
			}
			require.NoError(t, db.WithContext(ctx).Model(tc.entity).Where("id = ?", 1).Scan(&created).Error)
			require.Equal(t, snowflake.ID(101), created.CreateUser)
			require.Equal(t, snowflake.ID(201), created.CreateDept)
			require.Equal(t, snowflake.ID(101), created.UpdateUser)
			require.Equal(t, 2, created.Status, "模型应保留已有业务状态列")
			require.False(t, created.CreateTime.IsZero())
			require.False(t, created.UpdateTime.IsZero())

			ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 102, DeptID: 202})
			// 使用与服务一致的空写模型，避免将已加载的旧审计值作为更新输入。
			empty := reflect.New(reflect.TypeOf(tc.entity).Elem()).Interface()
			require.NoError(t, db.WithContext(ctx).Model(empty).Where("id = ?", 1).Updates(map[string]any{tc.column: "after", "status": 1}).Error)
			updated := created
			require.NoError(t, db.WithContext(ctx).Model(tc.entity).Where("id = ?", 1).Scan(&updated).Error)
			require.Equal(t, created.CreateUser, updated.CreateUser)
			require.Equal(t, created.CreateDept, updated.CreateDept)
			require.True(t, created.CreateTime.Equal(updated.CreateTime))
			require.Equal(t, snowflake.ID(102), updated.UpdateUser)
			require.Equal(t, 1, updated.Status)
		})
	}
}
