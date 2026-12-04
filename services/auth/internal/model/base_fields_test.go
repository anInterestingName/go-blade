// Package model 验证认证用户写模型的基础身份字段和匿名创建规则。
package model

import (
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestUserPersistsAuditIdentity 验证认证用户写入的身份来源和创建元数据保持不变。
func TestUserPersistsAuditIdentity(t *testing.T) {
	for _, authenticated := range []bool{false, true} {
		name := "anonymous"
		if authenticated {
			name = "authenticated"
		}
		t.Run(name, func(t *testing.T) {
			db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = sqlDB.Close() })
			require.NoError(t, db.Use(database.NewAuditPlugin()))
			require.NoError(t, db.Use(tenant.NewTenantPlugin()))
			require.NoError(t, db.AutoMigrate(&User{}))
			ctx := tenant.WithTenant(t.Context(), "100001")
			var userID, deptID snowflake.ID
			if authenticated {
				ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 101, DeptID: 201})
				userID, deptID = 101, 201
			}
			user := User{ID: 1, Account: name, Password: "synthetic-hash", Name: name, Status: 1}
			require.NoError(t, db.WithContext(ctx).Create(&user).Error)
			var created User
			require.NoError(t, db.WithContext(ctx).First(&created, user.ID).Error)
			require.Equal(t, userID, created.CreateUser)
			require.Equal(t, deptID, created.CreateDept)
			require.Equal(t, userID, created.UpdateUser)
			require.False(t, created.CreateTime.IsZero())
			require.False(t, created.UpdateTime.IsZero())
			ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 102, DeptID: 202})
			require.NoError(t, db.WithContext(ctx).Model(&User{}).Where("id = ?", user.ID).Update("name", "changed").Error)
			var updated User
			require.NoError(t, db.WithContext(ctx).First(&updated, user.ID).Error)
			require.Equal(t, created.CreateUser, updated.CreateUser)
			require.Equal(t, created.CreateDept, updated.CreateDept)
			require.True(t, created.CreateTime.Equal(updated.CreateTime))
			require.Equal(t, snowflake.ID(102), updated.UpdateUser)
		})
	}
}
