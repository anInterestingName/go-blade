//go:build integration

// Package domain 验证 PostgreSQL 行锁冲突后的整事务重试。
package domain

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLCommerceTransaction 验证锁超时后的回滚、重试上限和请求取消。
func TestPostgreSQLCommerceTransaction(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, dir)
	require.NoError(t, db.Exec("CREATE TABLE retry_probe (id int PRIMARY KEY, value int NOT NULL)").Error)
	require.NoError(t, db.Exec("INSERT INTO retry_probe VALUES (1, 0), (2, 0)").Error)
	session := Session{DB: db}
	for _, tc := range []struct {
		name      string
		release   bool
		cancel    bool
		attempts  int
		committed int
	}{
		{name: "冲突解除后整笔提交", release: true, attempts: 2, committed: 1},
		{name: "持续冲突最多三次", attempts: 3},
		{name: "请求取消停止重试", cancel: true, attempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			require.NoError(t, db.Exec("UPDATE retry_probe SET value = 0").Error)
			blocker := db.WithContext(ctx).Begin()
			require.NoError(t, blocker.Error)
			defer blocker.Rollback()
			require.NoError(t, blocker.Exec("UPDATE retry_probe SET value = 9 WHERE id = 2").Error)
			if tc.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 300*time.Millisecond)
				defer cancel()
			}
			attempts := 0
			err := session.Transaction(ctx, func(tx *Session) error {
				attempts++
				if tc.release && attempts == 2 {
					if err := blocker.Rollback().Error; err != nil {
						return err
					}
				}
				if !tc.cancel {
					if err := tx.DB.Exec("SET LOCAL lock_timeout = '75ms'").Error; err != nil {
						return err
					}
				}
				if err := tx.DB.Exec("UPDATE retry_probe SET value = value + 1 WHERE id = 1").Error; err != nil {
					return err
				}
				return tx.DB.Exec("UPDATE retry_probe SET value = value + 1 WHERE id = 2").Error
			})
			require.Equal(t, tc.attempts, attempts, "事务返回 %v", err)
			switch {
			case tc.release:
				require.NoError(t, err)
			case tc.cancel:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			default:
				require.Equal(t, database.ErrorLockUnavailable, database.ClassifyError(err), "事务返回 %v", err)
			}
			var values []int
			require.NoError(t, db.Table("retry_probe").Order("id").Pluck("value", &values).Error)
			require.Equal(t, []int{tc.committed, tc.committed}, values)
		})
	}
}
