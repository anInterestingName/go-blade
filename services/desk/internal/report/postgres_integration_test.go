//go:build integration

// Package report 验证 PostgreSQL 上的报表目录、外部模板引用与设计会话。
package report

import (
	"path/filepath"
	"testing"

	reportv1 "github.com/go-blade/api/proto/report/v1"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLDeskReports 验证隔离数据库中的历史目录和可恢复写入。
func TestPostgreSQLDeskReports(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	t.Run("保存恢复和修订", func(t *testing.T) {
		s, _, ctx, _, engine := reportFixtureForDB(t, testkit.PostgreSQLDatabase(t, dir))
		exerciseReportRecovery(t, s, ctx, engine)
	})
	t.Run("设计会话与租户", func(t *testing.T) {
		s, db, ctx, system, _ := reportFixtureForDB(t, testkit.PostgreSQLDatabase(t, dir))
		exerciseReportSession(t, s, db, ctx, system)
	})
	t.Run("目录历史时间可空", func(t *testing.T) {
		s, db, ctx, _, engine := reportFixtureForDB(t, testkit.PostgreSQLDatabase(t, dir))
		require.NoError(t, db.Exec(`INSERT INTO blade_report
			(id,tenant_id,creation_key,name,content,revision,state,operation_owner)
			VALUES (25001,'100001','historical_report_01','Historical Report',?,3,'ready',1)`, safeTemplate).Error)
		list, err := s.ListReports(ctx, &reportv1.ListReportsRequest{Name: "historical report"})
		require.NoError(t, err)
		require.Len(t, list.Records, 1)
		require.Equal(t, "ready", list.Records[0].State)
		require.EqualValues(t, 3, list.Records[0].Revision)
		session, err := s.OpenDesignSession(ctx, &reportv1.ReportRequest{Id: 25001})
		require.NoError(t, err)
		design, err := s.ReadDesignSession(ctx, &reportv1.DesignSessionRequest{Session: session.Session})
		require.NoError(t, err)
		require.EqualValues(t, 3, design.GetReport().GetRevision())
		_, err = s.PreviewReport(ctx, &reportv1.PreviewReportRequest{Id: 25001, Month: "2026-11"})
		require.NoError(t, err)
		require.Equal(t, safeTemplate, engine.lastContent)
		var row Record
		require.NoError(t, db.WithContext(ctx).First(&row, 25001).Error)
		require.Nil(t, row.CreateTime)
		require.Nil(t, row.UpdateTime)
	})
}
