// Package report 验证目录恢复、版本冲突、设计会话与受控引擎边界。
package report

import (
	"context"
	"errors"
	"github.com/glebarez/sqlite"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"strings"
	"testing"
	"time"
)

type systemStub struct {
	systemv1.SystemServiceClient
	perms []string
}

func (s *systemStub) GetUser(ctx context.Context, r *systemv1.GetUserRequest, opts ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	return &systemv1.GetUserResponse{User: &systemv1.UserInfo{Id: r.UserId, TenantId: tenant.FromTenant(ctx), Status: 1}, Permissions: s.perms}, nil
}
func (s *systemStub) GetDepartmentMonthlyReport(ctx context.Context, r *systemv1.DepartmentMonthlyReportRequest, opts ...grpc.CallOption) (*systemv1.DepartmentMonthlyReportResponse, error) {
	return &systemv1.DepartmentMonthlyReportResponse{Rows: []*systemv1.DepartmentMonthlyReportRow{{DeptName: "授权部门", TotalUsers: 2, NewUsers: 1, ActiveUsers: 2}}}, nil
}

type engineStub struct {
	templates           map[string]string
	failPut, failDelete bool
	lastData            Dataset
	lastContent         string
}

func (e *engineStub) Put(ctx context.Context, key, content string) error {
	e.templates[key] = content
	if e.failPut {
		return errors.New("response lost")
	}
	return nil
}
func (e *engineStub) Delete(ctx context.Context, key string) error {
	if e.failDelete {
		return errors.New("down")
	}
	delete(e.templates, key)
	return nil
}
func (e *engineStub) Render(ctx context.Context, key, content string, data Dataset) (string, error) {
	e.lastData = data
	e.lastContent = content
	return "<h1>授权月报</h1>", nil
}
func fixture(t *testing.T) (*Server, *gorm.DB, context.Context, *systemStub, *engineStub) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sql, _ := db.DB()
	sql.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sql.Close() })
	if err = db.Use(tenant.NewTenantPlugin()); err != nil {
		t.Fatal(err)
	}
	if err = db.AutoMigrate(&Record{}, &Session{}); err != nil {
		t.Fatal(err)
	}
	return reportFixtureForDB(t, db)
}

func reportFixtureForDB(t *testing.T, db *gorm.DB) (*Server, *gorm.DB, context.Context, *systemStub, *engineStub) {
	t.Helper()
	system := &systemStub{perms: []string{"report:view", "report:create", "report:design", "report:delete", "report:preview"}}
	engine := &engineStub{templates: map[string]string{}}
	claims := &jwt.BladeClaims{TenantID: "100001", UserID: 1}
	claims.ID = "access-token-one"
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), claims)
	return &Server{DB: db, System: system, Engine: engine, Enabled: true}, db, ctx, system, engine
}

const safeTemplate = "<h1>{{title}}</h1><table>{{#each rows}}<tr><td>{{deptName}}</td><td>{{totalUsers}}</td></tr>{{/each}}</table>"

// TestReportRecoverSaveCASAndDelete 验证丢响应后的同模板恢复、会话CAS和可重试真实删除。
func TestReportRecoverSaveCASAndDelete(t *testing.T) {
	s, _, ctx, _, engine := fixture(t)
	exerciseReportRecovery(t, s, ctx, engine)
}

func exerciseReportRecovery(t *testing.T, s *Server, ctx context.Context, engine *engineStub) {
	t.Helper()
	request := &reportv1.SaveReportRequest{Name: "部门月报", Content: safeTemplate, OperationKey: "report-create-operation"}
	engine.failPut = true
	if _, err := s.SaveReport(ctx, request); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	list, err := s.ListReports(ctx, nil)
	if err != nil || len(list.Records) != 1 || list.Records[0].State != "sync_failed" {
		t.Fatalf("missing failure state: %v", err)
	}
	engine.failPut = false
	created, err := s.SaveReport(ctx, request)
	if err != nil || created.Revision != 1 || len(engine.templates) != 1 {
		t.Fatalf("recovery failed: %v", err)
	}
	replay, err := s.SaveReport(ctx, request)
	if err != nil || replay.Id != created.Id {
		t.Fatal("create replay failed")
	}
	first, err := s.OpenDesignSession(ctx, &reportv1.ReportRequest{Id: created.Id})
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.OpenDesignSession(ctx, &reportv1.ReportRequest{Id: created.Id})
	if err != nil {
		t.Fatal(err)
	}
	edited, err := s.SaveReport(ctx, &reportv1.SaveReportRequest{Id: created.Id, Name: "修订月报", Content: "<h2>{{title}}</h2>", Revision: 1, OperationKey: "report-edit-operation", Session: first.Session})
	if err != nil || edited.Revision != 2 {
		t.Fatal(err)
	}
	if _, err = s.SaveReport(ctx, &reportv1.SaveReportRequest{Id: created.Id, Name: "冲突", Content: safeTemplate, Revision: 1, OperationKey: "report-edit-conflict", Session: second.Session}); status.Code(err) != codes.Aborted {
		t.Fatalf("CAS bypass: %v", err)
	}
	preview, err := s.PreviewReport(ctx, &reportv1.PreviewReportRequest{Id: created.Id, Month: "2026-11"})
	if err != nil || preview.Revision != 2 || engine.lastData.Rows[0].DeptName != "授权部门" || engine.lastContent != "<h2>{{title}}</h2>" {
		t.Fatalf("invalid preview: %v", err)
	}
	engine.failDelete = true
	del := &reportv1.RemoveReportRequest{Id: created.Id, Revision: 2}
	if _, err = s.RemoveReport(ctx, del); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	engine.failDelete = false
	if _, err = s.RemoveReport(ctx, del); err != nil {
		t.Fatal(err)
	}
	if _, err = s.RemoveReport(ctx, del); err != nil {
		t.Fatal(err)
	}
	list, err = s.ListReports(ctx, nil)
	if err != nil || len(list.Records) != 0 || len(engine.templates) != 0 {
		t.Fatal("delete did not converge")
	}
}

// TestReportSessionTenantExpiryAndRevocation 验证会话不能跨用户、租户、Token或过期使用，并实时复核撤权。
func TestReportSessionTenantExpiryAndRevocation(t *testing.T) {
	s, db, ctx, system, _ := fixture(t)
	exerciseReportSession(t, s, db, ctx, system)
}

func exerciseReportSession(t *testing.T, s *Server, db *gorm.DB, ctx context.Context, system *systemStub) {
	t.Helper()
	r, err := s.SaveReport(ctx, &reportv1.SaveReportRequest{Name: "月报", Content: safeTemplate, OperationKey: "report-create-secure"})
	if err != nil {
		t.Fatal(err)
	}
	design, err := s.OpenDesignSession(ctx, &reportv1.ReportRequest{Id: r.Id})
	if err != nil {
		t.Fatal(err)
	}
	claims := &jwt.BladeClaims{TenantID: "100002", UserID: 1}
	claims.ID = "access-token-one"
	other := jwt.WithClaims(tenant.WithTenant(ctx, "100002"), claims)
	if _, err = s.OpenDesignSession(other, &reportv1.ReportRequest{Id: r.Id}); status.Code(err) != codes.NotFound {
		t.Fatal(err)
	}
	if _, err = s.ReadDesignSession(other, &reportv1.DesignSessionRequest{Session: design.Session}); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
	claims = &jwt.BladeClaims{TenantID: "100001", UserID: 1}
	claims.ID = "new-access-token"
	if _, err = s.ReadDesignSession(jwt.WithClaims(ctx, claims), &reportv1.DesignSessionRequest{Session: design.Session}); status.Code(err) != codes.Unauthenticated {
		t.Fatal("session survived token change")
	}
	if err = db.WithContext(ctx).Model(&Session{}).Where("1=1").UpdateColumn("expires_at", time.Now().Add(-time.Minute).Unix()).Error; err != nil {
		t.Fatal(err)
	}
	if _, err = s.ReadDesignSession(ctx, &reportv1.DesignSessionRequest{Session: design.Session}); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
	system.perms = nil
	if _, err = s.PreviewReport(ctx, &reportv1.PreviewReportRequest{Id: r.Id, Month: "2026-11"}); status.Code(err) != codes.PermissionDenied {
		t.Fatal("permission revocation ignored")
	}
}

// TestTemplateBoundary 验证只允许固定变量、无属性基础HTML和一个rows循环。
func TestTemplateBoundary(t *testing.T) {
	for _, content := range []string{"<script>alert(1)</script>", "<img src='http://internal'>", "<p onclick='x'>x</p>", "{{{title}}}", "{{constructor}}", "{{#each rows}}", "{{#each rows}}{{#each rows}}{{/each}}{{/each}}", "<style>@import 'http://x';</style>"} {
		if validateTemplate(content) == nil {
			t.Fatalf("accepted unsafe template %s", content)
		}
	}
	if err := validateTemplate(safeTemplate); err != nil {
		t.Fatal(err)
	}
	if validateTemplate(strings.Repeat("x", 65537)) == nil {
		t.Fatal("size limit ignored")
	}
}
