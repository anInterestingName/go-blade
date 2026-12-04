//go:build integration

package server

import (
	"context"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func runVPNCatalog(t *testing.T, db *gorm.DB) {
	t.Helper()
	access := inventoryAccess(func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		actor := jwt.FromClaims(ctx)
		if actor.UserID == 9 && req.GetPermission() != v1.PermissionPlanView {
			return nil, status.Error(codes.PermissionDenied, "缺少精确动作")
		}
		return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: actor.UserID, DeptId: 88}, nil
	})
	first, second := New(access, nil, db), New(access, nil, db)
	const tid = "100001"
	writer := fixtureIdentity(t, tid, 7)
	editor := fixtureIdentity(t, tid, 8)
	reader := fixtureIdentity(t, tid, 9)
	otherTenant := fixtureIdentity(t, "100002", 7)
	unauthenticated := t.Context()
	create := &v1.CreatePlanRequest{Code: "fixture-hk", Terms: &v1.PlanTerms{Name: "原始套餐", DurationDays: 30, QuotaBytes: 9223372036854775807, PoolKey: "hk"}}
	_, err := first.CreatePlan(unauthenticated, create)
	expectStatus(t, err, codes.Unauthenticated)
	_, err = first.CreatePlan(reader, create)
	expectStatus(t, err, codes.PermissionDenied)
	a, err := first.CreatePlan(writer, create)
	checkErr(t, err)
	if a.GetRevision() != 1 || a.GetDraft().GetNumber() != 1 || a.GetDraft().GetId() <= 0 || a.GetPublished() != nil {
		t.Fatalf("首个草稿异常 %v", a)
	}
	_, err = first.CreatePlan(writer, create)
	expectStatus(t, err, codes.AlreadyExists)
	_, err = first.CreatePlan(otherTenant, create)
	checkErr(t, err)
	id := &v1.PlanIDRequest{Id: a.Id}
	_, err = first.GetPlan(otherTenant, id)
	expectStatus(t, err, codes.NotFound)
	_, err = first.ListPlanVersions(otherTenant, &v1.ListPlanVersionsRequest{Id: a.Id})
	expectStatus(t, err, codes.NotFound)
	page, err := first.ListPlans(reader, &v1.ListPlansRequest{Current: 1, Size: 1})
	checkErr(t, err)
	if page.GetTotal() != 1 || len(page.GetRecords()) != 1 || page.GetRecords()[0].GetId() != a.Id {
		t.Fatalf("套餐租户分页异常 %v", page)
	}
	revision := &v1.PlanRevisionRequest{Id: a.Id, Revision: a.Revision}
	_, err = first.PublishPlan(reader, revision)
	expectStatus(t, err, codes.PermissionDenied)
	_, err = first.PublishPlan(otherTenant, revision)
	expectStatus(t, err, codes.NotFound)

	type publication struct {
		plan *v1.PlanView
		err  error
	}
	results := make(chan publication, 2)
	for _, server := range []*Server{first, second} {
		go func() {
			published, err := server.PublishPlan(editor, revision)
			results <- publication{plan: published, err: err}
		}()
	}
	var published *v1.PlanView
	for range cap(results) {
		out := <-results
		if out.err != nil {
			expectStatus(t, out.err, codes.Aborted)
			continue
		}
		if published != nil {
			t.Fatal("同一修订被发布两次")
		}
		published = out.plan
	}
	if published.GetPublished().GetId() != a.GetDraft().GetId() || published.GetDraft() != nil {
		t.Fatalf("发布快照异常 %v", published)
	}
	terms := &v1.PlanTerms{Name: "新套餐", DurationDays: 60, QuotaBytes: 100, PoolKey: "hk"}
	draft, err := second.SavePlanDraft(editor, &v1.SavePlanDraftRequest{Plan: &v1.PlanRevisionRequest{Id: a.Id, Revision: published.GetRevision()}, Terms: terms})
	checkErr(t, err)
	if draft.GetPublished().GetTerms().GetQuotaBytes() != create.Terms.QuotaBytes || draft.GetDraft().GetNumber() != 2 || draft.GetDraft().GetId() == a.GetDraft().GetId() {
		t.Fatalf("草稿覆盖了原快照 %v", draft)
	}
	terms.QuotaBytes = 200
	edited, err := second.SavePlanDraft(writer, &v1.SavePlanDraftRequest{Plan: &v1.PlanRevisionRequest{Id: a.Id, Revision: draft.GetRevision()}, Terms: terms})
	checkErr(t, err)
	if edited.GetDraft().GetId() != draft.GetDraft().GetId() || edited.GetDraft().GetTerms().GetQuotaBytes() != 200 {
		t.Fatalf("草稿修订异常 %v", edited)
	}
	latest, err := first.PublishPlan(editor, &v1.PlanRevisionRequest{Id: a.Id, Revision: edited.GetRevision()})
	checkErr(t, err)
	retired, err := second.RetirePlan(writer, &v1.PlanRevisionRequest{Id: a.Id, Revision: latest.GetRevision()})
	checkErr(t, err)
	if retired.GetState() != "retired" {
		t.Fatalf("停售状态异常 %v", retired)
	}
	_, err = first.SavePlanDraft(editor, &v1.SavePlanDraftRequest{Plan: &v1.PlanRevisionRequest{Id: a.Id, Revision: retired.GetRevision()}, Terms: terms})
	expectStatus(t, err, codes.FailedPrecondition)
	history, err := second.ListPlanVersions(reader, &v1.ListPlanVersionsRequest{Id: a.Id, Current: 2, Size: 1})
	checkErr(t, err)
	if history.GetTotal() != 2 || len(history.GetRecords()) != 1 || history.GetRecords()[0].GetId() != a.GetDraft().GetId() ||
		history.GetRecords()[0].GetTerms().GetName() != create.Terms.Name || history.GetRecords()[0].GetPublishedAt() == "" {
		t.Fatalf("停售历史异常 %v", history)
	}
	scoped := db.WithContext(writer)
	var stored catalogPlan
	checkErr(t, scoped.Where("id = ?", a.Id).Take(&stored).Error)
	if stored.CreateUser != 7 || stored.CreateDept != 88 || stored.UpdateUser != 7 || stored.UpdateTime.Before(stored.CreateTime) {
		t.Fatalf("套餐审计字段异常 %+v", stored)
	}
	var oldVersion catalogVersion
	checkErr(t, scoped.Where("id = ?", a.GetDraft().GetId()).Take(&oldVersion).Error)
	if oldVersion.CreateUser != 7 || oldVersion.UpdateUser != 8 {
		t.Fatalf("历史版本审计字段异常 %+v", oldVersion)
	}
	if err := db.Exec("UPDATE blade_vpn_plan_version SET tenant_id = ? WHERE id = ?", "100002", oldVersion.ID).Error; err == nil {
		t.Fatal("数据库允许版本跨租户改绑")
	}
	if err := scoped.Delete(&catalogPlan{ID: snowflake.ID(a.Id)}).Error; err == nil {
		t.Fatal("数据库允许物理删除仍有历史版本的套餐")
	}
	checkErr(t, scoped.Model(&catalogPlan{}).Where("id = ?", a.Id).Update("is_deleted", 1).Error)
	_, err = first.GetPlan(reader, id)
	expectStatus(t, err, codes.NotFound)
	_, err = first.ListPlanVersions(reader, &v1.ListPlanVersionsRequest{Id: a.Id})
	expectStatus(t, err, codes.NotFound)
	_, err = first.CreatePlan(writer, create)
	expectStatus(t, err, codes.AlreadyExists)
}
