//go:build integration

package server

import (
	"context"
	"sync"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type managementFixture struct {
	inventoryPanel
	mu          sync.Mutex
	created     marzban.AccountSnapshot
	marker      string
	createCalls int
	changeCalls int
	readable    bool
}

func (p *managementFixture) CreateAccount(_ context.Context, username, marker, protocol string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.createCalls++
	used := int64(0)
	lifetime := int64(0)
	p.created = marzban.AccountSnapshot{
		Username: username, CreatedAt: "2026-11-20T04:00:00Z", Status: "active",
		UsedBytes: &used, LifetimeUsedBytes: &lifetime, QuotaBytes: change.QuotaBytes, ExpiresAt: change.ExpiresAt,
	}
	p.marker = marker
	return marzban.AccountSnapshot{}, marzban.ErrUnavailable
}

func (p *managementFixture) FindCreatedAccount(_ context.Context, username, marker, protocol string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.readable {
		return marzban.AccountSnapshot{}, marzban.ErrUnavailable
	}
	if p.marker != marker || p.created.Username != username || !change.Matches(p.created) {
		return marzban.AccountSnapshot{}, marzban.ErrWriteConflict
	}
	return p.created, nil
}

func (p *managementFixture) ChangeAccount(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.changeCalls++
	return marzban.AccountSnapshot{}, marzban.ErrUnavailable
}

func (p *managementFixture) ResetAccountUsage(context.Context, string, string) (marzban.AccountSnapshot, error) {
	return marzban.AccountSnapshot{}, marzban.ErrUnavailable
}

func (p *managementFixture) Account(_ context.Context, username string) (marzban.AccountSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.created.Username != username {
		return marzban.AccountSnapshot{}, marzban.ErrNotFound
	}
	return p.created, nil
}

func testManagedAccountOperations(t *testing.T, db *gorm.DB) {
	t.Helper()
	panel := &managementFixture{}
	access := inventoryAccess(func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		id := jwt.FromClaims(ctx).UserID
		return &systemv1.ResolveBusinessAccessResponse{
			Allowed: true, UserId: id, DeptId: 22, AllData: id != 9, TargetUserValid: req.GetTargetUserId() == 50, TargetDeptId: 34,
		}, nil
	})
	makeServer := func() *Server {
		s := New(access, panel, db)
		s.EnableAccountManagement(panel, "vless")
		s.SetRuntimeSettings(defaultOperatorGrantReader{})
		return s
	}
	s, replica := makeServer(), makeServer()
	ctx := fixtureIdentity(t, "100001", 7)
	wrongTenant := fixtureIdentity(t, "100002", 7)
	unauthenticated := t.Context()
	emptyScope := fixtureIdentity(t, "100001", 9)
	zero, quota := int64(0), int64(100)
	request := &v1.AccountChangeRequest{
		RequestId: "fixture-create-operation", Action: "create", OwnerUserId: 50, QuotaBytes: &quota, ExpiresAt: &zero,
	}
	_, err := s.SubmitAccountChange(unauthenticated, request)
	expectStatus(t, err, codes.Unauthenticated)
	_, err = s.SubmitAccountChange(emptyScope, request)
	expectStatus(t, err, codes.PermissionDenied)

	type packet struct {
		op  *v1.AccountOperation
		err error
	}
	results := make(chan packet, 8)
	for i := range cap(results) {
		node := s
		if i%2 == 1 {
			node = replica
		}
		go func() {
			output, err := node.SubmitAccountChange(ctx, request)
			results <- packet{output, err}
		}()
	}
	var operationID int64
	for range cap(results) {
		item := <-results
		checkErr(t, item.err)
		if operationID != 0 && operationID != item.op.GetId() {
			t.Fatal("same request has more than one operation")
		}
		operationID = item.op.GetId()
	}
	if panel.createCalls != 1 || operationID == 0 {
		t.Fatalf("expected one dispatch, got %d", panel.createCalls)
	}
	replica.SetRuntimeSettings(stubOperatorSettingReader{fn: func(_ context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
		if def.Key != v1.KeyAccountManualWriteEnabled || mode != settings.ReadAuthoritative {
			return settings.BoolResult{}, settings.ErrInvalidDefinition
		}
		return settings.BoolResult{Value: false}, nil
	}})
	disabled := &v1.AccountChangeRequest{
		RequestId: "fixture-disabled-operation", Action: "create", OwnerUserId: 50, QuotaBytes: &quota, ExpiresAt: &zero,
	}
	_, err = replica.SubmitAccountChange(ctx, disabled)
	expectStatus(t, err, codes.FailedPrecondition)
	if code, _, _ := xerr.ParseGrpcBizError(status.Convert(err).Message()); code != xerr.VPNAccountManualWriteDisabled {
		t.Fatalf("人工操作停用错误: %v", err)
	}
	var rejectedRows int64
	checkErr(t, db.Model(&accountOperation{}).Where("tenant_id = ? AND request_id = ?", "100001", disabled.RequestId).Count(&rejectedRows).Error)
	if rejectedRows != 0 || panel.createCalls != 1 {
		t.Fatal("停用的新操作写入了记录或请求了面板")
	}
	existing, err := replica.SubmitAccountChange(ctx, request)
	checkErr(t, err)
	if existing.GetId() != operationID {
		t.Fatal("停用时应回放已有操作")
	}
	op := &v1.AccountOperationRequest{Id: operationID}
	_, err = replica.ReconcileAccountOperation(wrongTenant, op)
	expectStatus(t, err, codes.NotFound)
	pending, err := replica.ReconcileAccountOperation(ctx, op)
	checkErr(t, err)
	if pending.GetState() != "unverified" {
		t.Fatalf("timeout state was lost: %v", pending)
	}
	panel.readable = true
	configured, err := replica.ReconcileAccountOperation(ctx, op)
	checkErr(t, err)
	if configured.GetState() != "configured" || configured.GetXrayState() != "unverified" || panel.createCalls != 1 {
		t.Fatalf("remote ownership readback was not reconciled: %v", configured)
	}
	replayed, err := s.SubmitAccountChange(ctx, request)
	checkErr(t, err)
	if replayed.GetId() != configured.GetId() || panel.createCalls != 1 {
		t.Fatal("completed creation replay attempted to write again")
	}
	replica.SetRuntimeSettings(defaultOperatorGrantReader{})
	s.SetRuntimeSettings(defaultOperatorGrantReader{})
	_, err = s.SubmitAccountChange(ctx, disabled)
	expectStatus(t, err, codes.AlreadyExists)
	if panel.createCalls != 1 {
		t.Fatal("同一归属的第二次开户触发了远端创建")
	}
	accountID := configured.GetAccountId()
	row := accountBinding{}
	checkErr(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Where("id = ?", accountID).Take(&row).Error)
	if row.CreateUser.Int64() != 7 || row.OwnerUserID.Int64() != 50 || row.OwnerDeptID.Int64() != 34 || row.Username != managedUsername(row.ID) {
		t.Fatal("created binding did not preserve actor, tenant owner, or managed username")
	}

	nextQuota := int64(220)
	quotaRequest := &v1.AccountChangeRequest{
		RequestId: "fixture-quota-operation", Action: "quota", AccountId: accountID, QuotaBytes: &nextQuota,
	}
	_, err = s.SubmitAccountChange(wrongTenant, quotaRequest)
	expectStatus(t, err, codes.NotFound)
	change, err := s.SubmitAccountChange(ctx, quotaRequest)
	checkErr(t, err)
	if change.GetState() != "unverified" || panel.changeCalls != 1 {
		t.Fatal("change timeout should retain uncertain state")
	}
	state := false
	_, err = replica.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "fixture-state-operation", Action: "state", AccountId: accountID, Enabled: &state,
	})
	expectStatus(t, err, codes.AlreadyExists)
	if panel.changeCalls != 1 {
		t.Fatal("a new operation bypassed the pending account guard")
	}
	panel.created.QuotaBytes = &nextQuota
	reconciled, err := replica.ReconcileAccountOperation(ctx, &v1.AccountOperationRequest{Id: change.GetId()})
	checkErr(t, err)
	if reconciled.GetState() != "configured" || panel.changeCalls != 1 {
		t.Fatal("readback did not close the operation without a new mutation")
	}
	logs, err := s.ListAccountOperations(ctx, &v1.ListAccountOperationsRequest{})
	checkErr(t, err)
	if len(logs.GetRecords()) != 2 {
		t.Fatalf("unexpected audit count: %v", logs)
	}
	t.Run("history with writes disabled", func(t *testing.T) {
		readOnly := New(access, panel, db)
		history := &v1.ListAccountOperationsRequest{}
		result, err := readOnly.ListAccountOperations(ctx, history)
		checkErr(t, err)
		records := result.GetRecords()
		if len(records) != 2 || records[0].GetId() != change.GetId() || records[1].GetId() != operationID {
			t.Fatalf("unexpected operation history: %v", records)
		}
		result, err = readOnly.ListAccountOperations(wrongTenant, history)
		checkErr(t, err)
		if len(result.GetRecords()) != 0 {
			t.Fatal("operation history included records from another tenant")
		}
		_, err = readOnly.ListAccountOperations(unauthenticated, history)
		expectStatus(t, err, codes.Unauthenticated)
		_, err = readOnly.SubmitAccountChange(ctx, request)
		expectStatus(t, err, codes.Unavailable)
		_, err = readOnly.ReconcileAccountOperation(ctx, op)
		expectStatus(t, err, codes.Unavailable)
	})

	// 模拟领取后进程退出，另一个副本可核实，但没有再次远程写入；直接写表绕过 AuditPlugin 对 update_time 的自动刷新。
	dbCtx := tenant.WithTenant(t.Context(), "100001")
	checkErr(t, db.WithContext(dbCtx).Exec(
		"UPDATE blade_vpn_account_operation SET status = ?, update_time = ? WHERE id = ? AND tenant_id = ? AND is_deleted = 0",
		operationDispatching, time.Now().UTC().Add(-time.Minute), change.GetId(), "100001",
	).Error)
	afterRestart, err := makeServer().ReconcileAccountOperation(ctx, &v1.AccountOperationRequest{Id: change.GetId()})
	checkErr(t, err)
	if afterRestart.GetState() != "configured" || panel.changeCalls != 1 {
		t.Fatal("stale claim replayed the remote mutation")
	}
}
