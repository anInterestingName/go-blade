// Package recharge 验证跨服务退款审核通知器、机器上下文隔离、失败不回滚与 24h 补偿扫描。
package recharge

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

type stubRecipientResolver struct {
	mu    sync.Mutex
	calls []struct {
		ctxHasClaims bool
		tenant       string
		req          *systemv1.ResolveNotificationRecipientsRequest
	}
	userIDs []int64
	err     error
}

func (r *stubRecipientResolver) ResolveNotificationRecipients(
	ctx context.Context,
	in *systemv1.ResolveNotificationRecipientsRequest,
	_ ...grpc.CallOption,
) (*systemv1.ResolveNotificationRecipientsResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, struct {
		ctxHasClaims bool
		tenant       string
		req          *systemv1.ResolveNotificationRecipientsRequest
	}{
		ctxHasClaims: jwt.FromClaims(ctx) != nil,
		tenant:       tenant.FromTenant(ctx),
		req:          in,
	})
	if r.err != nil {
		return nil, r.err
	}
	return &systemv1.ResolveNotificationRecipientsResponse{UserIds: r.userIDs}, nil
}

type stubDeskInbox struct {
	mu         sync.Mutex
	sent       []*deskv1.SendTargetedNotificationRequest
	resolved   []*deskv1.ResolveInboxByBizRequest
	sentFlags  []bool
	sendErr    error
	resolveErr error
}

func (d *stubDeskInbox) SendTargetedNotification(
	ctx context.Context,
	in *deskv1.SendTargetedNotificationRequest,
	_ ...grpc.CallOption,
) (*deskv1.SendTargetedNotificationResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.sent = append(d.sent, in)
	d.sentFlags = append(d.sentFlags, jwt.FromClaims(ctx) != nil)
	if d.sendErr != nil {
		return nil, d.sendErr
	}
	return &deskv1.SendTargetedNotificationResponse{
		DeliveredCount:   int32(len(in.GetRecipientUserIds())),
		DeliveredUserIds: in.GetRecipientUserIds(),
	}, nil
}

func (d *stubDeskInbox) ResolveInboxByBiz(
	ctx context.Context,
	in *deskv1.ResolveInboxByBizRequest,
	_ ...grpc.CallOption,
) (*deskv1.ResolveInboxByBizResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.resolved = append(d.resolved, in)
	d.sentFlags = append(d.sentFlags, jwt.FromClaims(ctx) != nil)
	if d.resolveErr != nil {
		return nil, d.resolveErr
	}
	return &deskv1.ResolveInboxByBizResponse{ResolvedCount: 1}, nil
}

func unitReviewServiceWithNotifier(t *testing.T, notifier RefundNotifier) (Service, *stubRecipientResolver, *stubDeskInbox) {
	t.Helper()
	svc, db := unitSQLiteService(t)
	ddls := []string{
		`CREATE TABLE blade_commerce_asset_account (
			id INTEGER PRIMARY KEY,
			owner_id INTEGER NOT NULL,
			owner_dept_id INTEGER NOT NULL DEFAULT 0,
			asset_type TEXT NOT NULL,
			available INTEGER NOT NULL DEFAULT 0,
			lock_version INTEGER NOT NULL DEFAULT 1,
			state_revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_asset_entry (
			id INTEGER PRIMARY KEY,
			account_id INTEGER NOT NULL,
			account_revision INTEGER NOT NULL,
			delta INTEGER NOT NULL,
			before_value INTEGER NOT NULL,
			after_value INTEGER NOT NULL,
			source_type TEXT NOT NULL,
			source_id INTEGER NOT NULL,
			reason TEXT NOT NULL,
			reversal_of_id INTEGER,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_direct_purchase (
			id INTEGER PRIMARY KEY,
			recharge_id INTEGER NOT NULL,
			order_id INTEGER,
			intent_state TEXT NOT NULL DEFAULT 'UNPAID',
			tenant_id TEXT NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}
	recipients := &stubRecipientResolver{userIDs: []int64{901, 902}}
	desk := &stubDeskInbox{}
	if notifier == nil {
		notifier = NewDeskRefundNotifier("shop", recipients, desk)
	}
	svc.RefundNotifier = notifier
	return svc, recipients, desk
}

func seedSQLitePaidRecharge(
	t *testing.T,
	svc Service,
	buyerID snowflake.ID,
	buyerDeptID int64,
	amountFen, points int64,
	available int64,
	paidAt time.Time,
	refundID *snowflake.ID,
	refundState string,
	refundCreatedAt time.Time,
	initiatorType string,
) snowflake.ID {
	t.Helper()
	db := svc.Configuration.DB
	now := domain.Now()
	merchantID := snowflake.NextID()
	accountID := snowflake.NextID()
	rechargeID := snowflake.NextID()
	paymentID := snowflake.NextID()
	creditEntryID := snowflake.NextID()

	require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": merchantID, "channel": channel.WeChat, "merchant_ref": "MCH_SECRET_REF_999",
		"app_ref": "APP_999", "allow_refund": true, "allow_user_refund": true, "name": "微信商户",
		"tenant_id": "shop", "create_time": paidAt, "update_time": paidAt, "status": 1, "is_deleted": 0,
	}).Error)

	var existingAccount struct {
		ID snowflake.ID
	}
	if err := db.Table("blade_commerce_asset_account").
		Where("tenant_id = ? AND owner_id = ? AND asset_type = 'POINTS'", "shop", buyerID).
		Take(&existingAccount).Error; err == nil {
		accountID = existingAccount.ID
	} else {
		require.NoError(t, db.Create(&model.AssetAccount{
			ID: accountID, OwnerID: buyerID, OwnerDeptID: snowflake.ID(buyerDeptID), AssetType: model.AssetPoints,
			Available: available, LockVersion: 1, StateRevision: 1, TenantID: "shop",
			CreateUser: buyerID, CreateDept: snowflake.ID(buyerDeptID), CreateTime: paidAt,
			UpdateUser: buyerID, UpdateTime: paidAt, Status: model.AccountActive, IsDeleted: 0,
		}).Error)
	}

	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": rechargeID, "buyer_id": buyerID, "buyer_dept_id": buyerDeptID, "account_id": accountID,
		"request_id": "req_" + rechargeID.String(), "request_hash": []byte{1, 2, 3},
		"pricing_mode": PricingModePackage, "package_name": "标准包", "amount_fen": amountFen,
		"currency": "CNY", "points": points, "bonus_points": 0, "credit_state": "CREDITED",
		"credit_entry_id": creditEntryID, "tenant_id": "shop",
		"create_user": buyerID, "create_dept": buyerDeptID, "create_time": paidAt,
		"update_user": buyerID, "update_time": paidAt, "status": 1, "is_deleted": 0,
	}).Error)

	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": paymentID, "recharge_id": rechargeID, "merchant_id": merchantID, "channel": channel.WeChat,
		"method": channel.WeChat, "terminal": channel.Desktop, "merchant_order_no": "MORD" + paymentID.String(),
		"channel_trade_no": "WX" + paymentID.String(), "state": "PAID", "paid_at": paidAt,
		"expires_at": now.Add(time.Hour), "tenant_id": "shop", "create_time": paidAt, "update_time": paidAt,
	}).Error)

	if refundID != nil {
		require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
			"id": *refundID, "payment_id": paymentID, "merchant_id": merchantID,
			"request_id": "rreq_" + refundID.String(), "reason": "补偿测试",
			"merchant_refund_no": "R" + refundID.String(), "state": refundState,
			"initiator_type": initiatorType, "hold_mode": "NONE", "revision": 1,
			"tenant_id": "shop", "create_user": buyerID, "create_time": refundCreatedAt,
			"update_user": buyerID, "update_time": refundCreatedAt,
		}).Error)
	}
	return rechargeID
}

// TestDeskRefundNotifierWorkflowFailureResilienceAndCompensation 验证通知触发、脱敏、失败不回滚与 24h 补偿扫描。
func TestDeskRefundNotifierWorkflowFailureResilienceAndCompensation(t *testing.T) {
	svc, recipients, desk := unitReviewServiceWithNotifier(t, nil)
	now := domain.Now()
	buyerCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{
		TenantID: "shop", UserID: 801, DeptID: 8, UserName: "张三",
	})
	opsCtx := database.WithDataScope(
		jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{
			TenantID: "shop", UserID: 901, DeptID: 8, UserName: "运营甲",
		}),
		database.DataScope{Type: database.DataScopeAll},
	)

	// 1. 买家提交申请：Desk 暂不可用时主事务仍必须提交成功（绝不回滚）。
	desk.sendErr = errors.New("desk unavailable")
	rechargeA := seedSQLitePaidRecharge(t, svc, 801, 8, 1000, 1000, 1000, now.Add(-2*time.Minute), nil, "", time.Time{}, "")
	ticketA, err := svc.ApplyMyRefund(buyerCtx, &v1.ApplyMyRefundRequest{
		RechargeId: rechargeA.String(), RequestId: "apply_notify_fail_01", Reason: "误充值",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", ticketA.State)
	require.Len(t, recipients.calls, 1)
	require.False(t, recipients.calls[0].ctxHasClaims, "出站机器调用必须剥离用户 Claims")
	require.Equal(t, "shop", recipients.calls[0].tenant)
	require.Equal(t, v1.PermissionRechargeRefund, recipients.calls[0].req.GetPermission())
	require.Len(t, desk.sent, 1)
	require.Equal(t, inboxEventRefundPending, desk.sent[0].GetEventType())
	require.Equal(t, inboxBizTypeRefund, desk.sent[0].GetBizType())
	require.Equal(t, "/commerce/orders?tab=refund-review&refund_id="+ticketA.Id, desk.sent[0].GetActionUrl())
	require.Equal(t, inboxActionStatusOpen, desk.sent[0].GetActionStatus())
	require.NotContains(t, desk.sent[0].GetTitle()+desk.sent[0].GetSummary(), "MCH_SECRET_REF_999")
	require.NotContains(t, desk.sent[0].GetTitle()+desk.sent[0].GetSummary(), channel.WeChat)

	// 2. 补偿扫描：仅扫描 24h 内 PENDING_REVIEW + USER，排除超过 24h 或 ADMIN 或终态单。
	desk.sendErr = nil
	oldID := snowflake.NextID()
	adminID := snowflake.NextID()
	rejectedID := snowflake.NextID()
	seedSQLitePaidRecharge(t, svc, 802, 8, 2000, 2000, 2000, now.Add(-25*time.Hour), &oldID, "PENDING_REVIEW", now.Add(-25*time.Hour), "USER")
	seedSQLitePaidRecharge(t, svc, 803, 8, 2000, 2000, 2000, now.Add(-1*time.Hour), &adminID, "PENDING_REVIEW", now.Add(-1*time.Hour), "ADMIN")
	seedSQLitePaidRecharge(t, svc, 804, 8, 2000, 2000, 2000, now.Add(-1*time.Hour), &rejectedID, "REJECTED", now.Add(-1*time.Hour), "USER")

	sentBeforeComp := len(desk.sent)
	require.NoError(t, svc.CompensatePendingRefundNotifications(t.Context()))
	require.Len(t, desk.sent, sentBeforeComp+1, "仅 24h 内 USER+PENDING_REVIEW 的 ticketA 应被补偿投递")
	require.Equal(t, ticketA.Id, snowflake.ID(desk.sent[sentBeforeComp].GetBizId()).String())

	// 3. 审批通过：即使 ResolveInboxByBiz 失败，仍应继续向买家本人投递 PAYMENT_REFUND_RESULT 且不回滚审批结果。
	desk.resolveErr = errors.New("resolve temporary error")
	approved, err := svc.ApproveRefundReview(opsCtx, &v1.ApproveRefundReviewRequest{
		Id: ticketA.Id, Revision: ticketA.Revision, Note: "核对无误",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING", approved.State)
	require.Len(t, desk.resolved, 1)
	require.Equal(t, "APPROVED", desk.resolved[0].GetHandleResult())
	require.Equal(t, int64(901), desk.resolved[0].GetHandledBy())
	require.Equal(t, "运营甲", desk.resolved[0].GetHandledByName())
	require.Len(t, desk.sent, sentBeforeComp+2)
	buyerMsg := desk.sent[len(desk.sent)-1]
	require.Equal(t, inboxEventRefundResult, buyerMsg.GetEventType())
	require.Equal(t, []int64{801}, buyerMsg.GetRecipientUserIds())
	require.Equal(t, "/commerce/my-assets?recharge_id="+rechargeA.String(), buyerMsg.GetActionUrl())
	require.Equal(t, inboxActionStatusInfo, buyerMsg.GetActionStatus())

	// 4. 运营驳回：消红点 + 向买家投递 REJECTED 结果通知（不含内部商户号/缺口）。
	desk.resolveErr = nil
	rechargeB := seedSQLitePaidRecharge(t, svc, 805, 8, 500, 500, 100, now.Add(-2*time.Minute), nil, "", time.Time{}, "")
	buyerBCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{
		TenantID: "shop", UserID: 805, DeptID: 8, UserName: "李四",
	})
	ticketB, err := svc.ApplyMyRefund(buyerBCtx, &v1.ApplyMyRefundRequest{
		RechargeId: rechargeB.String(), RequestId: "apply_notify_reject1", Reason: "误购买",
	})
	require.NoError(t, err)
	rejected, err := svc.RejectRefundReview(opsCtx, &v1.RejectRefundReviewRequest{
		Id: ticketB.Id, Revision: ticketB.Revision, Reason: "已使用权益不支持退款",
	})
	require.NoError(t, err)
	require.Equal(t, "REJECTED", rejected.State)
	require.Equal(t, "REJECTED", desk.resolved[len(desk.resolved)-1].GetHandleResult())
	rejectMsg := desk.sent[len(desk.sent)-1]
	require.Equal(t, inboxEventRefundResult, rejectMsg.GetEventType())
	require.Equal(t, []int64{805}, rejectMsg.GetRecipientUserIds())
	require.Contains(t, rejectMsg.GetSummary(), "已使用权益不支持退款")
	require.NotContains(t, rejectMsg.GetSummary(), "MCH_SECRET_REF_999")

	// 5. 买家撤销：仅调用 ResolveInboxByBiz(BUYER_CANCELLED)，不投递 PAYMENT_REFUND_RESULT。
	rechargeC := seedSQLitePaidRecharge(t, svc, 806, 8, 500, 500, 500, now.Add(-2*time.Minute), nil, "", time.Time{}, "")
	buyerCCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{
		TenantID: "shop", UserID: 806, DeptID: 8, UserName: "王五",
	})
	ticketC, err := svc.ApplyMyRefund(buyerCCtx, &v1.ApplyMyRefundRequest{
		RechargeId: rechargeC.String(), RequestId: "apply_notify_cancel1", Reason: "想再保留",
	})
	require.NoError(t, err)
	sentBeforeCancel := len(desk.sent)
	cancelled, err := svc.CancelMyRefund(buyerCCtx, &v1.CancelMyRefundRequest{
		Id: ticketC.Id, Revision: ticketC.Revision,
	})
	require.NoError(t, err)
	require.Equal(t, "CANCELLED", cancelled.State)
	require.Len(t, desk.sent, sentBeforeCancel, "买家自行撤销不应推送 PAYMENT_REFUND_RESULT")
	require.Equal(t, "BUYER_CANCELLED", desk.resolved[len(desk.resolved)-1].GetHandleResult())
}

type machineContractAuthStub struct {
	systemv1.UnimplementedSystemServiceServer
	deskv1.UnimplementedDeskServiceServer
	mu              sync.Mutex
	recipientCalled int
	sendCalled      int
	resolveCalled   int
	sawUserClaims   bool
	sawUserMetadata bool
	machineCaller   string
}

func (m *machineContractAuthStub) ResolveNotificationRecipients(
	ctx context.Context,
	req *systemv1.ResolveNotificationRecipientsRequest,
) (*systemv1.ResolveNotificationRecipientsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recipientCalled++
	if jwt.FromClaims(ctx) != nil {
		m.sawUserClaims = true
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok && rpc.HasUserIdentityMetadata(md) {
		m.sawUserMetadata = true
	}
	m.machineCaller = rpc.MachineCaller(ctx)
	return &systemv1.ResolveNotificationRecipientsResponse{UserIds: []int64{901}}, nil
}

func (m *machineContractAuthStub) SendTargetedNotification(
	ctx context.Context,
	req *deskv1.SendTargetedNotificationRequest,
) (*deskv1.SendTargetedNotificationResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sendCalled++
	if jwt.FromClaims(ctx) != nil {
		m.sawUserClaims = true
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok && rpc.HasUserIdentityMetadata(md) {
		m.sawUserMetadata = true
	}
	return &deskv1.SendTargetedNotificationResponse{
		DeliveredCount:   int32(len(req.GetRecipientUserIds())),
		DeliveredUserIds: req.GetRecipientUserIds(),
	}, nil
}

func (m *machineContractAuthStub) ResolveInboxByBiz(
	ctx context.Context,
	req *deskv1.ResolveInboxByBizRequest,
) (*deskv1.ResolveInboxByBizResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.resolveCalled++
	if jwt.FromClaims(ctx) != nil {
		m.sawUserClaims = true
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok && rpc.HasUserIdentityMetadata(md) {
		m.sawUserMetadata = true
	}
	return &deskv1.ResolveInboxByBizResponse{ResolvedCount: 1, AffectedUserIds: []int64{901}}, nil
}

type noopAuthorizer struct{}

func (noopAuthorizer) Authorize(ctx context.Context, _ []string, _ contract.PermissionMode, _ snowflake.ID) (context.Context, snowflake.ID, error) {
	return ctx, 0, nil
}

// TestDeskRefundNotifierContractAuthMachineRPC 验证携带用户身份的请求触发 DeskRefundNotifier 时能完整通过真实 ContractAuthInterceptor 机器鉴权。
func TestDeskRefundNotifierContractAuthMachineRPC(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t)
	issuer.RegisterService("commerce", "blade-rpc-commerce", "secret-commerce")
	rules := []rpctest.TestMachineRule{
		{
			Target:   "system",
			Methods:  []string{"/system.v1.SystemService/ResolveNotificationRecipients"},
			Scope:    "blade.rpc.system.notification-recipients",
			Callers:  []string{"commerce"},
			Identity: "machine",
		},
		{
			Target:   "desk",
			Methods:  []string{"/desk.v1.DeskService/SendTargetedNotification", "/desk.v1.DeskService/ResolveInboxByBiz"},
			Scope:    "blade.rpc.desk.inbox-dispatch",
			Callers:  []string{"commerce"},
			Identity: "machine",
		},
	}

	sysReg, err := contract.Load(systemv1.File_api_proto_system_v1_system_proto)
	require.NoError(t, err)
	deskReg, err := contract.Load(deskv1.File_api_proto_desk_v1_desk_proto)
	require.NoError(t, err)
	sysAuth, err := rpc.NewContractAuthInterceptor(rpc.ContractAuthOptions{
		Registry: sysReg, Services: []string{systemv1.SystemService_ServiceDesc.ServiceName},
		FixedTenant: "shop", Authorizer: noopAuthorizer{},
	})
	require.NoError(t, err)
	deskAuth, err := rpc.NewContractAuthInterceptor(rpc.ContractAuthOptions{
		Registry: deskReg, Services: []string{deskv1.DeskService_ServiceDesc.ServiceName},
		FixedTenant: "shop", Authorizer: noopAuthorizer{},
	})
	require.NoError(t, err)

	stub := &machineContractAuthStub{}

	sysLis := bufconn.Listen(1 << 20)
	sysSrv := grpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "system", rules), sysAuth))
	systemv1.RegisterSystemServiceServer(sysSrv, stub)
	go func() { _ = sysSrv.Serve(sysLis) }()
	t.Cleanup(func() { sysSrv.Stop(); _ = sysLis.Close() })

	deskLis := bufconn.Listen(1 << 20)
	deskSrv := grpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "desk", rules), deskAuth))
	deskv1.RegisterDeskServiceServer(deskSrv, stub)
	go func() { _ = deskSrv.Serve(deskLis) }()
	t.Cleanup(func() { deskSrv.Stop(); _ = deskLis.Close() })

	sysConn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: "passthrough:///system", DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return sysLis.DialContext(ctx) }),
		grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "commerce", "system", rules)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sysConn.Close() })

	deskConn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: "passthrough:///desk", DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return deskLis.DialContext(ctx) }),
		grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "commerce", "desk", rules)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = deskConn.Close() })

	notifier := NewDeskRefundNotifier("shop", systemv1.NewSystemServiceClient(sysConn), deskv1.NewDeskServiceClient(deskConn))
	require.NotNil(t, notifier)

	// 模拟真实用户 HTTP 请求上下文（同时带 BladeClaims 与用户出站 Metadata），验证通知器会剥离用户上下文。
	userCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{
		TenantID: "shop", UserID: 801, DeptID: 8, UserName: "买家甲",
	})
	userCtx = metadata.NewOutgoingContext(userCtx, metadata.Pairs(rpc.MetadataUserID, "801"))

	refundID := snowflake.NextID()
	rechargeID := snowflake.NextID()
	notifier.NotifyRefundPending(userCtx, refundID, &v1.AdminRechargeOrder{
		Order: &v1.RechargeOrder{Id: rechargeID.String(), AmountFen: "1000", Points: "1000"},
	}, &v1.RechargeRefund{Id: refundID.String()})

	notifier.NotifyRefundResolved(userCtx, refundID, rechargeID, 801, 1000, 1000, "APPROVED", 901, "运营甲", "核对通过")
	notifier.NotifyManualConfirmRequired(userCtx, refundID, &v1.AdminRechargeOrder{
		Order: &v1.RechargeOrder{Id: rechargeID.String(), AmountFen: "1000", Points: "1000"},
	}, &v1.RechargeRefund{Id: refundID.String(), State: "MANUAL_CONFIRM"})
	notifier.NotifyManualRefundResolved(userCtx, refundID, rechargeID, 801, 1000, 1000, "CONFIRMED_SUCCEEDED", 901, "运营甲")

	stub.mu.Lock()
	defer stub.mu.Unlock()
	require.Equal(t, 2, stub.recipientCalled)
	require.Equal(t, 4, stub.sendCalled)
	require.Equal(t, 2, stub.resolveCalled)
	require.Equal(t, "commerce", stub.machineCaller)
	require.False(t, stub.sawUserClaims)
	require.False(t, stub.sawUserMetadata)
}

// TestDeskRefundNotifierManualConfirmAndCompensation 验证 MANUAL_CONFIRM 待办投递、24h 补偿与人工结案双通知隔离。
func TestDeskRefundNotifierManualConfirmAndCompensation(t *testing.T) {
	svc, recipients, desk := unitReviewServiceWithNotifier(t, nil)
	now := domain.Now()

	// 1. 24h 补偿扫描同时覆盖 MANUAL_CONFIRM（按 update_time 窗口）且排除超 24h 旧记录。
	recentManualID := snowflake.NextID()
	oldManualID := snowflake.NextID()
	seedSQLitePaidRecharge(t, svc, 811, 8, 1200, 1200, 1200, now.Add(-2*time.Hour), &recentManualID, "MANUAL_CONFIRM", now.Add(-30*time.Minute), "ADMIN")
	seedSQLitePaidRecharge(t, svc, 812, 8, 1200, 1200, 1200, now.Add(-30*time.Hour), &oldManualID, "MANUAL_CONFIRM", now.Add(-26*time.Hour), "ADMIN")

	require.NoError(t, svc.CompensatePendingRefundNotifications(t.Context()))
	require.Len(t, recipients.calls, 1)
	require.Equal(t, v1.PermissionRechargeRefund, recipients.calls[0].req.GetPermission())
	require.Len(t, desk.sent, 1)
	manualMsg := desk.sent[0]
	require.Equal(t, inboxEventRefundPending, manualMsg.GetEventType())
	require.Equal(t, inboxBizTypeRefundManual, manualMsg.GetBizType())
	require.Equal(t, recentManualID.Int64(), manualMsg.GetBizId())
	require.Equal(t, inboxActionStatusOpen, manualMsg.GetActionStatus())
	require.Equal(t, "/commerce/orders?tab=refund-review&refund_id="+recentManualID.String(), manualMsg.GetActionUrl())
	require.NotContains(t, manualMsg.GetTitle()+manualMsg.GetSummary(), "MCH_SECRET_REF_999")

	// 2. 人工结案通知：即使 ResolveInboxByBiz 暂不可用，也继续以 biz_type = PAYMENT_REFUND_MANUAL 通知买家。
	notifier := svc.RefundNotifier
	desk.resolveErr = errors.New("desk resolve down")
	notifier.NotifyManualRefundResolved(t.Context(), recentManualID, 7001, 811, 1200, 1200, "CONFIRMED_SUCCEEDED", 901, "运营甲")
	require.Len(t, desk.resolved, 1)
	require.Equal(t, inboxBizTypeRefundManual, desk.resolved[0].GetBizType())
	require.Equal(t, "CONFIRMED_SUCCEEDED", desk.resolved[0].GetHandleResult())
	require.Len(t, desk.sent, 2)
	succBuyer := desk.sent[1]
	require.Equal(t, inboxEventRefundResult, succBuyer.GetEventType())
	require.Equal(t, inboxBizTypeRefundManual, succBuyer.GetBizType())
	require.Equal(t, []int64{811}, succBuyer.GetRecipientUserIds())
	require.Contains(t, succBuyer.GetTitle(), "已确认到账")
	require.Equal(t, "/commerce/my-assets?recharge_id=7001", succBuyer.GetActionUrl())

	desk.resolveErr = nil
	notifier.NotifyManualRefundResolved(t.Context(), recentManualID, 7001, 811, 1200, 1200, "CONFIRMED_FAILED", 901, "运营甲")
	require.Len(t, desk.resolved, 2)
	require.Equal(t, "CONFIRMED_FAILED", desk.resolved[1].GetHandleResult())
	require.Len(t, desk.sent, 3)
	failBuyer := desk.sent[2]
	require.Equal(t, inboxBizTypeRefundManual, failBuyer.GetBizType())
	require.Contains(t, failBuyer.GetTitle(), "未成功")
	require.NotContains(t, failBuyer.GetTitle()+failBuyer.GetSummary(), "积分")
}

// TestDeskDirectPurchaseNotifierFallbackCopy 验证未成交已转余额买家通知采用通俗元计价与无研发词条文案。
func TestDeskDirectPurchaseNotifierFallbackCopy(t *testing.T) {
	desk := &stubDeskInbox{}
	notifier := NewDeskDirectPurchaseNotifier("shop", desk)
	require.NotNil(t, notifier)

	dpID := snowflake.NextID()
	notifier.NotifyDirectPurchaseFallback(t.Context(), DirectFulfillOutcome{
		DirectID:       dpID,
		BuyerID:        808,
		ProductName:    "高速月卡",
		CashAmountFen:  1980,
		FallbackReason: "OUT_OF_STOCK",
	})

	require.Len(t, desk.sent, 1)
	msg := desk.sent[0]
	require.Equal(t, inboxEventDirectPurchaseFallback, msg.GetEventType())
	require.Equal(t, inboxBizTypeDirectFallback, msg.GetBizType())
	require.Equal(t, dpID.Int64(), msg.GetBizId())
	require.Equal(t, []int64{808}, msg.GetRecipientUserIds())
	require.Equal(t, "下单未成交，实付 ¥19.80 已转入您的余额", msg.GetTitle())
	require.Contains(t, msg.GetSummary(), "下单未成交，实付 ¥19.80 已转入您的余额")
	require.Contains(t, msg.GetSummary(), "商品库存不足")
	require.Equal(t, "/commerce/my-orders?view=direct&id="+dpID.String(), msg.GetActionUrl())
	require.Equal(t, inboxActionStatusInfo, msg.GetActionStatus())
	for _, banned := range []string{"兜底", "积分", "兑换"} {
		require.NotContains(t, msg.GetTitle()+msg.GetSummary(), banned)
	}
}
