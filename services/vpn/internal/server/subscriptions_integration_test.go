//go:build integration

package server

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/fulfillment/contracttest"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
)

type defaultOperatorGrantReader struct{}

func (defaultOperatorGrantReader) GetBool(_ context.Context, def settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Key: def.Key, Value: def.DefaultBool, Source: settings.SourceDefault}, nil
}

func (r defaultOperatorGrantReader) GetServiceBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return r.GetBool(ctx, def, mode)
}

type subscriptionBuyerLookup struct{}

// GetUser 模拟 System 返回真实服务需要核对的租户和账号状态。
func (subscriptionBuyerLookup) GetUser(_ context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	tid := "shop"
	if req.GetUserId() == 99 {
		tid = "other"
	}
	return &systemv1.GetUserResponse{User: &systemv1.UserInfo{Id: req.GetUserId(), TenantId: tid, Status: 1, DeptId: 12}}, nil
}

func subscriptionFixtureAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
	user := jwt.FromClaims(ctx).UserID
	if req.GetPermission() == v1.PermissionSubscriptionLink && user == 88 {
		return nil, status.Error(codes.PermissionDenied, "缺少链接权限")
	}
	return &systemv1.ResolveBusinessAccessResponse{Allowed: true, UserId: user, AllData: true,
		TargetUserValid: req.GetTargetUserId() != 99, TargetDeptId: 12}, nil
}

func exerciseVPNSubscriptions(t *testing.T, db *gorm.DB, plan *v1.PlanView) {
	t.Helper()
	operator := fixtureIdentity(t, "shop", 7)
	platform := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	owner := fixtureIdentity(t, "shop", 22)
	access := inventoryAccess(subscriptionFixtureAccess)
	version := plan.GetPublished().GetId()
	hk, sg := newRoutingPanel(t, "hk-sub-fixture", "vless"), newRoutingPanel(t, "sg-sub-fixture", "trojan")
	dir := t.TempDir()
	caPath, keyPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "keys.json")
	checkErr(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: hk.Certificate().Raw}), 0600))
	checkErr(t, os.WriteFile(keyPath, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(make([]byte, 32)))), 0600))
	cfg := config.PanelStoreConfig{KeyFile: keyPath, CAFile: caPath, AllowedOrigins: []string{hk.URL, sg.URL}, Timeout: time.Second}
	newServer := func() *Server {
		s := New(access, nil, db)
		checkErr(t, s.EnablePanelStore(cfg, true))
		s.EnableAccountManagement(nil, "")
		s.EnableSubscriptions()
		s.SetRuntimeSettings(defaultOperatorGrantReader{})
		t.Cleanup(s.ClosePanelStore)
		return s
	}
	first, restarted := newServer(), newServer()
	hkRow, err := first.SavePanel(platform, &v1.SavePanelRequest{Key: "hk", Name: "HK", Origin: hk.URL,
		Enabled: true, Username: "hk-sub-fixture", Password: "hk-sub-fixture-secret", CreateProtocol: "vless"})
	checkErr(t, err)
	sgRow, err := first.SavePanel(platform, &v1.SavePanelRequest{Key: "sg", Name: "SG", Origin: sg.URL,
		Enabled: true, Username: "sg-sub-fixture", Password: "sg-sub-fixture-secret", CreateProtocol: "trojan"})
	checkErr(t, err)
	bind := func(panelID int64, enabled bool, defaultForNew *bool) {
		t.Helper()
		binding, err := first.SetPanelPlanBinding(platform, &v1.SetPanelPlanBindingRequest{PanelId: panelID,
			PlanId: plan.GetId(), TenantId: "shop", Enabled: enabled, DefaultForNew: defaultForNew})
		checkErr(t, err)
		if defaultForNew != nil && binding.GetDefaultForNew() != *defaultForNew {
			t.Fatal("默认面板配置未保存")
		}
	}

	fulfillmentRules := []rpctest.TestMachineRule{{
		Target:   "vpn",
		Methods:  []string{"/fulfillment.v1.FulfillmentService/*"},
		Scope:    "blade.rpc.vpn.fulfillment",
		Callers:  []string{"commerce"},
		Identity: "machine",
	}}
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	checkErr(t, err)
	grpcServer := rpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "vpn", fulfillmentRules)))
	fulfillmentv1.RegisterFulfillmentServiceServer(grpcServer, NewFulfillment(first, subscriptionBuyerLookup{}, []string{"shop", "other", "SHOP"}))
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: listener.Addr().String(), Timeout: 2000})
	checkErr(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := fulfillmentv1.NewFulfillmentServiceClient(conn)
	call := func(tid string) context.Context {
		tok := issuer.SignToken(t, "commerce", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope(tid))
		return rpctest.WithMachineBearerToken(tenant.WithTenant(t.Context(), tid), tok)
	}
	shop := call("shop")
	list := &fulfillmentv1.ListEntitlementVersionsRequest{}
	get := &fulfillmentv1.GetEntitlementVersionRequest{VersionId: strconv.FormatInt(version, 10)}
	_, err = client.ListEntitlementVersions(tenant.WithTenant(t.Context(), "shop"), list)
	expectStatus(t, err, codes.Unauthenticated)
	_, err = client.ListEntitlementVersions(call("denied"), list)
	expectStatus(t, err, codes.PermissionDenied)
	_, err = client.GetEntitlementVersion(call("other"), get)
	expectStatus(t, err, codes.NotFound)
	_, err = client.GetEntitlementVersion(call("SHOP"), get)
	expectStatus(t, err, codes.NotFound)
	_, err = client.GetEntitlementVersion(shop, get)
	expectStatus(t, err, codes.FailedPrecondition)

	grant := &v1.GrantSubscriptionRequest{RequestId: "operator-fixture-key", OwnerUserId: 22, VersionId: version, PanelId: hkRow.Id}
	_, err = first.GrantSubscription(operator, grant)
	expectStatus(t, err, codes.FailedPrecondition)
	bind(hkRow.Id, true, nil)
	hello, err := client.ListEntitlementVersions(shop, list)
	checkErr(t, err)
	if hello.Total != 1 || hello.GetRecords()[0].GetMaxQuantity() != 1 || len(hello.GetRecords()[0].GetDisplayItems()) != 2 {
		t.Fatalf("权益目录错误 %v", hello)
	}
	bind(sgRow.Id, true, nil)
	_, err = client.GetEntitlementVersion(shop, get)
	expectStatus(t, err, codes.FailedPrecondition)
	empty, err := client.ListEntitlementVersions(shop, list)
	checkErr(t, err)
	if empty.Total != 0 {
		t.Fatalf("存在多候选无默认时不可销售 %v", empty)
	}
	submit := func(id, buyer string) *fulfillmentv1.SubmitFulfillmentRequest {
		return &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: id, OrderId: id + "1", BuyerId: buyer, VersionId: get.VersionId, Quantity: 1}
	}
	blocked, err := client.SubmitFulfillment(shop, submit("61", "23"))
	checkErr(t, err)
	if blocked.GetFailureCode() != "default_panel_required" {
		t.Fatalf("缺少默认面板应持久记录 %v", blocked)
	}
	on := true
	bind(sgRow.Id, true, &on)
	previewRequest := &fulfillmentv1.PreviewPurchaseRequest{BuyerId: "22", VersionId: get.VersionId, Quantity: 1}
	_, err = client.PreviewPurchase(tenant.WithTenant(t.Context(), "shop"), previewRequest)
	expectStatus(t, err, codes.Unauthenticated)
	_, err = client.PreviewPurchase(call("denied"), previewRequest)
	expectStatus(t, err, codes.PermissionDenied)
	_, err = client.PreviewPurchase(call("other"), previewRequest)
	expectStatus(t, err, codes.PermissionDenied)
	preview, err := client.PreviewPurchase(shop, previewRequest)
	checkErr(t, err)
	if preview.GetTerms().GetAction() != "activate" || preview.GetTerms().GetPeriod() != nil {
		t.Fatalf("首次购买预览错误 %v", preview)
	}
	invalidPreview := proto.Clone(previewRequest).(*fulfillmentv1.PreviewPurchaseRequest)
	invalidPreview.Quantity = 2
	_, err = client.PreviewPurchase(shop, invalidPreview)
	expectStatus(t, err, codes.InvalidArgument)
	first.SetRuntimeSettings(stubOperatorSettingReader{fn: func(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
		if def.Key != v1.KeyCommerceFulfillmentEnabled || mode != settings.ReadAuthoritative || jwt.FromClaims(ctx) != nil {
			return settings.BoolResult{}, fmt.Errorf("非预期的商城履约配置读取")
		}
		return settings.BoolResult{Value: false}, nil
	}})
	_, err = client.GetEntitlementVersion(shop, get)
	expectStatus(t, err, codes.FailedPrecondition)
	_, err = client.GetEntitlementVersion(shop, &fulfillmentv1.GetEntitlementVersionRequest{
		VersionId: get.VersionId, Purpose: fulfillmentv1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_DRAFT_BINDING,
	})
	checkErr(t, err)
	closedRequest := submit("66", "26")
	closedResult, err := client.SubmitFulfillment(shop, closedRequest)
	checkErr(t, err)
	if closedResult.GetFailureCode() != commerceFulfillmentDisabled || closedResult.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED {
		t.Fatalf("新接单关闭时应返回未交付: %v", closedResult)
	}
	var closedRow subscription
	checkErr(t, subscriptionRows(operator, db).Where("request_id = ?", closedRequest.FulfillmentId).Take(&closedRow).Error)
	if closedRow.HoldsSlot != subscriptionSlotFree || hk.creates.Load() != 0 || sg.creates.Load() != 0 {
		t.Fatal("拒绝受理的履约占用了订阅名额或调用了面板")
	}
	first.SetRuntimeSettings(stubOperatorSettingReader{fn: func(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
		return settings.BoolResult{}, settings.ErrUnavailable
	}})
	failed := submit("67", "26")
	_, err = client.SubmitFulfillment(shop, failed)
	expectStatus(t, err, codes.Unavailable)
	_, err = client.GetFulfillment(shop, &fulfillmentv1.GetFulfillmentRequest{FulfillmentId: failed.FulfillmentId, BuyerId: failed.BuyerId})
	expectStatus(t, err, codes.NotFound)
	first.SetRuntimeSettings(defaultOperatorGrantReader{})
	replayedClosed, err := client.SubmitFulfillment(shop, closedRequest)
	checkErr(t, err)
	if replayedClosed.GetFailureCode() != commerceFulfillmentDisabled {
		t.Fatalf("重新开启后应回放原终态: %v", replayedClosed)
	}
	invalid, err := client.SubmitFulfillment(shop, submit("62", "99"))
	checkErr(t, err)
	if invalid.GetFailureCode() != "buyer_unavailable" {
		t.Fatalf("买家归属异常 %v", invalid)
	}

	type grantResult struct {
		view *v1.SubscriptionView
		err  error
	}
	grants := make(chan grantResult, 8)
	for i := range cap(grants) {
		replica := []*Server{first, restarted}[i%2]
		go func() {
			view, err := replica.GrantSubscription(operator, grant)
			grants <- grantResult{view, err}
		}()
	}
	var original *v1.SubscriptionView
	for range cap(grants) {
		result := <-grants
		checkErr(t, result.err)
		if original == nil {
			original = result.view
		}
		if original.GetId() != result.view.GetId() || hk.creates.Load() != 0 {
			t.Fatal("并行同键发放没有回放或提前调用了上游")
		}
	}
	conflict := make(chan error, 4)
	for range cap(conflict) {
		go func() {
			result, err := client.SubmitFulfillment(shop, submit("63", "22"))
			if err == nil && result.GetFailureCode() != "subscription_pending" {
				err = fmt.Errorf("并行商城申请越过订阅上限 %v", result)
			}
			conflict <- err
		}()
	}
	for range cap(conflict) {
		checkErr(t, <-conflict)
	}
	preview, err = client.PreviewPurchase(shop, previewRequest)
	checkErr(t, err)
	if preview.GetReason() != "subscription_pending" {
		t.Fatalf("待确认开通仍允许购买 %v", preview)
	}
	purchase := submit("64", "23")
	result, err := client.SubmitFulfillment(shop, purchase)
	checkErr(t, err)
	if result.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING {
		t.Fatalf("商城首次受理异常 %v", result)
	}
	bind(hkRow.Id, true, &on)
	bind(sgRow.Id, false, nil)
	draft, err := first.SavePlanDraft(operator, &v1.SavePlanDraftRequest{
		Plan:  &v1.PlanRevisionRequest{Id: plan.Id, Revision: plan.Revision},
		Terms: &v1.PlanTerms{Name: "另一版本", DurationDays: 60, QuotaBytes: 9000},
	})
	checkErr(t, err)
	plan, err = publishLegacyPlanFixture(first, operator, &v1.PlanRevisionRequest{Id: draft.Id, Revision: draft.Revision})
	checkErr(t, err)
	sg.loseCreate.Store(true)
	restarted.processDueSubscriptions(t.Context())
	query := &fulfillmentv1.GetFulfillmentRequest{FulfillmentId: "64", BuyerId: "23"}
	read, err := client.GetFulfillment(shop, query)
	checkErr(t, err)
	if read.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_UNCERTAIN ||
		hk.creates.Load() != 1 || sg.creates.Load() != 1 {
		t.Fatalf("未保留固定面板或超时状态 %v", read)
	}
	dueNow := func() {
		t.Helper()
		makeSubscriptionsDue(t, db)
		first.processDueSubscriptions(t.Context())
	}
	dueNow()
	dueNow()
	delivered, err := client.GetFulfillment(shop, query)
	checkErr(t, err)
	if delivered.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED || sg.creates.Load() != 1 {
		t.Fatalf("重启核实未恢复或重复写入 %v", delivered)
	}
	// 面板明确拒绝后释放名额，随后以新请求开通。原请求仍回放终态。
	retryGrant := &v1.GrantSubscriptionRequest{RequestId: "panel-rejected-grant", OwnerUserId: 26, VersionId: version, PanelId: hkRow.Id}
	rejected, err := first.GrantSubscription(operator, retryGrant)
	checkErr(t, err)
	hk.rejectCreate.Store(true)
	dueNow()
	terminal, err := restarted.GrantSubscription(operator, retryGrant)
	checkErr(t, err)
	if terminal.GetId() != rejected.GetId() || terminal.GetState() != "not_delivered" || terminal.GetFailureCode() != "panel_rejected" {
		t.Fatalf("明确拒绝未保留终态 %v", terminal)
	}
	retryGrant.RequestId = "grant-after-panel-reject"
	accepted, err := restarted.GrantSubscription(operator, retryGrant)
	checkErr(t, err)
	if accepted.GetId() == rejected.GetId() || accepted.GetState() != "processing" {
		t.Fatalf("明确拒绝后未释放占位 %v", accepted)
	}
	dueNow()
	dueNow()
	activeRetry, err := first.GrantSubscription(operator, retryGrant)
	checkErr(t, err)
	if activeRetry.GetState() != "active" || hk.creates.Load() != 2 {
		t.Fatalf("新请求未交付或重复开通 %v", activeRetry)
	}
	t.Run("认领后复用账户并依次交付套餐周期", func(t *testing.T) {
		target := &v1.BindAccountRequest{Username: "shared", TenantId: "shop", OwnerUserId: 29, PanelId: &hkRow.Id}
		preview, err := first.PreviewAccount(platform, target)
		checkErr(t, err)
		target.PreviewVersion = preview.GetVersion()
		account, err := first.BindAccount(platform, target)
		checkErr(t, err)
		createsBefore := hk.creates.Load()
		request := &v1.GrantSubscriptionRequest{RequestId: "grant-for-claimed-account", OwnerUserId: 29, VersionId: version, PanelId: hkRow.Id}
		grant, err := first.GrantSubscription(operator, request)
		checkErr(t, err)
		dueNow()
		dueNow()
		view, err := first.GetAccount(operator, &v1.AccountIDRequest{Id: account.GetId()})
		checkErr(t, err)
		if hk.creates.Load() != createsBefore || view.GetSubscription().GetId() != grant.GetId() ||
			view.GetSubscription().GetState() != "active" {
			t.Fatal("已认领账户开通应在原面板账户上交付套餐")
		}
		owner := fixtureIdentity(t, "shop", 29)
		base, err := first.ListMySubscriptions(owner, &v1.ListMySubscriptionsRequest{})
		checkErr(t, err)
		if len(base.GetRecords()) != 1 || base.GetRecords()[0].GetState() != "active" {
			t.Fatalf("准备续期所需的有效订阅失败 %v", base)
		}
		current := base.GetRecords()[0]
		before := hk.changes.Load()
		var firstRenewal *v1.SubscriptionView
		for _, key := range []string{"schedule-renewal-first", "schedule-renewal-second"} {
			request := &v1.GrantSubscriptionRequest{RequestId: key, OwnerUserId: 29, VersionId: version, PanelId: hkRow.Id}
			nextPeriod, err := first.GrantSubscription(operator, request)
			checkErr(t, err)
			replay, err := restarted.GrantSubscription(operator, request)
			checkErr(t, err)
			if nextPeriod.GetId() != replay.GetId() || nextPeriod.GetState() != "scheduled" ||
				nextPeriod.GetStartsAt() != current.GetExpiresAt() || nextPeriod.GetExpiresAt() <= nextPeriod.GetStartsAt() {
				t.Fatalf("续期周期未按已承诺期限接续或同键重新受理 %v", nextPeriod)
			}
			if firstRenewal == nil {
				firstRenewal = nextPeriod
			}
			current = nextPeriod
		}
		mall, err := client.SubmitFulfillment(shop, submit("68", "29"))
		checkErr(t, err)
		if mall.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING ||
			mall.GetNextCheckAt() != current.GetExpiresAt() || mall.GetReservation().GetStartsAt() != current.GetExpiresAt() {
			t.Fatalf("商城续期未在已预约周期之后排期 %v", mall)
		}
		for _, page := range []int32{1, 2, 5} {
			single, err := first.ListMySubscriptions(owner, &v1.ListMySubscriptionsRequest{Current: page, Size: 1})
			checkErr(t, err)
			summary := single.GetSummary()
			if len(single.GetRecords()) > 1 || summary.GetCurrentPeriod().GetId() != grant.GetId() ||
				summary.GetCurrentPeriod().GetUsageState() != "available" ||
				summary.GetCurrentPeriodEndsAt() != firstRenewal.GetStartsAt() ||
				summary.GetPurchasedUntil() != mall.GetReservation().GetExpiresAt() ||
				summary.GetNextTrafficResetAt() != firstRenewal.GetStartsAt() || summary.GetTrafficResetPending() {
				t.Fatalf("第 %d 页的摘要未覆盖全部已承诺周期 %v", page, summary)
			}
		}
		for _, other := range []context.Context{fixtureIdentity(t, "other", 29), fixtureIdentity(t, "SHOP", 29), fixtureIdentity(t, "shop", 98)} {
			isolated, err := first.ListMySubscriptions(other, &v1.ListMySubscriptionsRequest{Size: 1})
			checkErr(t, err)
			if isolated.GetSummary() != nil || len(isolated.GetRecords()) != 0 {
				t.Fatalf("本人订阅泄漏了其他账户或租户的期限 %v", isolated)
			}
		}
		dueNow()
		if hk.changes.Load() != before {
			t.Fatal("当前周期到期前不得改动面板配置")
		}
		now := time.Now().Unix()
		checkErr(t, subscriptionRows(operator, db).Where("id = ?", base.GetRecords()[0].GetId()).Update("expires_at", now-1).Error)
		checkErr(t, subscriptionRows(operator, db).Where("id = ?", firstRenewal.GetId()).
			Updates(map[string]any{"starts_at": now - 1, "expires_at": now - 1 + int64(firstRenewal.GetDurationDays())*86400}).Error)
		waiting, err := first.ListMySubscriptions(owner, &v1.ListMySubscriptionsRequest{Size: 1})
		checkErr(t, err)
		if waiting.GetSummary().GetCurrentPeriod() != nil ||
			!waiting.GetSummary().GetTrafficResetPending() || waiting.GetSummary().GetNextTrafficResetAt() != 0 {
			t.Fatalf("到点尚待核实时不能展示已刷新 %v", waiting.GetSummary())
		}
		mallRow := subscriptionRows(operator, db).Where("source = ? AND request_id = ?", subscriptionCommerce, "68")
		for _, state := range []int16{subscriptionUncertain, subscriptionRejected} {
			checkErr(t, mallRow.Session(&gorm.Session{}).Update("status", state).Error)
			changed, err := first.ListMySubscriptions(owner, &v1.ListMySubscriptionsRequest{Size: 1})
			checkErr(t, err)
			if changed.GetSummary().GetPurchasedUntil() != current.GetExpiresAt() {
				t.Fatalf("待核实或失败周期抬高了已购期限 %v", changed.GetSummary())
			}
		}
		checkErr(t, mallRow.Update("status", subscriptionQueued).Error)
		hk.mu.Lock()
		hk.users["shared"]["used_traffic"] = int64(90)
		hk.users["shared"]["lifetime_used_traffic"] = int64(90)
		hk.mu.Unlock()
		hk.loseChange.Store(true)
		dueNow()
		dueNow()
		mine, err := restarted.ListMySubscriptions(owner, &v1.ListMySubscriptionsRequest{})
		checkErr(t, err)
		if summary := mine.GetSummary(); summary.GetCurrentPeriod().GetId() != firstRenewal.GetId() ||
			summary.GetCurrentPeriod().GetUsedBytes() != 0 || summary.GetTrafficResetPending() ||
			summary.GetNextTrafficResetAt() != current.GetStartsAt() {
			t.Fatalf("生效后的摘要未从旧周期切换 %v", summary)
		}
		for _, row := range mine.GetRecords() {
			if row.GetId() == firstRenewal.GetId() && row.GetState() == "active" &&
				row.GetUsageState() == "available" && row.GetUsedBytes() == 0 &&
				hk.changes.Load() == before+1 && hk.creates.Load() == createsBefore {
				return
			}
		}
		t.Fatal("到期后应切换到已排期的新周期，回查超时后保留旧账户且只写一次绝对配额")
	})
	t.Run("认领手动开户与套餐开通共用名额", func(t *testing.T) {
		const userID = 31
		first.SetRuntimeSettings(stubOperatorSettingReader{fn: func(_ context.Context, _ settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
			return settings.BoolResult{Value: true}, nil
		}})
		defer first.SetRuntimeSettings(defaultOperatorGrantReader{})
		claim := &v1.BindAccountRequest{Username: "shared", TenantId: "shop", OwnerUserId: userID, PanelId: &sgRow.Id}
		preview, err := first.PreviewAccount(platform, claim)
		checkErr(t, err)
		claim.PreviewVersion = preview.GetVersion()
		zero := int64(0)
		create := &v1.AccountChangeRequest{Action: "create", RequestId: "concurrent-manual-create", OwnerUserId: userID, QuotaBytes: &zero, ExpiresAt: &zero}
		grant := &v1.GrantSubscriptionRequest{RequestId: "concurrent-subscription-grant", OwnerUserId: userID, VersionId: version, PanelId: hkRow.Id}
		writes := []func() error{
			func() error { _, err := first.BindAccount(platform, claim); return err },
			func() error { _, err := first.SubmitAccountChange(operator, create); return err },
			func() error { _, err := restarted.GrantSubscription(operator, grant); return err },
		}
		before := hk.creates.Load() + sg.creates.Load()
		start, result := make(chan struct{}), make(chan error, len(writes))
		for _, write := range writes {
			go func() {
				<-start
				result <- write()
			}()
		}
		close(start)
		for range writes {
			err := <-result
			switch status.Code(err) {
			case codes.OK, codes.AlreadyExists, codes.FailedPrecondition:
			default:
				t.Fatal(err)
			}
		}
		dueNow()
		dueNow()
		list, err := first.ListAccounts(operator, &v1.ListAccountsRequest{Current: 1, Size: 20})
		checkErr(t, err)
		var owned int
		for _, account := range list.GetRecords() {
			if account.GetOwnerUserId() == userID {
				owned++
			}
		}
		if owned != 1 || hk.creates.Load()+sg.creates.Load()-before > 1 {
			t.Fatalf("并发入口重复绑定或开户，归属数 %d", owned)
		}
	})
	_, err = client.GetFulfillment(call("other"), query)
	expectStatus(t, err, codes.NotFound)
	_, err = client.GetFulfillment(call("SHOP"), query)
	expectStatus(t, err, codes.NotFound)
	_, err = client.GetFulfillment(shop, &fulfillmentv1.GetFulfillmentRequest{FulfillmentId: "64", BuyerId: "22"})
	expectStatus(t, err, codes.NotFound)
	purchase.Quantity = 2
	_, err = client.SubmitFulfillment(shop, purchase)
	expectStatus(t, err, codes.AlreadyExists)
	purchase.Quantity = 1
	bind(sgRow.Id, true, nil)
	expiring := &fulfillmentv1.PreviewPurchaseRequest{BuyerId: "23", VersionId: get.VersionId, Quantity: 1}
	renewing, err := client.PreviewPurchase(shop, expiring)
	checkErr(t, err)
	if renewing.GetTerms().GetAction() != "renew" {
		t.Fatalf("到期前必须按续期报价 %v", renewing)
	}
	checkErr(t, db.Exec("UPDATE blade_vpn_subscription SET expires_at = ? WHERE tenant_id = ? AND source = ? AND request_id = ?",
		time.Now().Unix()-1, "shop", subscriptionCommerce, purchase.GetFulfillmentId()).Error)
	expired, err := client.PreviewPurchase(shop, expiring)
	checkErr(t, err)
	if expired.GetTerms().GetAction() != "activate" || expired.GetCommittedUntil() != 0 {
		t.Fatalf("过期后应重新开通 %v", expired)
	}
	stale := submit("69", "23")
	stale.PurchaseTerms = renewing.GetTerms()
	staleResult, err := client.SubmitFulfillment(shop, stale)
	checkErr(t, err)
	if staleResult.GetFailureCode() != "purchase_terms_changed" {
		t.Fatalf("旧续期报价不得转成开通 %v", staleResult)
	}
	next, err := client.SubmitFulfillment(shop, submit("65", "23"))
	checkErr(t, err)
	if next.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING {
		t.Fatalf("历史订阅到期后应释放名额 %v", next)
	}
	beforeCreates := hk.creates.Load() + sg.creates.Load()
	dueNow()
	dueNow()
	refreshed, err := client.GetFulfillment(shop, &fulfillmentv1.GetFulfillmentRequest{FulfillmentId: "65", BuyerId: "23"})
	checkErr(t, err)
	if refreshed.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED ||
		refreshed.GetResourceId() == delivered.GetResourceId() || hk.creates.Load()+sg.creates.Load() != beforeCreates {
		t.Error("到期再购应交付新的订阅周期并保留原面板账户")
	}
	boundID, err := strconv.ParseInt(delivered.GetResourceId(), 10, 64)
	checkErr(t, err)
	bound, err := first.GetAccount(operator, &v1.AccountIDRequest{Id: boundID})
	checkErr(t, err)
	if bound.GetPanelId() != sgRow.Id || fmt.Sprint(bound.GetSubscription().GetId()) != refreshed.GetResourceId() {
		t.Fatal("商城到期再购应保留原账户和面板，即使套餐默认面板已改变")
	}
	t.Run("商城同套餐接续并锁内复核旧报价", func(t *testing.T) {
		var before, after int64
		checkErr(t, subscriptionRows(operator, db).Count(&before).Error)
		writes := hk.changes.Load()
		previewRequest := proto.Clone(previewRequest).(*fulfillmentv1.PreviewPurchaseRequest)
		previewRequest.BuyerId = "26"
		previewRequest.VersionId = strconv.FormatInt(plan.GetPublished().GetId(), 10)
		var owned accountBinding
		checkErr(t, ownerAccounts(operator, db, 26).Take(&owned).Error)
		hk.mu.Lock()
		hk.users[owned.Username]["status"] = "limited"
		hk.users[owned.Username]["used_traffic"] = activeRetry.GetQuotaBytes()
		hk.users[owned.Username]["lifetime_used_traffic"] = activeRetry.GetQuotaBytes()
		hk.mu.Unlock()
		firstQuote, err := client.PreviewPurchase(shop, previewRequest)
		checkErr(t, err)
		secondQuote, err := client.PreviewPurchase(shop, previewRequest)
		checkErr(t, err)
		checkErr(t, subscriptionRows(operator, db).Count(&after).Error)
		period := firstQuote.GetTerms().GetPeriod()
		if !proto.Equal(firstQuote, secondQuote) || before != after || writes != hk.changes.Load() ||
			firstQuote.GetTerms().GetAction() != "renew" || period.GetStartsAt() != activeRetry.GetExpiresAt() ||
			period.GetExpiresAt()-period.GetStartsAt() != 60*86400 || firstQuote.GetQuotaBytes() != 9000 {
			t.Fatalf("同套餐新版本的续期预览错误 %v", firstQuote)
		}
		type response struct {
			req *fulfillmentv1.SubmitFulfillmentRequest
			out *fulfillmentv1.FulfillmentResult
			err error
		}
		results := make(chan response, 2)
		for _, id := range []string{"81", "82"} {
			req := submit(id, "26")
			req.VersionId, req.PurchaseTerms = previewRequest.VersionId, firstQuote.GetTerms()
			go func() {
				out, err := client.SubmitFulfillment(shop, req)
				results <- response{req, out, err}
			}()
		}
		var accepted *fulfillmentv1.SubmitFulfillmentRequest
		rejected := 0
		for range 2 {
			result := <-results
			checkErr(t, result.err)
			if proto.Equal(result.out.GetReservation(), period) {
				accepted = result.req
			} else if result.out.GetFailureCode() == "purchase_terms_changed" {
				rejected++
			}
		}
		if accepted == nil || rejected != 1 || writes != hk.changes.Load() {
			t.Fatal("同一旧报价应只新增一个续期且不提前修改面板")
		}
		replay, err := client.SubmitFulfillment(shop, accepted)
		checkErr(t, err)
		if !proto.Equal(replay.GetReservation(), period) {
			t.Fatalf("同一履约 ID 未回放原预约 %v", replay)
		}
		next, err := client.PreviewPurchase(shop, previewRequest)
		checkErr(t, err)
		if next.GetTerms().GetPeriod().GetStartsAt() != period.GetExpiresAt() {
			t.Fatalf("新续期未接续已预约周期 %v", next)
		}
		other := bindingTestPlan(t, operator, first, "renewal-other-plan", "")
		_, err = first.SetPanelPlanBinding(platform, &v1.SetPanelPlanBindingRequest{
			PanelId: hkRow.Id, PlanId: other.Id, TenantId: "shop", Enabled: true,
		})
		checkErr(t, err)
		otherRequest := &fulfillmentv1.PreviewPurchaseRequest{BuyerId: "26", VersionId: strconv.FormatInt(other.GetPublished().GetId(), 10), Quantity: 1}
		blocked, err := client.PreviewPurchase(shop, otherRequest)
		checkErr(t, err)
		if blocked.GetReason() != "plan_conflict" || blocked.GetCommittedUntil() != period.GetExpiresAt() {
			t.Fatalf("异套餐预览未返回完整限制期限 %v", blocked)
		}
		missing, err := client.PreviewPurchase(shop, &fulfillmentv1.PreviewPurchaseRequest{BuyerId: "26", VersionId: "1", Quantity: 1})
		checkErr(t, err)
		if missing.GetTerms() != nil || missing.GetReason() != "version_not_found" {
			t.Fatalf("无效版本不能产生可结算预览 %v", missing)
		}
		legacy, err := first.GrantSubscription(operator, &v1.GrantSubscriptionRequest{
			RequestId: "legacy-cross-plan-renewal", OwnerUserId: 26, VersionId: other.GetPublished().GetId(), PanelId: hkRow.Id,
		})
		checkErr(t, err)
		mixed, err := client.PreviewPurchase(shop, previewRequest)
		checkErr(t, err)
		if legacy.GetState() != "scheduled" || mixed.GetReason() != "plan_change_scheduled" || mixed.GetCommittedUntil() != legacy.GetExpiresAt() {
			t.Fatalf("存量异套餐预约应保留并阻止新购买 %v %v", legacy, mixed)
		}
	})
	_, err = first.RetirePlan(operator, &v1.PlanRevisionRequest{Id: plan.Id, Revision: plan.Revision})
	checkErr(t, err)
	result, err = client.SubmitFulfillment(shop, purchase)
	checkErr(t, err)
	if result.GetResourceId() != delivered.GetResourceId() {
		t.Fatal("停售后回放丢失原资源")
	}
	_, err = client.GetEntitlementVersion(shop, get)
	expectStatus(t, err, codes.FailedPrecondition)

	mine, err := first.ListMySubscriptions(owner, &v1.ListMySubscriptionsRequest{})
	checkErr(t, err)
	if mine.GetTotal() != 2 || mine.GetRecords()[0].GetState() != "not_delivered" {
		t.Fatalf("本人订阅和失败进度异常 %v", mine)
	}
	active := mine.GetRecords()[1]
	if active.GetState() != "active" || active.GetUsageState() != "available" ||
		active.GetExpiresAt()-active.GetStartsAt() != int64(active.GetDurationDays())*86400 ||
		strings.Contains(protojson.Format(mine), "fixture-native-link") {
		t.Fatalf("本人订阅的期限、用量或隐私异常 %v", active)
	}
	linkReq := &v1.SubscriptionIDRequest{Id: original.GetId()}
	first.SetRuntimeSettings(stubOperatorSettingReader{fn: func(_ context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
		if def.Key != v1.KeySelfLinkEnabled || mode != settings.ReadAuthoritative {
			return settings.BoolResult{}, fmt.Errorf("非预期的链接配置读取")
		}
		return settings.BoolResult{Value: false}, nil
	}})
	_, err = first.GetMySubscriptionLink(owner, linkReq)
	expectStatus(t, err, codes.FailedPrecondition)
	if code, _, _ := xerr.ParseGrpcBizError(status.Convert(err).Message()); code != xerr.VPNSubscriptionLinkDisabled {
		t.Fatalf("链接停用业务码错误: %v", err)
	}
	_, err = first.ListMySubscriptions(owner, &v1.ListMySubscriptionsRequest{})
	checkErr(t, err)
	first.SetRuntimeSettings(defaultOperatorGrantReader{})
	link, err := first.GetMySubscriptionLink(owner, linkReq)
	checkErr(t, err)
	if link.GetUrl() != hk.URL+"/sub/fixture-native-link" {
		t.Fatal("未取得实际面板原生链接")
	}
	for _, denied := range []context.Context{fixtureIdentity(t, "other", 22), fixtureIdentity(t, "shop", 23)} {
		_, err = first.GetMySubscriptionLink(denied, linkReq)
		expectStatus(t, err, codes.NotFound)
	}
	_, err = first.GetMySubscriptionLink(fixtureIdentity(t, "shop", 88), linkReq)
	expectStatus(t, err, codes.PermissionDenied)
	account, err := first.GetAccount(operator, &v1.AccountIDRequest{Id: original.GetId()})
	checkErr(t, err)
	if account.GetSubscription().GetVersionId() != version || account.GetSubscription().GetDurationDays() == 60 || account.GetPanelId() != hkRow.Id {
		t.Fatalf("面板账户套餐关联异常 %v", account)
	}
	var keep subscription
	checkErr(t, subscriptionRows(operator, db).Where("id = ?", snowflake.ID(original.GetId())).Take(&keep).Error)
	if keep.LeaseToken != 0 || keep.NextAttempt != nil || keep.Status != subscriptionDelivered {
		t.Fatal("终态仍可被领取")
	}

}

func exerciseVPNFulfillmentContract(t *testing.T, db *gorm.DB) {
	t.Helper()
	operator := fixtureIdentity(t, "shop", 7)
	platform := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	access := inventoryAccess(func(ctx context.Context, _ *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		return &systemv1.ResolveBusinessAccessResponse{Allowed: true, UserId: jwt.FromClaims(ctx).UserID, AllData: true}, nil
	})
	original := newRoutingPanel(t, "contract-original", "vless")
	replacement := newRoutingPanel(t, "contract-replacement", "trojan")
	dir := t.TempDir()
	caPath, keyPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "keys.json")
	checkErr(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: original.Certificate().Raw}), 0600))
	checkErr(t, os.WriteFile(keyPath, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(make([]byte, 32)))), 0600))
	cfg := config.PanelStoreConfig{KeyFile: keyPath, CAFile: caPath, AllowedOrigins: []string{original.URL, replacement.URL}, Timeout: time.Second}
	newVPN := func(t *testing.T) *Server {
		t.Helper()
		s := New(access, nil, db)
		checkErr(t, s.EnablePanelStore(cfg, true))
		s.EnableAccountManagement(nil, "")
		s.EnableSubscriptions()
		s.SetRuntimeSettings(defaultOperatorGrantReader{})
		t.Cleanup(s.ClosePanelStore)
		return s
	}
	admin := newVPN(t)
	plan := bindingTestPlan(t, operator, admin, "contract", "")
	draft, err := admin.SavePlanDraft(operator, &v1.SavePlanDraftRequest{
		Plan:  &v1.PlanRevisionRequest{Id: plan.Id, Revision: plan.Revision},
		Terms: &v1.PlanTerms{Name: "第二个权益版本", DurationDays: 60, QuotaBytes: 9000},
	})
	checkErr(t, err)
	plan, err = publishLegacyPlanFixture(admin, operator, &v1.PlanRevisionRequest{Id: draft.Id, Revision: draft.Revision})
	checkErr(t, err)
	version := strconv.FormatInt(plan.GetPublished().GetId(), 10)
	savePanel := func(key, origin, username, protocol string) int64 {
		row, err := admin.SavePanel(platform, &v1.SavePanelRequest{Key: key, Name: key, Origin: origin, Enabled: true,
			Username: username, Password: username + "-secret", CreateProtocol: protocol})
		checkErr(t, err)
		return row.GetId()
	}
	originalID := savePanel("original", original.URL, "contract-original", "vless")
	replacementID := savePanel("replacement", replacement.URL, "contract-replacement", "trojan")
	bind := func(t *testing.T, panel int64, enabled, preferred bool) {
		t.Helper()
		request := &v1.SetPanelPlanBindingRequest{PanelId: panel, PlanId: plan.Id, TenantId: "shop", Enabled: enabled}
		if preferred {
			request.DefaultForNew = &preferred
		}
		_, err := admin.SetPanelPlanBinding(platform, request)
		checkErr(t, err)
	}
	bind(t, originalID, true, true)
	bind(t, replacementID, true, false)

	var worker *Server
	contracttest.Run(t, contracttest.Fixture{
		Start: func(t *testing.T) fulfillmentv1.FulfillmentServiceServer {
			worker = newVPN(t)
			return NewFulfillment(worker, subscriptionBuyerLookup{}, []string{"shop", "other"})
		},
		Tenant: "shop", OtherTenant: "other", OtherBuyer: "22",
		Purchase: &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "41", OrderId: "42", BuyerId: "23", VersionId: version, Quantity: 1},
		Rejected: &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "51", OrderId: "52", BuyerId: "99", VersionId: version, Quantity: 1},
		MakeUncertain: func(t *testing.T) {
			bind(t, replacementID, true, true)
			bind(t, originalID, false, false)
			original.loseCreate.Store(true)
			worker.processDueSubscriptions(t.Context())
		},
		ConfirmDelivery: func(t *testing.T) {
			for range 2 {
				makeSubscriptionsDue(t, db)
				worker.processDueSubscriptions(t.Context())
			}
			if replacement.creates.Load() != 0 || original.creates.Load() != 1 {
				t.Fatal("重启后应沿原面板核实一次业务效果")
			}
		},
		StopNewEntitlements: func(t *testing.T) {
			_, err := admin.RetirePlan(operator, &v1.PlanRevisionRequest{Id: plan.Id, Revision: plan.Revision})
			checkErr(t, err)
		},
		Effects: func() int { return int(original.creates.Load() + replacement.creates.Load()) },
	})
}

func makeSubscriptionsDue(t *testing.T, db *gorm.DB) {
	t.Helper()
	checkErr(t, db.Exec("UPDATE blade_vpn_subscription SET next_attempt = ? WHERE next_attempt IS NOT NULL", time.Now().UTC().Add(-time.Second)).Error)
}
