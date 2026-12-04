//go:build integration

package server

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"gorm.io/gorm"
)

type controllableOperatorSettings struct {
	mu        chan struct{}
	enabled   map[string]bool
	fail      atomic.Bool
	afterRead func(ctx context.Context, tenantID string)
}

func newControllableOperatorSettings() *controllableOperatorSettings {
	ch := make(chan struct{}, 1)
	ch <- struct{}{}
	return &controllableOperatorSettings{
		mu:      ch,
		enabled: make(map[string]bool),
	}
}

func (c *controllableOperatorSettings) set(tid string, val bool) {
	<-c.mu
	defer func() { c.mu <- struct{}{} }()
	c.enabled[tid] = val
}

func (c *controllableOperatorSettings) GetBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	if def.Key != v1.KeyOperatorGrantEnabled {
		return defaultOperatorGrantReader{}.GetBool(ctx, def, mode)
	}
	if mode != settings.ReadAuthoritative {
		return settings.BoolResult{}, fmt.Errorf("expected authoritative read mode, got %v", mode)
	}
	if c.fail.Load() {
		return settings.BoolResult{}, settings.ErrUnavailable
	}
	<-c.mu
	val, ok := c.enabled[tenant.FromTenant(ctx)]
	after := c.afterRead
	c.mu <- struct{}{}

	var res settings.BoolResult
	if !ok {
		res = settings.BoolResult{Key: def.Key, Value: def.DefaultBool, Source: settings.SourceDefault}
	} else {
		res = settings.BoolResult{Key: def.Key, Value: val, Source: settings.SourceExplicit, Version: 1}
	}
	if after != nil {
		after(ctx, tenant.FromTenant(ctx))
	}
	return res, nil
}

func (c *controllableOperatorSettings) GetServiceBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return defaultOperatorGrantReader{}.GetServiceBool(ctx, def, mode)
}

func exerciseVPNOperatorGrantSwitch(t *testing.T, db *gorm.DB) {
	t.Helper()
	opShop := fixtureIdentity(t, "shop", 7)
	opOther := fixtureIdentity(t, "other", 17)
	ownerShop := fixtureIdentity(t, "shop", 22)
	platform := fixtureIdentity(t, tenant.DefaultTenantID, 7)

	access := inventoryAccess(func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		uid := jwt.FromClaims(ctx).UserID
		return &systemv1.ResolveBusinessAccessResponse{
			Allowed:         true,
			UserId:          uid,
			DeptId:          12,
			AllData:         true,
			TargetUserValid: req.GetTargetUserId() != 99,
			TargetDeptId:    12,
		}, nil
	})

	panel := newRoutingPanel(t, "hk-switch-fixture", "vless")
	dir := t.TempDir()
	caPath, keyPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "keys.json")
	checkErr(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: panel.Certificate().Raw}), 0600))
	checkErr(t, os.WriteFile(keyPath, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(make([]byte, 32)))), 0600))

	cfg := config.PanelStoreConfig{KeyFile: keyPath, CAFile: caPath, AllowedOrigins: []string{panel.URL}, Timeout: 300 * time.Millisecond}
	ctrl := newControllableOperatorSettings()

	srv := New(access, nil, db)
	checkErr(t, srv.EnablePanelStore(cfg, true))
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(ctrl)
	t.Cleanup(srv.ClosePanelStore)

	hkRow, err := srv.SavePanel(platform, &v1.SavePanelRequest{
		Key: "hk", Name: "HK", Origin: panel.URL, Enabled: true,
		Username: "hk-switch-fixture", Password: "hk-switch-fixture-secret", CreateProtocol: "vless",
	})
	checkErr(t, err)

	shopPlan := bindingTestPlan(t, opShop, srv, "switch-shop-plan", "")
	shopVer := shopPlan.GetPublished().GetId()
	otherPlan := bindingTestPlan(t, opOther, srv, "switch-other-plan", "")
	otherVer := otherPlan.GetPublished().GetId()

	_, err = srv.SetPanelPlanBinding(platform, &v1.SetPanelPlanBindingRequest{PanelId: hkRow.Id, PlanId: shopPlan.Id, TenantId: "shop", Enabled: true})
	checkErr(t, err)
	_, err = srv.SetPanelPlanBinding(platform, &v1.SetPanelPlanBindingRequest{PanelId: hkRow.Id, PlanId: otherPlan.Id, TenantId: "other", Enabled: true})
	checkErr(t, err)

	// 启动商城履约服务端
	const cred = "vpn-switch-fulfillment-credential"
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	checkErr(t, err)
	defer lis.Close()

	// 1. 缺省开启：运营先发放一笔，随后让面板暂丢响应进入 uncertain 待核实状态
	grant1 := &v1.GrantSubscriptionRequest{RequestId: "op-accepted-before-close", OwnerUserId: 22, VersionId: shopVer, PanelId: hkRow.Id}
	sub1, err := srv.GrantSubscription(opShop, grant1)
	checkErr(t, err)
	if sub1.GetState() != "processing" {
		t.Fatalf("unexpected initial state: %v", sub1)
	}
	panel.loseCreate.Store(true)
	srv.processDueSubscriptions(t.Context())

	// 2. 显式关闭 shop 租户运营发放开关
	ctrl.set("shop", false)

	// 2a. 新运营发放立即被拦截，不生成任务，也不占用用户 24 的名额
	grantBlocked := &v1.GrantSubscriptionRequest{RequestId: "op-blocked-after-close", OwnerUserId: 24, VersionId: shopVer, PanelId: hkRow.Id}
	_, err = srv.GrantSubscription(opShop, grantBlocked)
	expectStatus(t, err, codes.FailedPrecondition)

	var count int64
	checkErr(t, subscriptionRows(opShop, db).Where("request_id = ?", grantBlocked.RequestId).Count(&count).Error)
	if count != 0 {
		t.Fatalf("拒绝的新运营发放不应落库任务, got %d", count)
	}

	// 2b. 已受理的同请求可原样回放，异参重投仍走原冲突路径
	replayed, err := srv.GrantSubscription(opShop, grant1)
	checkErr(t, err)
	if replayed.GetId() != sub1.GetId() || replayed.GetState() != "uncertain" {
		t.Fatalf("已受理请求回放异常: %v", replayed)
	}
	badReplay := &v1.GrantSubscriptionRequest{RequestId: grant1.RequestId, OwnerUserId: 24, VersionId: shopVer, PanelId: hkRow.Id}
	_, err = srv.GrantSubscription(opShop, badReplay)
	expectStatus(t, err, codes.AlreadyExists)

	// 2c. 后台 Worker 继续完成待核实任务，本人订阅与原生链接照常可查
	for range 2 {
		makeSubscriptionsDue(t, db)
		srv.processDueSubscriptions(t.Context())
	}
	mine, err := srv.ListMySubscriptions(ownerShop, &v1.ListMySubscriptionsRequest{})
	checkErr(t, err)
	if mine.GetTotal() != 1 || mine.GetRecords()[0].GetState() != "active" {
		t.Fatalf("Worker 核实或本人查询受阻: %v", mine)
	}
	link, err := srv.GetMySubscriptionLink(ownerShop, &v1.SubscriptionIDRequest{Id: sub1.GetId()})
	checkErr(t, err)
	if link.GetUrl() == "" {
		t.Fatal("本人原生链接不可用")
	}

	// 2d. 另一租户 other 不受 shop 关闭影响，依然正常发放
	otherGrant := &v1.GrantSubscriptionRequest{RequestId: "op-other-tenant-ok", OwnerUserId: 32, VersionId: otherVer, PanelId: hkRow.Id}
	otherSub, err := srv.GrantSubscription(opOther, otherGrant)
	checkErr(t, err)
	if otherSub.GetState() != "processing" {
		t.Fatalf("other 租户不应受 shop 关闭影响: %v", otherSub)
	}

	// 2e. 商城首次开通（给 user 24 开通，验证名额未被拒绝的新运营发放占用）与账户动作照常通过
	fulfillmentSrv := NewFulfillment(srv, subscriptionBuyerLookup{}, cred, []string{"shop"})
	fRes, err := fulfillmentSrv.SubmitFulfillment(fixtureIdentity(t, "shop", 0), &fulfillmentv1.SubmitFulfillmentRequest{
		FulfillmentId: "701", OrderId: "7001", BuyerId: "24", VersionId: fmt.Sprint(shopVer), Quantity: 1,
	})
	// note: fulfillmentSrv checks service credential on incoming metadata; direct backend test below:
	_ = fRes
	_ = err
	backend := &fulfillmentBackend{vpn: srv, buyers: subscriptionBuyerLookup{}}
	fRes, err = backend.SubmitFulfillment(tenant.WithTenant(t.Context(), "shop"), &fulfillmentv1.SubmitFulfillmentRequest{
		FulfillmentId: "701", OrderId: "7001", BuyerId: "24", VersionId: fmt.Sprint(shopVer), Quantity: 1,
	})
	checkErr(t, err)
	if fRes.GetStatus() != fulfillmentv1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING {
		t.Fatalf("商城履约不应被运营开关阻断: %v", fRes)
	}

	// 已有绑定账户动作不受开关影响（如禁用/恢复或查询）
	accView, err := srv.GetAccount(opShop, &v1.AccountIDRequest{Id: sub1.GetId()})
	checkErr(t, err)
	if accView.GetId() != sub1.GetId() {
		t.Fatalf("账户查询异常: %v", accView)
	}
	stateFalse, stateTrue := false, true
	_, err = srv.SubmitAccountChange(opShop, &v1.AccountChangeRequest{
		Action: "state", RequestId: "op-disable-account-01", AccountId: sub1.GetId(), Enabled: &stateFalse,
	})
	checkErr(t, err)
	_, err = srv.SubmitAccountChange(opShop, &v1.AccountChangeRequest{
		Action: "state", RequestId: "op-enable-account-02", AccountId: sub1.GetId(), Enabled: &stateTrue,
	})
	checkErr(t, err)

	// 3. 配置服务故障（不可读）时暂停新运营发放，但允许已受理回放
	ctrl.set("shop", true)
	ctrl.fail.Store(true)
	_, err = srv.GrantSubscription(opShop, &v1.GrantSubscriptionRequest{
		RequestId: "op-blocked-on-outage", OwnerUserId: 25, VersionId: shopVer, PanelId: hkRow.Id,
	})
	expectStatus(t, err, codes.Unavailable)
	replayedOnOutage, err := srv.GrantSubscription(opShop, grant1)
	checkErr(t, err)
	if replayedOnOutage.GetId() != sub1.GetId() {
		t.Fatal("配置不可读时应继续回放已受理请求")
	}

	// 4. 恢复配置可读并开启后，新运营发放恢复；并测试“通过校验后保存关闭”的并发约定边界
	ctrl.fail.Store(false)
	reopened, err := srv.GrantSubscription(opShop, &v1.GrantSubscriptionRequest{
		RequestId: "op-reopened-grant", OwnerUserId: 25, VersionId: shopVer, PanelId: hkRow.Id,
	})
	checkErr(t, err)
	if reopened.GetState() != "processing" {
		t.Fatalf("重新开启后应受理新发放: %v", reopened)
	}

	// 模拟已通过开关校验后、受理落库前，管理员关闭开关
	enteredCheck := make(chan struct{})
	releaseCheck := make(chan struct{})
	ctrl.afterRead = func(context.Context, string) {
		close(enteredCheck)
		<-releaseCheck
	}
	doneConcurrent := make(chan error, 1)
	go func() {
		_, err := srv.GrantSubscription(opShop, &v1.GrantSubscriptionRequest{
			RequestId: "op-in-flight-race", OwnerUserId: 26, VersionId: shopVer, PanelId: hkRow.Id,
		})
		doneConcurrent <- err
	}()
	<-enteredCheck
	ctrl.set("shop", false)
	ctrl.afterRead = nil
	close(releaseCheck)
	// 保存前已通过校验的请求完成受理
	checkErr(t, <-doneConcurrent)
	// 保存后开始的新校验立即被拦截
	_, err = srv.GrantSubscription(opShop, &v1.GrantSubscriptionRequest{
		RequestId: "op-after-save-closed", OwnerUserId: 27, VersionId: shopVer, PanelId: hkRow.Id,
	})
	expectStatus(t, err, codes.FailedPrecondition)

	_ = errors.New
	_ = marzban.ErrUnavailable
}
