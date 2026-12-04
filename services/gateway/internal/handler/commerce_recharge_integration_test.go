//go:build integration

// Package handler 验证 Gateway、Commerce、PostgreSQL 和模拟渠道之间的充值闭环。
package handler

import (
	"context"
	"encoding/json"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/commerce/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// ResolveBusinessAccess 为跨服务测试提供固定 actor 及实时动作范围。
func (i *commerceIdentity) ResolveBusinessAccess(ctx context.Context, req *sv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*sv1.ResolveBusinessAccessResponse, error) {
	claim := jwt.FromClaims(ctx)
	if claim == nil || claim.TenantID != "shop" || i.action != req.Permission {
		return nil, status.Error(codes.PermissionDenied, "权限不足")
	}
	return &sv1.ResolveBusinessAccessResponse{Allowed: true, UserId: claim.UserID, DeptId: 8, AllData: true}, nil
}

// TestPostgreSQLRechargeHTTPFlow 通过实际 Gateway 和 Commerce RPC 验证充值、到账及原路退款。
func TestPostgreSQLRechargeHTTPFlow(t *testing.T) {
	raw := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if raw == "" {
		t.Skip("需要可创建隔离数据库的 BLADE_TEST_POSTGRES_DSN")
	}
	dsn, err := url.Parse(raw)
	require.NoError(t, err)
	open := func() *gorm.DB {
		db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn.String(), LogLevel: "silent"})
		require.NoError(t, err)
		pool, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, pool.Close()) })
		return db
	}
	root := open()
	name := "blade_recharge_http_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	require.NoError(t, root.Exec("CREATE DATABASE "+name+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() { require.NoError(t, root.Exec("DROP DATABASE "+name).Error) })
	dsn.Path, dsn.RawPath = "/"+name, ""
	db := open()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	_, err = migration.NewRunner(db, os.DirFS(dir)).Up(t.Context())
	require.NoError(t, err)
	gateway, svc, _, identity := commerceHTTP(t)
	server := rpc.NewServer(grpc.ChainUnaryInterceptor(testkit.RechargeFixtureIdentity()))
	pkg := testkit.RegisterRechargeFixture(t, db, server, identity)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	conn, err := rpc.Dial(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	svc.CommerceClient = v1.NewCommerceServiceClient(conn)
	svc.CommercePaymentClient = v1.NewCommercePaymentServiceClient(conn)

	identity.action = v1.PermissionMyRecharge
	body, err := json.Marshal(&v1.CheckoutRechargeRequest{PackageId: pkg.Id, PackageRevision: pkg.Revision,
		Method: "WECHAT", Terminal: "DESKTOP", RequestId: "http-recharge-0001"})
	require.NoError(t, err)
	w := commerceDo(gateway, "POST", commerceMyRechargePath+"/checkout", string(body), "buyer", "")
	var result struct {
		Code int                 `json:"code"`
		Data v1.RechargeCheckout `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.Equal(t, 200, result.Code, w.Body.String())
	id := result.Data.GetOrder().GetId()
	require.NotEmpty(t, id)
	require.Equal(t, "QR", result.Data.GetInstruction().GetKind())
	require.NoError(t, db.Exec("UPDATE blade_commerce_payment_order SET next_check_at = ? WHERE tenant_id = 'shop' AND recharge_id = ?", time.Now().UTC().Add(-time.Second), id).Error)
	detail := commerceMyRechargePath + "/detail?id=" + id
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := commerceDo(gateway, "GET", detail, "", "buyer", "")
		require.Contains(c, w.Body.String(), `"credit_state":"CREDITED"`)
		require.NotContains(c, w.Body.String(), `"instruction"`)
	}, 15*time.Second, time.Second)
	identity.action = v1.PermissionMyAssets
	w = commerceDo(gateway, "GET", "/blade-commerce/me/entries?source_type=RECHARGE", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"source_id":"`+id+`"`)

	// 商户默认关闭退款时，直接发起原路退款应返回 48222；开启商户退款开关后原路退款成功。
	identity.action = v1.PermissionRechargeView
	w = commerceDo(gateway, "GET", commercePaymentPath+"/recharge/detail?id="+id, "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"merchant_allow_refund":false`)
	require.Contains(t, w.Body.String(), `"merchant_allow_user_refund":false`)
	require.Contains(t, w.Body.String(), `"refund_block_reason":"MERCHANT_DISABLED"`)

	identity.action = v1.PermissionRechargeRefund
	w = commerceDo(gateway, "POST", commercePaymentPath+"/recharge/refund",
		`{"recharge_id":"`+id+`","request_id":"http-refund-000001","reason":"隔离环境原路退款"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":48222`)

	var merchantRow struct {
		ID          int64  `gorm:"column:id"`
		Channel     string `gorm:"column:channel"`
		MerchantRef string `gorm:"column:merchant_ref"`
		AppRef      string `gorm:"column:app_ref"`
		Name        string `gorm:"column:name"`
		Status      int16  `gorm:"column:status"`
		Revision    int64  `gorm:"column:revision"`
		GatewayURL  string `gorm:"column:gateway_url"`
		NotifyURL   string `gorm:"column:notify_url"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Where("tenant_id = 'shop' AND is_deleted = 0").Take(&merchantRow).Error)

	identity.action = v1.PermissionPaymentSettingsEdit
	enablePayload, err := json.Marshal(map[string]any{
		"id":                strconv.FormatInt(merchantRow.ID, 10),
		"channel":           merchantRow.Channel,
		"merchant_ref":      merchantRow.MerchantRef,
		"app_ref":           merchantRow.AppRef,
		"name":              merchantRow.Name,
		"enabled":           merchantRow.Status == 1,
		"revision":          strconv.FormatInt(merchantRow.Revision, 10),
		"gateway_url":       merchantRow.GatewayURL,
		"notify_url":        merchantRow.NotifyURL,
		"allow_refund":      true,
		"allow_user_refund": true,
	})
	require.NoError(t, err)
	w = commerceDo(gateway, "POST", commercePaymentPath+"/merchant/submit", string(enablePayload), "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"allow_refund":true`)
	require.Contains(t, w.Body.String(), `"allow_user_refund":true`)

	identity.action = v1.PermissionRechargeRefund
	w = commerceDo(gateway, "POST", commercePaymentPath+"/recharge/refund",
		`{"recharge_id":"`+id+`","request_id":"http-refund-000001","reason":"隔离环境原路退款"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"held_points":"800"`)
	identity.action = v1.PermissionRechargeView
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := commerceDo(gateway, "GET", commercePaymentPath+"/recharge/detail?id="+id, "", "buyer", "")
		require.Contains(c, w.Body.String(), `"refund_state":"SUCCEEDED"`)
		require.Contains(c, w.Body.String(), `"credit_state":"CREDITED"`)
	}, 15*time.Second, time.Second)
	identity.action = v1.PermissionMyAssets
	w = commerceDo(gateway, "GET", "/blade-commerce/me/assets", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"available":"0"`)

	// Payment UX v2：通过真实 Gateway HTTP 完成自定义规则保存、选项拉取与自定义金额下单。
	identity.action = v1.PermissionPaymentSettingsEdit
	w = commerceDo(gateway, "POST", commercePaymentPath+"/custom-policy/submit",
		`{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000","5000"],"revision":"0"}`, "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"revision":"1"`)

	identity.action = v1.PermissionMyRecharge
	w = commerceDo(gateway, "GET", commerceMyRechargePath+"/options?terminal=DESKTOP", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"custom_policy":{`)
	require.Contains(t, w.Body.String(), `"points_per_yuan":"100"`)

	// 档位 pkg 为 500 分 -> 800 分（+60%）；自定义充值 1000 分应得 1000 + 600 = 1600 积分。
	// 若携带过期的 expected_points=1000，应透传 48206 报价变化码。
	w = commerceDo(gateway, "POST", commerceMyRechargePath+"/checkout",
		`{"pricing_mode":"CUSTOM","amount_fen":"1000","policy_revision":"1","expected_points":"1000","method":"WECHAT","terminal":"DESKTOP","request_id":"http-custom-drift-01"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":48206`)

	w = commerceDo(gateway, "POST", commerceMyRechargePath+"/checkout",
		`{"pricing_mode":"CUSTOM","amount_fen":"1000","policy_revision":"1","expected_points":"1600","method":"WECHAT","terminal":"DESKTOP","request_id":"http-custom-order-01"}`, "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"pricing_mode":"CUSTOM"`)
	require.Contains(t, w.Body.String(), `"bonus_points":"600"`)
	require.Contains(t, w.Body.String(), `"points":"1600"`)
}
