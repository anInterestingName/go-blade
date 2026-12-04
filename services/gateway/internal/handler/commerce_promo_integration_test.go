//go:build integration

// Package handler 验证 Gateway、CommercePromoService、CommercePaymentService、SettingsService 与 PostgreSQL 18 的端到端充值优惠码闭环。
package handler

import (
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/commerce/testkit"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/gorm"
)

// TestPostgreSQLPromoGatewayHTTPFlow 覆盖受管总开关、权限 403、活动与发码、CSV 导出、试算冷却、带码下单 48206 及取消释放复用全链路。
func TestPostgreSQLPromoGatewayHTTPFlow(t *testing.T) {
	raw := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if raw == "" {
		t.Skip("需要可创建隔离数据库的 BLADE_TEST_POSTGRES_DSN")
	}
	dsn, err := url.Parse(raw)
	require.NoError(t, err)
	open := func() *gorm.DB {
		db, openErr := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn.String(), LogLevel: "silent"})
		require.NoError(t, openErr)
		pool, poolErr := db.DB()
		require.NoError(t, poolErr)
		t.Cleanup(func() { require.NoError(t, pool.Close()) })
		return db
	}
	root := open()
	name := "blade_promo_http_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	require.NoError(t, root.Exec("CREATE DATABASE "+name+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() { require.NoError(t, root.Exec("DROP DATABASE "+name).Error) })
	dsn.Path, dsn.RawPath = "/"+name, ""
	db := open()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	_, err = migration.NewRunner(db, os.DirFS(dir)).Up(t.Context())
	require.NoError(t, err)

	gateway, svcCtx, _, identity := commerceHTTP(t)
	settingsMock := &promoSettingsMock{enabled: false, version: 0}
	svcCtx.SettingsClient = settingsMock

	grpcSrv := rpc.NewServer(grpc.ChainUnaryInterceptor(testkit.RechargeFixtureIdentity()))
	handle := testkit.RegisterPromoGatewayFixture(t, db, grpcSrv, identity)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(grpcSrv.Stop)
	go func() { _ = grpcSrv.Serve(listener) }()

	conn, err := rpc.Dial(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	svcCtx.CommerceClient = v1.NewCommerceServiceClient(conn)
	svcCtx.CommercePaymentClient = v1.NewCommercePaymentServiceClient(conn)
	svcCtx.CommercePromoClient = v1.NewCommercePromoServiceClient(conn)

	// 1. 受管总开关 /blade-commerce/promo/settings/{list,item}：无精确权限 403，有精确权限读写与 48302 冲突。
	identity.action = v1.PermissionSettingsView
	w := commerceDo(gateway, http.MethodGet, commercePromoSettingsPath+"/list", "", "staff", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))

	identity.action = v1.PermissionPromoView
	w = commerceDo(gateway, http.MethodGet, commercePromoSettingsPath+"/list?mode=authoritative", "", "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"key":"commerce.promo.recharge_enabled"`)

	identity.action = v1.PermissionPromoEdit
	w = commerceDo(gateway, http.MethodPost, commercePromoSettingsPath+"/item",
		`{"key":"commerce.promo.recharge_enabled","enabled":true,"expectedVersion":0}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"version":1`)
	w = commerceDo(gateway, http.MethodPost, commercePromoSettingsPath+"/item",
		`{"key":"commerce.promo.recharge_enabled","enabled":false,"expectedVersion":0}`, "staff", "")
	require.Contains(t, w.Body.String(), `"code":48302`)

	// 2. 优惠码管理路由 403 权限拦截。
	identity.action = v1.PermissionPromoView
	w = commerceDo(gateway, http.MethodPost, "/blade-commerce/promo/campaign/submit", `{"name":"无权创建"}`, "staff", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	w = commerceDo(gateway, http.MethodPost, "/blade-commerce/promo/code/create", `{"campaign_id":"1"}`, "staff", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	w = commerceDo(gateway, http.MethodGet, "/blade-commerce/promo/batch/export?batch_id=1", "", "staff", "")
	require.Equal(t, http.StatusForbidden, w.Code)

	// 3. 创建并启用立减活动（100 元档减 20 元 -> 实付 80 元，总配额 1，单人限 1）。
	now := time.Now().UTC()
	validFrom := now.Add(-time.Hour).Format(time.RFC3339)
	validTo := now.Add(24 * time.Hour).Format(time.RFC3339)
	identity.action = v1.PermissionPromoEdit
	campBody := `{"name":"跨网关立减活动","benefit_type":"CASH_OFF","apply_pricing_mode":"PACKAGE","discount_fen":"2000","min_order_amount_fen":"5000","min_payable_fen":"100","allow_stack_tier_bonus":true,"allow_epay":false,"total_quota":1,"per_user_limit":1,"valid_from":"` + validFrom + `","valid_to":"` + validTo + `"}`
	w = commerceDo(gateway, http.MethodPost, "/blade-commerce/promo/campaign/submit", campBody, "staff", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var campResp struct {
		Code int `json:"code"`
		Data struct {
			ID          string `json:"id"`
			LockVersion string `json:"lock_version"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &campResp))
	require.Equal(t, 200, campResp.Code, w.Body.String())
	require.NotEmpty(t, campResp.Data.ID)

	w = commerceDo(gateway, http.MethodPost, "/blade-commerce/promo/campaign/state",
		`{"id":"`+campResp.Data.ID+`","target_state":"ACTIVE","lock_version":"`+campResp.Data.LockVersion+`"}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"campaign_state":"ACTIVE"`)

	// 4. 统一属性发码（CUSTOM 码用于后续试算/下单/取消复用）+ 导出 CSV（校验头与内容）。
	identity.action = v1.PermissionPromoCodeGenerate
	w = commerceDo(gateway, http.MethodPost, "/blade-commerce/promo/code/create",
		`{"campaign_id":"`+campResp.Data.ID+`","source_name":"网关集成批次","create_mode":"CUSTOM","custom_code":"GW-PROMO2","code_count":1,"max_uses":1,"request_id":"gw-promo-batch-0001"}`,
		"staff", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var batchResp struct {
		Code int `json:"code"`
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &batchResp))
	require.Equal(t, 200, batchResp.Code, w.Body.String())
	require.NotEmpty(t, batchResp.Data.ID)

	identity.action = v1.PermissionPromoCodeExport
	w = commerceDo(gateway, http.MethodGet, "/blade-commerce/promo/batch/export?batch_id="+batchResp.Data.ID, "", "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "text/csv; charset=utf-8", w.Header().Get("Content-Type"))
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.True(t, strings.HasPrefix(w.Header().Get("Content-Disposition"), `attachment; filename="`), w.Header().Get("Content-Disposition"))
	require.True(t, strings.HasPrefix(w.Body.String(), "\xef\xbb\xbf"), "CSV 必须包含 UTF-8 BOM")
	require.Contains(t, w.Body.String(), "GW-PROMO2")

	// 5. 买家充值选项返回 promo_enabled=true。
	identity.action = v1.PermissionMyRecharge
	w = commerceDo(gateway, http.MethodGet, commerceMyRechargePath+"/options?terminal=DESKTOP", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"promo_enabled":true`)

	// 6. 买家试算：正常试算返回实付 8000 分、减免 2000 分、总积分 10000。
	w = commerceDo(gateway, http.MethodPost, "/blade-commerce/promo/preview",
		`{"promo_code":"gw-promo2","pricing_mode":"PACKAGE","package_id":"`+handle.Package.Id+`","method":"WECHAT"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"payable_amount_fen":"8000"`)
	require.Contains(t, w.Body.String(), `"discount_amount_fen":"2000"`)
	require.Contains(t, w.Body.String(), `"final_points":"10000"`)

	// 7. 带码下单：漂移预期金额触发 48206；合法预期金额建单并返回优惠快照字段。
	w = commerceDo(gateway, http.MethodPost, commerceMyRechargePath+"/checkout",
		`{"pricing_mode":"PACKAGE","package_id":"`+handle.Package.Id+`","package_revision":"`+handle.Package.Revision+`","method":"WECHAT","terminal":"DESKTOP","request_id":"gw-promo-drift-0001","promo_code":"GW-PROMO2","expected_amount_fen":"7000","expected_points":"10000"}`,
		"buyer", "")
	require.Contains(t, w.Body.String(), `"code":48206`)

	w = commerceDo(gateway, http.MethodPost, commerceMyRechargePath+"/checkout",
		`{"pricing_mode":"PACKAGE","package_id":"`+handle.Package.Id+`","package_revision":"`+handle.Package.Revision+`","method":"WECHAT","terminal":"DESKTOP","request_id":"gw-promo-order-0001","promo_code":"GW-PROMO2","expected_amount_fen":"8000","expected_points":"10000"}`,
		"buyer", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var checkoutResp struct {
		Code int `json:"code"`
		Data struct {
			Order struct {
				ID                string `json:"id"`
				AmountFen         string `json:"amount_fen"`
				OriginalAmountFen string `json:"original_amount_fen"`
				DiscountAmountFen string `json:"discount_amount_fen"`
				PromoCode         string `json:"promo_code"`
			} `json:"order"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &checkoutResp))
	require.Equal(t, 200, checkoutResp.Code, w.Body.String())
	require.Equal(t, "8000", checkoutResp.Data.Order.AmountFen)
	require.Equal(t, "10000", checkoutResp.Data.Order.OriginalAmountFen)
	require.Equal(t, "2000", checkoutResp.Data.Order.DiscountAmountFen)
	require.Equal(t, "GW-PROMO2", checkoutResp.Data.Order.PromoCode)

	// 8. 买家主动取消未支付订单释放预占，随后立即复用同一个 max_uses=1 优惠码重新下单成功。
	w = commerceDo(gateway, http.MethodPost, commerceMyRechargePath+"/cancel",
		`{"recharge_id":"`+checkoutResp.Data.Order.ID+`"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"payment_state":"CLOSED"`)
	require.Contains(t, w.Body.String(), `"credit_state":"CANCELLED"`)

	w = commerceDo(gateway, http.MethodPost, commerceMyRechargePath+"/checkout",
		`{"pricing_mode":"PACKAGE","package_id":"`+handle.Package.Id+`","package_revision":"`+handle.Package.Revision+`","method":"WECHAT","terminal":"DESKTOP","request_id":"gw-promo-order-0002","promo_code":"GW-PROMO2","expected_amount_fen":"8000","expected_points":"10000"}`,
		"buyer", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"code":200`)

	// 9. 连续无效试错触发服务端冷却 48227 透传（切到独立无效码不影响上面流程）。
	for i := 0; i < 6; i++ {
		w = commerceDo(gateway, http.MethodPost, "/blade-commerce/promo/preview",
			`{"promo_code":"NOPE-9999","pricing_mode":"PACKAGE","package_id":"`+handle.Package.Id+`","method":"WECHAT"}`, "buyer", "")
		if i < 5 {
			require.Contains(t, w.Body.String(), `"code":48223`)
		} else {
			require.Contains(t, w.Body.String(), `"code":48227`)
		}
	}
}
